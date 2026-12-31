// Package consolecli is `runnel console`: it opens Runnel's console, which
// runs in the cluster, in the user's browser.
//
// With the user's kubeconfig it reads the console's bearer token from the
// Secret names.ConsoleTokenSecret, port-forwards to the console pod's
// loopback listener (names.ConsoleUIPort) and serves a local HTTP server
// on 127.0.0.1 that proxies every request there, adding the token. The
// local server is guarded (see Handler): the browser gets a session cookie
// once, by opening a single-use launch link the command prints.
package consolecli

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"

	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/local"
	"runnel.stream/runnel/internal/names"
)

const (
	consoleUIPort  = names.ConsoleUIPort
	tokenSecretRef = names.SystemNamespace + "/" + names.ConsoleTokenSecret
)

// Options say which console Run opens, and how.
type Options struct {
	// Target, when set, is the cluster; Kubeconfig and Context are not used.
	Target     *install.KubeTarget
	Kubeconfig string // the kubeconfig file; empty: KUBECONFIG or ~/.kube/config
	Context    string // the context; empty: the kubeconfig's current one
	Port       int    // the local port; 0 picks a free one
	Open       bool   // open the link in the default browser
	// Route, when set, is the page of the console the link opens: its route
	// after the #, as /projects/demo/dev.
	Route string
	// In, when set (a terminal), prints a new link on each Enter.
	In io.Reader
	// Wait is how long to keep trying a console that does not answer yet; 0
	// tries once.
	Wait time.Duration
}

// Run opens the console of the context opt names and serves it until ctx
// ends.
func Run(ctx context.Context, opt Options, out io.Writer) error {
	QuietClientGo()
	target := opt.Target
	if target == nil {
		var err error
		if target, err = install.LoadKubeconfig(opt.Kubeconfig, opt.Context); err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "Opening the console of context %s (cluster %s)\n", target.Name, target.Server)
	cfg, err := target.RESTConfig()
	if err != nil {
		return err
	}
	cfg.WarningHandler = rest.NoWarnings{}
	tctx := ctx
	if opt.Wait > 0 {
		var cancel context.CancelFunc
		tctx, cancel = context.WithTimeout(ctx, min(opt.Wait, openTimeout))
		defer cancel()
	}
	token, err := ReadToken(tctx, cfg, target.Local)
	if err != nil {
		return err
	}
	return serve(ctx, &KubeForwarder{Config: cfg, Local: target.Local}, token, serveOptions{Local: target.Local, Port: opt.Port, Open: opt.Open, In: opt.In, Wait: opt.Wait, Route: opt.Route}, out)
}

// QuietClientGo keeps client-go's own logging (klog, API warnings,
// runtime.HandleError) off the terminal: a dropped port-forward would
// otherwise print a stack of errors while the proxy simply reconnects.
// klog's own stderr threshold would still let errors through without
// SetLogger; and HandleError's handlers are replaced so nothing logs at all.
func QuietClientGo() {
	klog.SetLogger(logr.Discard())
	klog.LogToStderr(false)
	klog.SetOutput(io.Discard)
	utilruntime.ErrorHandlers = []utilruntime.ErrorHandler{
		func(context.Context, error, string, ...interface{}) {},
	}
	rest.SetDefaultWarningHandler(rest.NoWarnings{})
}

// ReadToken reads the console's bearer token from its Secret. It is never
// printed. local says that the cluster is the one of `runnel up`, for the
// advice in errors.
func ReadToken(ctx context.Context, cfg *rest.Config, local bool) (string, error) {
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", err
	}
	s, err := cs.CoreV1().Secrets(names.SystemNamespace).Get(ctx, names.ConsoleTokenSecret, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return "", fmt.Errorf("the Secret %s is missing: Runnel's console is not installed in this cluster; run %s", tokenSecretRef, install.InstallCommand(local))
	case apierrors.IsForbidden(err):
		return "", fmt.Errorf("read the Secret %s: your kubeconfig user may not read it (the console's token is kept there): %w", tokenSecretRef, err)
	case err != nil:
		return "", fmt.Errorf("read the Secret %s: %w%s", tokenSecretRef, err, stoppedHint(local))
	}
	tok := strings.TrimSpace(string(s.Data[names.ConsoleTokenKey]))
	if tok == "" {
		return "", fmt.Errorf("the Secret %s has no %q: run %s", tokenSecretRef, names.ConsoleTokenKey, install.InstallCommand(local))
	}
	return tok, nil
}

// stoppedHint ends the error of a request that failed: a local cluster that
// is stopped refuses the connection.
func stoppedHint(local bool) string {
	if local {
		return "; if the local cluster is stopped (see runnel status), runnel up starts it"
	}
	return ""
}

// openBrowser opens url in the default browser; a variable so tests never
// do.
var openBrowser = func(url string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", url)
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	return nil
}

type serveOptions struct {
	Local bool // see Proxy.local
	Port  int
	Open  bool
	In    io.Reader
	Wait  time.Duration
	Route string // see Options.Route
}

// retryInterval is the pause between two tries within serveOptions.Wait; a
// variable for the tests.
var retryInterval = 2 * time.Second

// connect opens the forward and checks the console answers. Within wait it
// tries again: right after the cluster was started, the console's pod may
// be listed as ready before it runs. No try outlasts openTimeout for each
// of its two steps, or what is left of wait.
func connect(ctx context.Context, p *Proxy, wait time.Duration) error {
	if wait <= 0 {
		return connectOnce(ctx, p)
	}
	wctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	var last error
	for {
		err := connectOnce(wctx, p)
		if err == nil {
			return nil
		}
		if last == nil || wctx.Err() == nil {
			last = err
		}
		select {
		case <-wctx.Done():
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return last
		case <-time.After(retryInterval):
		}
	}
}

// connectOnce is one try. It returns when ctx ends even if a step hangs;
// closing p then discards what that step still opens.
func connectOnce(ctx context.Context, p *Proxy) error {
	step := func(f func(context.Context) error) error {
		sctx, cancel := context.WithTimeout(ctx, openTimeout)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- f(sctx) }()
		select {
		case err := <-done:
			return err
		case <-sctx.Done():
			return sctx.Err()
		}
	}
	if err := step(p.Start); err != nil {
		return fmt.Errorf("connect to the console: %w", err)
	}
	return step(p.ping)
}

// serve connects to the console through fw, checks it answers with token,
// and serves the guarded local server until ctx ends; then it shuts the
// server and the forward down.
func serve(ctx context.Context, fw Forwarder, token string, o serveOptions, out io.Writer) error {
	p := NewProxy(fw, token)
	p.local = o.Local
	defer p.Close()
	if err := connect(ctx, p, o.Wait); err != nil {
		return err
	}

	l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(o.Port)))
	if err != nil {
		return fmt.Errorf("listen on 127.0.0.1:%d: %w", o.Port, err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	h, err := NewHandler(HandlerConfig{Port: port, Proxy: p})
	if err != nil {
		l.Close()
		return err
	}
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		ErrorLog:          log.New(io.Discard, "", 0),
	}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(l) }()

	// The launch key is printed here and nowhere else; it works once.
	link := func() (string, error) {
		key, err := h.NewLink()
		if err != nil {
			return "", err
		}
		u := fmt.Sprintf("http://127.0.0.1:%d/?key=%s", port, key)
		if o.Route != "" {
			// The fragment never reaches a server; the browser keeps it
			// over the redirect that spends the key.
			u += "#" + o.Route
		}
		return u, nil
	}
	u, err := link()
	if err != nil {
		srv.Close()
		return err
	}
	fmt.Fprintf(out, "Console: %s\n", u)
	fmt.Fprintln(out, "The link works once, within 10 minutes. Ctrl-C stops runnel console.")
	if o.Open {
		if err := openBrowser(u); err != nil {
			fmt.Fprintln(out, "Could not open a browser; open the link above.")
		}
	}
	if o.In != nil {
		fmt.Fprintln(out, "Press Enter for a new link.")
		go func() {
			sc := bufio.NewScanner(o.In)
			for sc.Scan() {
				if ctx.Err() != nil {
					return
				}
				if u, err := link(); err == nil {
					fmt.Fprintf(out, "Console: %s\n", u)
				}
			}
		}()
	}

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	sctx, scancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer scancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close() // an event stream still open; cut it
	}
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Exit codes of `runnel console`.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

const usage = `runnel console opens Runnel's console in your browser.

Usage:
  runnel console [--kubeconfig FILE] [--context NAME] [--port N] [--open]
  runnel console --local [--port N] [--open]

It reads the console's token from the Secret runnel-system/runnel-console
with your kubeconfig, port-forwards to the console's pod and serves it on
127.0.0.1. The printed link carries a single-use key, valid 10 minutes;
press Enter for a new one. Ctrl-C stops it.

The browser keeps a session cookie for 127.0.0.1 and localhost. Cookies
are not port-scoped: while runnel console runs, other servers you open on
127.0.0.1 or localhost (on any port) also receive it. It stops working
when runnel console exits.

Flags:
`

// Main runs `runnel console` with args (those after "console") and returns
// its exit code. It serves until ctx ends (Ctrl-C).
func Main(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("runnel console", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var opt Options
	var cluster local.ClusterFlags
	cluster.Register(fs)
	fs.IntVar(&opt.Port, "port", 0, "the local port on 127.0.0.1 (0: any free port)")
	fs.BoolVar(&opt.Open, "open", false, "open the link in the default browser")
	usageErr := func(msg string) int {
		fmt.Fprintf(stderr, "runnel console: %s\nRun 'runnel console --help' for usage.\n", msg)
		return exitUsage
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			fs.SetOutput(stdout)
			fs.PrintDefaults()
			return exitOK
		}
		return usageErr(err.Error())
	}
	if err := cluster.Check(); err != nil {
		return usageErr(err.Error())
	}
	if fs.NArg() > 0 {
		return usageErr(fmt.Sprintf("unexpected argument %q", fs.Arg(0)))
	}
	if opt.Port < 0 || opt.Port > 65535 {
		return usageErr("--port must be between 0 and 65535")
	}
	if isTerminal(stdin) {
		opt.In = stdin
	}
	target, err := cluster.Target()
	if err == nil {
		opt.Target = target
		err = Run(ctx, opt, stdout)
	}
	if err != nil {
		if ctx.Err() != nil {
			return exitOK // Ctrl-C while connecting
		}
		fmt.Fprintf(stderr, "runnel console: %v\n", err)
		return exitFailed
	}
	return exitOK
}

// isTerminal reports whether r is a terminal (a character device).
func isTerminal(r any) bool {
	f, ok := r.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}
