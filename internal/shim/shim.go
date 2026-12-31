package shim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/utils/clock"

	"runnel.stream/runnel/internal/allowlist"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/stream"
	"runnel.stream/runnel/internal/tlsutil"
	"runnel.stream/runnel/internal/wire"
)

// Exit codes of the shim's own verdicts, defined in names (see there).
// A process whose own exit code lies in ExitNonDeterministic ..
// ExitStartFailed makes the shim exit 1 (see reservedExit), reporting the
// real code. Other codes of the process, 128+signal included, are passed on.
const (
	ExitNonDeterministic = names.ExitNonDeterministic
	ExitUnclaimed        = names.ExitUnclaimed
	ExitBadControl       = names.ExitBadControl
	ExitFatal            = names.ExitFatal
	ExitSuperseded       = names.ExitSuperseded
	ExitTerminated       = names.ExitTerminated
	ExitReplace          = names.ExitReplace
	ExitStartFailed      = names.ExitStartFailed // reservedExit covers 86..93
)

// reservedExit reports whether code is one of the shim's own exit codes.
func reservedExit(code int) bool { return code >= ExitNonDeterministic && code <= ExitStartFailed }

// Environment variables of the shim and of the process it runs, defined
// in names.
const (
	EnvCoordinatorAddr = names.EnvCoordinatorAddr
	EnvToken           = names.EnvToken
	EnvTokenFile       = names.EnvTokenFile
	EnvStateFile       = names.EnvStateFile
	// EnvRedirectAllow is a comma-separated Options.RedirectAllow.
	EnvRedirectAllow = names.EnvRedirectAllow
	// EnvConnectDeadline is Options.ConnectDeadline as a Go duration
	// (ParseConnectDeadline).
	EnvConnectDeadline = names.EnvConnectDeadline
	// EnvCAFile is Options.CAFile; EnvServerName Options.ServerName.
	EnvCAFile     = names.EnvCAFile
	EnvServerName = names.EnvServerName
)

// DefaultDrainSeconds is the Options.DrainSeconds that ParseDrainSeconds
// gives when names.EnvDrainSeconds is empty.
const DefaultDrainSeconds = 30

// ParseDrainSeconds parses names.EnvDrainSeconds: whole seconds from 0 to
// 3600, DefaultDrainSeconds when empty.
func ParseDrainSeconds(v string) (int, error) {
	if v == "" {
		return DefaultDrainSeconds, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 || n > 3600 {
		return 0, fmt.Errorf("%q is not a number of seconds from 0 to 3600", v)
	}
	return n, nil
}

// DefaultConnectDeadline is the default Options.ConnectDeadline.
const DefaultConnectDeadline = names.DefaultConnectDeadline

// ParseConnectDeadline parses EnvConnectDeadline: a positive Go duration,
// DefaultConnectDeadline when empty.
func ParseConnectDeadline(v string) (time.Duration, error) {
	if v == "" {
		return DefaultConnectDeadline, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, err
	}
	if d <= 0 {
		return 0, fmt.Errorf("%q is not a positive duration", v)
	}
	return d, nil
}

const (
	defaultStdinBuffer  = 1 << 20
	defaultReconnectMax = 5 * time.Second
	defaultStdoutStall  = 30 * time.Second
	stdoutChunk         = 64 << 10
	maxStderrLine       = 1 << 20
	ackInterval         = 200 * time.Millisecond
	// finalTimeout bounds delivering a closing ERROR, or the clean close.
	finalTimeout = 10 * time.Second
)

// Options configures Run.
type Options struct {
	CoordinatorAddr string
	Token           string
	// TokenFile, if set, is read for the token on every (re)connect instead
	// of using Token.
	TokenFile string
	Command   []string
	StateFile string // default names.MountDir + "/state.json"
	// StdinBuffer is the input credit granted ahead of the process; default
	// 1 << 20.
	StdinBuffer int
	// Stderr receives the process's plain and log/metric stderr lines and the
	// shim's own diagnostics; default os.Stderr.
	Stderr       io.Writer
	ReconnectMax time.Duration // backoff ceiling; default 5s
	// RedirectAllow lists where a REDIRECT may lead: host suffixes starting
	// with a dot (never matching IP literals), exact hosts or IPs, or CIDRs;
	// ports are not matched. An entry with a port, brackets or an invalid
	// CIDR makes Run exit ExitFatal. Empty (the default) never follows a
	// REDIRECT, except with CAFile set: then a REDIRECT to an IP literal
	// with a valid port is followed, as the certificate check protects the
	// token.
	RedirectAllow []string
	// ConnectDeadline bounds the first handshake: a shim that has not
	// received its first HELLO_ACK within it (its process not started)
	// exits ExitTerminated, so a pod that cannot authenticate, for example
	// because its token is refused while the coordinator retries it as
	// temporary, is replaced (with a fresh token) instead of waiting
	// forever. A shim that connected once never uses it. Default
	// DefaultConnectDeadline.
	ConnectDeadline time.Duration
	// CAFile, if set, makes every connection to the coordinator TLS: the
	// bundle in it is read again for every dial, and the coordinator's
	// certificate is verified under ServerName, whatever address is
	// dialled. A CAFile without a ServerName makes Run exit ExitFatal.
	// Empty: plaintext.
	CAFile, ServerName string
	// DrainSeconds is how long a replica of a parallel node may take to
	// finish its batch once told to stop: the batch is given DrainSeconds
	// (none when 0), then a worker at most 5 s to shut down, then the
	// session at most 5 s to close, which fits into the pod's termination
	// grace period of DrainSeconds + names.DrainMarginSeconds. Used as
	// given; the command takes it from names.EnvDrainSeconds
	// (ParseDrainSeconds).
	DrainSeconds int
	// AnnouncesReady: the node's worker announces ready (names.ControlReady)
	// once its set-up is done, as the pipeline declares (parallel
	// announcesReady). A worker-mode replica's worker that ends non-zero, or
	// by a signal the shim did not send, before it is ready (it said so, or
	// a batch acknowledgement of it was accepted) has failed to start: its
	// batch is given back and the shim exits ExitStartFailed. False: a
	// ready message is ignored and every failure is a batch's, as in plan
	// 4. The command takes it from names.EnvAnnouncesReady ("1").
	AnnouncesReady bool
	// PipeGrace is how long the process's stdout and stderr may stay open
	// after it exited (held by a child it left), counted while they could
	// be read (pipeClock): then its process group is killed, and a process
	// that exited 0 has failed (outputLeftOpen); one that failed otherwise
	// is reported as such. Default 5 s.
	PipeGrace time.Duration
	// TerminationLog, if set, is the file the kubelet reads the container's
	// termination message from. The shim empties it when it starts and
	// writes it on every exit it decides: the message of the final error
	// for ExitNonDeterministic, ExitBadControl and ExitFatal (cut to
	// maxTerminationMessage bytes), empty for every other exit, so that
	// what the node's program wrote there never passes for the shim's
	// reason. The operator shows it in the Run's status for the permanent
	// ones (86, 89); 88 is a counted restart, whose reason stays in the
	// logs. Not written when ctx ends (the shim is gone, as if it died).
	// The command sets names.TerminationLog; empty: nothing is written.
	TerminationLog string
	// Credentials are the node's credentials (names.EnvCredentials,
	// ParseCredentials), minted from the broker at BrokerAddr
	// (names.EnvBrokerAddr) with the pod's projected token at
	// names.BrokerTokenPath, and verified with CAFile when https. With any,
	// a credential server on 127.0.0.1 serves them to the process (see
	// credServer), started, and the first mints tried, before the shim
	// connects; its variables are added to the process's environment.
	Credentials []CredentialRef
	BrokerAddr  string
	// GPU says that the pod was given an NVIDIA GPU: the resource samples
	// of the run's history then carry readings of it (gpu.go). The command
	// takes it from names.EnvGPU ("1").
	GPU bool
	// StartAfterInput holds the process back until the node's input has
	// ended, and gives it none of it (hold.go): the input only says when.
	// Without an input the process starts at once. Not for a replica of a
	// parallel node. The command takes it from names.EnvStartAfterInput
	// ("1").
	StartAfterInput bool
	// RunUID and NodeID name the pod's Run and node, for the process's work
	// ID (workID). The command takes them from names.EnvRunUID and
	// names.EnvNodeID; without both the process gets no work ID.
	RunUID, NodeID string

	// credClock is the credential server's clock; default the real one.
	// brokerTokenFile, tokensDir and credentialsDir default to
	// names.BrokerTokenPath, names.TokensDir and names.CredentialsDir.
	// Settable by tests in this package.
	credClock                                  clock.Clock
	brokerTokenFile, tokensDir, credentialsDir string

	// stdoutStall bounds how long a checkpoint whose out lies beyond the
	// stdout read so far waits for more stdout while a read is outstanding;
	// default 30 s. Settable by tests in this package.
	stdoutStall time.Duration
	// drain bounds each phase of draining a failed process's output;
	// default 5 s. Settable by tests in this package.
	drain time.Duration
	// after starts the wait between a failed batch and the next READY;
	// default time.After. Settable by tests in this package.
	after func(time.Duration) <-chan time.Time
	// redialAfter starts the wait before a reconnect that waits (after a
	// REDIRECT, a failed connect, or a replica's retryable ERROR); default
	// time.After. Settable by tests in this package.
	redialAfter func(time.Duration) <-chan time.Time
	// reportWithin bounds how long a worker-mode replica tries to report
	// the failure of its batch; default finalTimeout. Settable by tests in
	// this package.
	reportWithin time.Duration
	// now is the clock of the STATS timer and of the run's history (log
	// lines, samples); default time.Now. Settable by tests in this
	// package.
	now func() time.Time
	// cgroupRoot is where the container's cgroup v2 files are read for
	// resource samples; default /sys/fs/cgroup. sampled, if set, is
	// called after every sample taken or tried. Settable by tests in this
	// package.
	cgroupRoot string
	sampled    func()
}

func (o Options) withDefaults() Options {
	if o.StateFile == "" {
		o.StateFile = filepath.Join(names.MountDir, "state.json")
	}
	if o.StdinBuffer <= 0 {
		o.StdinBuffer = defaultStdinBuffer
	}
	if o.Stderr == nil {
		o.Stderr = os.Stderr
	}
	o.Stderr = &lockedWriter{w: o.Stderr} // the dialer logs too
	if o.ReconnectMax <= 0 {
		o.ReconnectMax = defaultReconnectMax
	}
	if o.ConnectDeadline <= 0 {
		o.ConnectDeadline = DefaultConnectDeadline
	}
	if o.stdoutStall <= 0 {
		o.stdoutStall = defaultStdoutStall
	}
	if o.drain <= 0 {
		o.drain = defaultDrain
	}
	if o.PipeGrace <= 0 {
		o.PipeGrace = defaultPipeGrace
	}
	if o.after == nil {
		o.after = time.After
	}
	if o.redialAfter == nil {
		o.redialAfter = time.After
	}
	if o.reportWithin <= 0 {
		o.reportWithin = finalTimeout
	}
	if o.now == nil {
		o.now = time.Now
	}
	if o.cgroupRoot == "" {
		o.cgroupRoot = cgroupRoot
	}
	if o.credClock == nil {
		o.credClock = clock.RealClock{}
	}
	if o.brokerTokenFile == "" {
		o.brokerTokenFile = names.BrokerTokenPath
	}
	if o.tokensDir == "" {
		o.tokensDir = names.TokensDir
	}
	if o.credentialsDir == "" {
		o.credentialsDir = names.CredentialsDir
	}
	return o
}

// lockedWriter serialises writes to w, one line per call.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// exitErr ends Run with code; msg, if set, is sent to the coordinator first.
type exitErr struct {
	code int
	msg  *wire.ErrorMsg
	err  error
}

func (x *exitErr) Error() string { return x.err.Error() }

// localFailure maps a failure of the shim's own checks to its exit.
func localFailure(err error) *exitErr {
	kind, code := wire.KindBadControl, ExitBadControl
	switch {
	case errors.Is(err, ErrNonDeterministic):
		kind, code = wire.KindNonDeterministic, ExitNonDeterministic
	case errors.Is(err, ErrUnclaimedOverflow):
		kind, code = wire.KindUnclaimedOverflow, ExitUnclaimed
	case errors.Is(err, ErrBadRecoveryState):
		kind, code = wire.KindProtocol, ExitFatal
	}
	return &exitErr{code: code, msg: &wire.ErrorMsg{Kind: kind, Message: err.Error()}, err: err}
}

// Run connects to the coordinator, runs o.Command as the node's process and
// bridges its stdin, stdout and stderr to the coordinator's streams until it
// ends. It returns the shim's exit code: 0 once every output stream is
// sealed and the input end recorded, the process's own code when it fails
// (128+signal when killed; 1 for a code the shim reserves), ExitTerminated
// once told to stop, or one of the other Exit constants. When ctx ends the
// process is killed and the connection dropped without a report, as if the
// shim had died; Run then returns ExitFatal.
func Run(ctx context.Context, o Options) int {
	o = o.withDefaults()
	s := &shim{o: o, events: make(chan any), done: make(chan struct{})}
	s.reap = newReaper(s.logf)
	s.dial = &dialer{home: o.CoordinatorAddr, allow: o.RedirectAllow, maxBackoff: o.ReconnectMax, token: s.token, logf: s.logf, after: o.redialAfter}
	WriteTermination(o.TerminationLog, "", s.logf) // what was there is not this run's reason
	code := s.start(ctx)
	if ctx.Err() == nil {
		msg := ""
		if finalExit(code) {
			msg = s.final
		}
		WriteTermination(o.TerminationLog, msg, s.logf)
	}
	return code
}

// start checks the options and runs the shim.
func (s *shim) start(ctx context.Context) int {
	o := s.o
	if len(o.Command) == 0 {
		return s.fail(ExitFatal, "no command")
	}
	allow, err := allowlist.Normalise(o.RedirectAllow)
	if err != nil {
		return s.fail(ExitFatal, "%v", err)
	}
	s.dial.allow = allow
	if o.CAFile != "" {
		if o.ServerName == "" {
			return s.fail(ExitFatal, "a CA file needs a server name")
		}
		s.dial.tlsConfig = tlsutil.ClientConfig(o.CAFile, o.ServerName)
	}
	cs, err := newCredServer(o)
	if err != nil {
		return s.fail(ExitFatal, "starting the credential server: %v", err)
	}
	if cs != nil {
		defer cs.close()
		s.creds = cs
		cs.waitFirst(ctx)
	}
	return s.run(ctx)
}

// maxTerminationMessage is what the kubelet keeps of a termination message.
const maxTerminationMessage = 4096

// finalExit reports whether code is one of the shim's final verdicts whose
// reason goes to the termination log.
func finalExit(code int) bool {
	switch code {
	case ExitNonDeterministic, ExitBadControl, ExitFatal:
		return true
	}
	return false
}

// WriteTermination writes msg, cut to maxTerminationMessage bytes at a
// rune boundary, to path, replacing what it held (an empty msg empties
// it); nothing when path is empty. A failure is logged: the reason is in
// the log already.
func WriteTermination(path, msg string, logf func(string, ...any)) {
	if path == "" {
		return
	}
	if len(msg) > maxTerminationMessage {
		msg = strings.ToValidUTF8(msg[:maxTerminationMessage], "")
	}
	if err := os.WriteFile(path, []byte(msg), 0o644); err != nil {
		logf("writing the termination message: %v", err)
	}
}

// shim is the state of one Run, owned by its event loop. Every other
// goroutine (pipe readers, the stdin writer, connection readers and writers,
// the dialer, the child's wait) only sends events.
type shim struct {
	o      Options
	ctx    context.Context
	dial   *dialer
	events chan any
	done   chan struct{} // closed when Run returns

	mode   stream.Mode
	ports  []*outPort // by port ID - 1
	router *Router
	in     *inputSide // nil without input
	ckpt   checkpointer

	conn      *conn // nil while disconnected
	gen       int
	dialing   bool
	dialStop  context.CancelFunc
	reconnect bool // a HELLO_ACK was received: later HELLOs reconnect
	redirects int  // REDIRECTs followed in a row to reach the live connection
	// redirectStreak counts reconnects caused by REDIRECTs on live
	// connections since the last progress; their backoff grows with it.
	redirectStreak int

	held        bool // the process waits for the input's end (hold.go)
	child       *os.Process
	stdout      *os.File
	stderr      *os.File
	grant       chan struct{}
	reading     bool // a stdout read is granted and not yet reported
	stdoutEOF   bool
	stderrEOF   bool
	exited      bool
	exitCode    int
	exitStatus  string    // how the process ended, for messages
	stopSig     os.Signal // the first stop signal after the process started
	pipe        pipeClock // the pipe grace of a process that exited 0 with its output open
	stdoutShut  bool      // Router.CloseStdout done
	eosGen      int       // connection on which the EOSes were sent; 0 none
	pingPending bool      // the PING after our input EOS awaits its reply

	// Draining a process that failed or was stopped (drain.go, stop.go).
	failed      *exitErr // the end to report once drained
	drainUntil  time.Time
	drainTimer  *time.Timer
	drainAcking bool // its output is read; waiting for it to be durable

	rep *replica // a parallel node's replica (batch.go); nil otherwise

	// STATS (stats.go).
	stats     statsAgg
	statsOn   bool      // the live connection's coordinator listed names.FeatureStats
	ackOn     bool      // the live connection's coordinator listed names.FeatureFailedAck
	statsLast time.Time // the last STATS, or the first connection

	giveBackOn bool // the live connection's coordinator listed names.FeatureGiveBack

	// The run's history (history.go, cgroup.go).
	hist      logBuffer
	samp      sampler
	historyOn bool      // the live connection's coordinator listed names.FeatureHistory
	histLast  time.Time // the last LOG queued, or the first connection
	gpuSought bool      // nvidia-smi was looked for

	// final is the message of the final error Run ends with (terminate,
	// fail). See Options.TerminationLog.
	final string

	reap *reaper // the members of killed process groups, to be reaped (procgroup.go)

	creds *credServer // the node's credentials (creds.go); nil without
}

func (s *shim) logf(format string, args ...any) {
	fmt.Fprintf(s.o.Stderr, names.Product+"-shim: "+format+"\n", args...)
}

// fail ends Run with code, one of the shim's final verdicts, for the
// reason format says: logged, and kept for the termination log. Every
// final exit that is not a terminate goes through it.
func (s *shim) fail(code int, format string, args ...any) int {
	msg := fmt.Sprintf(format, args...)
	s.logf("%s", msg)
	s.final = msg
	return code
}

func (s *shim) run(ctx context.Context) int {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.ctx = ctx
	defer close(s.done)

	// Signals are taken from the start. One that arrives before the child
	// starts ends the shim with 128+signal, without starting the child and
	// without reporting an ERROR; later ones are forwarded to the child.
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGTERM, syscall.SIGINT)
	defer signal.Stop(sigs)

	type connected struct {
		nc        net.Conn
		ack       *wire.HelloAck
		redirects int
		x         *exitErr
	}
	cctx, stopConnect := context.WithCancel(ctx)
	defer stopConnect()
	res := make(chan connected, 1)
	go func() {
		nc, ack, n, x := s.dial.connect(cctx, s.o.CoordinatorAddr, 0, 0, s.hello())
		res <- connected{nc, ack, n, x}
	}()
	deadline := time.NewTimer(s.o.ConnectDeadline)
	defer deadline.Stop()
	var c connected
	select {
	case c = <-res:
	case sig := <-sigs:
		stopConnect()
		if c = <-res; c.nc != nil {
			_ = c.nc.Close()
			if c.ack != nil && c.ack.Parallel != nil {
				// A replica whose HELLO_ACK came: it holds nothing, so it
				// closes quietly as a stopped replica does.
				s.logf("stopped by %s right after connecting; no batch abandoned", signalName(sig))
				return ExitTerminated
			}
		}
		return s.signalled(sig)
	case <-deadline.C:
		stopConnect()
		if c = <-res; c.nc != nil {
			_ = c.nc.Close()
		}
		s.logf("no handshake with the coordinator within the connect deadline (%v); exiting %d so that the pod is replaced",
			s.o.ConnectDeadline, ExitTerminated)
		return ExitTerminated
	}
	if c.x != nil {
		s.logf("%v", c.x)
		if finalExit(c.x.code) {
			s.final = c.x.err.Error()
		}
		return c.x.code
	}
	if c.ack.Complete {
		_ = c.nc.Close()
		s.logf("the node is already complete; exiting without running the process")
		return 0
	}
	s.redirects = c.redirects
	if c.ack.Parallel != nil {
		return s.runReplica(c.nc, c.ack, sigs)
	}
	if err := s.setup(c.ack); err != nil {
		_ = c.nc.Close()
		return s.fail(ExitFatal, "%v", err)
	}
	s.attach(c.nc, c.ack)
	select {
	case sig := <-sigs: // arrived while connecting or setting up
		s.conn.abort()
		return s.signalled(sig)
	default:
	}
	if s.o.StartAfterInput && s.in != nil {
		s.hold()
	} else if x := s.startChild(); x != nil {
		return s.terminate(x)
	}
	defer s.closePipes()

	tick := time.NewTicker(ackInterval)
	defer tick.Stop()

	for {
		done, err := s.step()
		if err != nil {
			return s.terminate(asExit(err))
		}
		if s.failed != nil && s.drained(time.Now()) {
			return s.terminate(s.failed)
		}
		if done {
			s.conn.shutdown(finalTimeout)
			return 0
		}
		if s.held && s.inputEnded() {
			if x := s.release(); x != nil {
				return s.terminate(x)
			}
			continue
		}
		var writable <-chan struct{}
		if s.conn != nil {
			writable = s.conn.writable
		}
		// After an exit 0, output not at EOF is allowed PipeGrace, counted
		// while it could be read.
		s.pipe.set(s.pipeCounting(), s.o.PipeGrace, time.Now())
		var ev any
		select {
		case <-writable:
			continue // step pumps
		case <-s.drainDue():
			continue // step checks the drain
		case now := <-s.pipe.due():
			s.pipe.fired(now)
			if s.pipeCounting() {
				return s.terminate(s.pipeExpired())
			}
			continue
		case ev = <-s.events:
		case now := <-tick.C:
			s.credit(true)
			s.statsTick()
			s.historyTick()
			if err := s.checkStdoutStall(now); err != nil {
				return s.terminate(asExit(err))
			}
			continue
		case sig := <-sigs:
			if x := s.onStop(sig); x != nil {
				return s.terminate(x)
			}
			continue
		case <-ctx.Done():
			s.abandon()
			return ExitFatal
		}
		if err := s.handle(ev); err != nil {
			return s.terminate(asExit(err))
		}
	}
}

// signalled ends a shim whose child has not started, on sig.
func (s *shim) signalled(sig os.Signal) int {
	s.logf("%v before the process started; exiting", sig)
	if n, ok := sig.(syscall.Signal); ok {
		return 128 + int(n)
	}
	return s.fail(ExitFatal, "%v before the process started", sig)
}

func asExit(err error) *exitErr {
	var x *exitErr
	if errors.As(err, &x) {
		return x
	}
	return localFailure(err)
}

// setup prepares the node's ports and input from the first HELLO_ACK.
func (s *shim) setup(ack *wire.HelloAck) error {
	s.mode = stream.Mode(ack.Mode)
	switch s.mode {
	case stream.ModeReplay, stream.ModeCheckpoint, stream.ModeAtomic:
	default:
		return fmt.Errorf("unknown mode %q", ack.Mode)
	}
	var portNames []string
	for i, ps := range ack.Outputs {
		if int(ps.ID) != i+1 {
			return fmt.Errorf("output %s has ID %d, want %d", ps.Name, ps.ID, i+1)
		}
		if ps.Sealed && s.mode != stream.ModeReplay {
			// The coordinator completes or fails such a node instead: a
			// fresh run of it could route differently from the attempt
			// that sealed the port.
			return fmt.Errorf("output %s is sealed by an earlier attempt; only a replay node can run again", ps.Name)
		}
		p := newOutPort(ps, s.mode)
		if p.sup != nil {
			if err := p.sup.Err(); err != nil {
				return fmt.Errorf("port %s: %w", ps.Name, err)
			}
		}
		s.ports = append(s.ports, p)
		portNames = append(portNames, ps.Name)
	}
	if len(s.ports) > 0 {
		byName := map[string]*outPort{}
		for _, p := range s.ports {
			byName[p.name] = p
		}
		s.router = NewRouter(portNames, func(port string, b []byte) error { return byName[port].emit(b) })
	}
	if ack.HasInput {
		s.in = &inputSide{base: ack.InputStart, buffer: uint64(s.o.StdinBuffer)}
		if s.mode == stream.ModeCheckpoint {
			s.in.lines = &LineIndex{}
		}
	}
	s.ckpt.nextSeq = ack.NextCheckpointSeq
	return s.writeState(ack.State)
}

// writeState writes the checkpoint state for the process, or removes a
// stale state file when there is none.
func (s *shim) writeState(state []byte) error {
	if st := strings.TrimSpace(string(state)); st == "" || st == "null" {
		if err := os.Remove(s.o.StateFile); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	tmp := s.o.StateFile + ".tmp"
	if err := os.WriteFile(tmp, state, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.o.StateFile)
}

// handle acts on one event.
func (s *shim) handle(ev any) error {
	switch ev := ev.(type) {
	case stdoutData:
		s.reading = false
		if s.mode == stream.ModeCheckpoint {
			s.ckpt.stdout.Write(ev.p)
			s.ckpt.stallFrom = time.Now()
		}
		if s.router == nil {
			return fmt.Errorf("%w: %d bytes of stdout on a node without outputs", ErrUnclaimedOverflow, len(ev.p))
		}
		return s.router.Stdout(ev.p)
	case stdoutEnd:
		s.reading, s.stdoutEOF = false, true
		s.ckpt.stdout.CloseTail()
	case stderrLines:
		for _, l := range ev {
			if err := s.onStderr(l); err != nil {
				return err
			}
		}
	case stderrEnd:
		s.stderrEOF = true
	case stdinWritten:
		s.in.wrote(ev)
		s.credit(false)
	case childExit:
		s.exited = true
		if ev.err != nil {
			return &exitErr{code: ExitFatal, err: fmt.Errorf("waiting for the process: %w", ev.err)}
		}
		s.exitCode, s.exitStatus = exitCode(ev.state), ev.state.String()
		if s.in != nil {
			s.in.close()
		}
		switch {
		case s.stopSig != nil: // whatever the exit status, not an end
			s.startDrain(s.stopped("exited: " + s.exitStatus))
		case s.exitCode != 0:
			s.startDrain(processFailed(s.exitCode, "exited: "+s.exitStatus))
		}
	case connFrame:
		if s.conn != nil && ev.gen == s.conn.gen {
			return s.onFrame(ev.msg)
		}
	case connLost:
		if s.conn != nil && ev.gen == s.conn.gen {
			s.logf("connection lost: %v", ev.err)
			s.redial()
		}
	case dialed:
		s.dialing = false
		s.redirects = ev.redirects
		if ev.ack.Complete {
			_ = ev.nc.Close()
			return &exitErr{code: 0, err: errors.New("the coordinator reports the node complete; exiting")}
		}
		if err := s.resume(ev.ack); err != nil {
			_ = ev.nc.Close()
			return &exitErr{code: ExitFatal, err: err}
		}
		s.attach(ev.nc, ev.ack)
	case dialFailed:
		s.dialing = false
		if s.failed != nil {
			return s.failed // the process's failure is the one to report
		}
		return ev.x
	}
	return nil
}

func (s *shim) onStderr(ev stderrLine) error {
	if ev.err != nil {
		if isBatchMessage(ev.err) {
			return errBatchKind
		}
		return ev.err
	}
	if !ev.isCtl || ev.ctl.Kind == KindLog || ev.ctl.Kind == KindMetric {
		s.passOn(ev)
		return nil
	}
	switch ev.ctl.Kind {
	case KindRoute:
		if s.router == nil {
			return fmt.Errorf("%w: %q: the node has no outputs", ErrUnknownPort, ev.ctl.Port)
		}
		return s.router.Claim(ev.ctl.Port, ev.ctl.Count)
	case KindCheckpoint:
		if s.mode != stream.ModeCheckpoint {
			return fmt.Errorf("%w: checkpoint from a %s-mode node", ErrBadControl, s.mode)
		}
		return s.addCheckpoint(ev.ctl)
	case KindBatch:
		return errBatchKind
	}
	return nil
}

// onFrame acts on a frame of the live connection.
func (s *shim) onFrame(m any) error {
	switch m := m.(type) {
	case *wire.Window:
		if p := s.port(m.Port); p != nil {
			p.limit = max(p.limit, m.Limit)
		}
	case *wire.Ack:
		if p := s.port(m.Port); p != nil {
			p.ack(m.Durable)
			s.progressed()
		}
	case *wire.Data:
		if m.Port != wire.InputPort || s.in == nil || !s.in.deliver(m) {
			s.logf("unexpected DATA on port %d at %d; reconnecting", m.Port, m.Offset)
			s.redial()
			return nil
		}
		s.progressed()
	case *wire.EOS:
		s.onEOS(m)
	case *wire.Ping:
		if s.pingPending && s.eosGen == s.conn.gen {
			s.pingPending = false
			if !s.in.sawEcho {
				return &exitErr{code: ExitFatal, err: errors.New("coordinator did not echo the input EOS")}
			}
			s.in.eosEchoed = true
		}
	case *wire.ErrorMsg:
		if x := coordFailure(m); x != nil {
			return x
		}
		s.logf("coordinator: %s: %s; reconnecting", m.Kind, m.Message)
		s.redial()
	case *wire.Redirect:
		s.followRedirect(m.Addr)
	}
	return nil
}

// errBatchKind is a batch message on a node that is not parallel: only a
// replica takes it, so for any other node it stays an unknown kind, with
// the same text as before the kind was defined, whatever its fields.
var errBatchKind = fmt.Errorf("%w: %q: %w", ErrBadControl, KindBatch, errUnknownKind)

// progressed records real progress on the live connection (an output ACK
// or delivered input), which resets the redirect counters.
func (s *shim) progressed() { s.redirects, s.redirectStreak = 0, 0 }

func (s *shim) port(id uint8) *outPort {
	if id == wire.InputPort || int(id) > len(s.ports) {
		return nil
	}
	return s.ports[id-1]
}

func (s *shim) onEOS(m *wire.EOS) {
	if m.Port != wire.InputPort {
		if p := s.port(m.Port); p != nil && s.eosGen == s.conn.gen && m.Bytes == p.end() {
			p.eosEchoed = true
		}
		return
	}
	if s.in == nil {
		return
	}
	if s.in.eosSent {
		if m.Bytes == s.in.consumed() {
			s.in.sawEcho = true
		}
		return
	}
	n := m.Bytes
	s.in.eosAt = &n // the input ends: close stdin once written
}

// step moves everything forward that can move without a new event. done
// reports a clean finish: every EOS echoed.
func (s *shim) step() (done bool, err error) {
	if s.in != nil {
		s.in.feed()
	}
	s.pump()
	ended := s.exited && s.stdoutEOF && s.stderrEOF
	// The streams of a failed or stopped attempt stay open.
	open := s.failed == nil && s.stopSig == nil
	if ended && !s.stdoutShut && open {
		s.stdoutShut = true
		if s.router != nil {
			if err := s.router.CloseStdout(); err != nil {
				// A checkpoint over stdout never claimed is the process's
				// control error rather than unclaimed output.
				if s.ckpt.pending != nil {
					if _, _, _, cerr := s.translate(*s.ckpt.pending, progress{final: true, exited: true}); cerr != nil {
						return false, cerr
					}
				}
				return false, err
			}
		}
		for _, p := range s.ports {
			if p.sup != nil {
				if err := p.sup.Close(); err != nil {
					return false, err
				}
			}
		}
		s.pump()
	}
	if err := s.sendCheckpoints(progress{final: s.stdoutShut, exited: s.exited}); err != nil {
		return false, err
	}
	if s.stdoutShut && open && s.ckpt.pending == nil && s.conn != nil {
		if done := s.finish(); done {
			return true, nil
		}
	}
	s.credit(false)
	if !s.held && !s.reading && !s.stdoutEOF && !s.drainAcking && s.canRead() {
		s.reading = true
		s.grant <- struct{}{}
	}
	return false, nil
}

// pump queues the DATA the windows admit, while the writer keeps up.
func (s *shim) pump() { s.pumpPorts(s.ports) }

// pumpPorts queues the DATA of ports that their windows admit, while the
// writer keeps up.
func (s *shim) pumpPorts(ports []*outPort) {
	if s.conn == nil {
		return
	}
	for _, p := range ports {
		for !s.conn.full() {
			off, b, ok := p.next()
			if !ok {
				break
			}
			s.conn.send(&wire.Data{Port: p.id, Offset: off, Bytes: b})
			p.sent = off + uint64(len(b))
		}
	}
}

// canRead reports whether every port has send credit for more stdout.
func (s *shim) canRead() bool { return canRead(s.ports) }

// canRead reports whether every one of ports has send credit for more
// stdout.
func canRead(ports []*outPort) bool {
	for _, p := range ports {
		if !p.hasCredit() {
			return false
		}
	}
	return true
}
