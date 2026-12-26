// Command hooksink is a webhook receiver for the alerts end-to-end test
// (test/kind/alerts_test.go). It listens on -listen (plain HTTP: it runs
// inside the kind cluster, reached by an operator started with the
// test-only --notify-allow-any-address-for-tests) and:
//
//	POST /hook/<path>  records the request (method, path, headers, body,
//	                   time) and answers 204, or 503 for the first n
//	                   requests of <path> given by -fail-first <path>=<n>
//	                   (repeatable)
//	GET /received      the records, oldest first, as JSON
//
// With -get <url> it instead fetches the URL once, prints the body to
// stdout and exits non-zero on any failure, including an answer other than
// 2xx: the test reads /received from inside the cluster with it, through
// kubectl exec, as otlpsink -get.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// maxBody caps a recorded body; a delivery is a few KiB at most.
	maxBody = 1 << 20
	// maxRecords caps what is kept: the test makes a few dozen requests.
	maxRecords = 1000
	// getTimeout bounds -get.
	getTimeout = 30 * time.Second
	// hookPrefix is the path every delivery is posted under.
	hookPrefix = "/hook/"
)

// Record is one request received under /hook/.
type Record struct {
	Seq     int         `json:"seq"`
	Time    time.Time   `json:"time"`
	Method  string      `json:"method"`
	Path    string      `json:"path"` // after /hook/
	Headers http.Header `json:"headers"`
	Body    string      `json:"body"`
	Status  int         `json:"status"` // what hooksink answered
}

// failFirst is the repeatable -fail-first flag: path=n.
type failFirst map[string]int

func (f failFirst) String() string {
	parts := make([]string, 0, len(f))
	for p, n := range f {
		parts = append(parts, p+"="+strconv.Itoa(n))
	}
	return strings.Join(parts, ",")
}

func (f failFirst) Set(v string) error {
	p, n, ok := strings.Cut(v, "=")
	if !ok || p == "" {
		return fmt.Errorf("%q is not <path>=<n>", v)
	}
	k, err := strconv.Atoi(n)
	if err != nil || k < 0 {
		return fmt.Errorf("%q: n must be a number of at least 0", v)
	}
	f[p] = k
	return nil
}

// sink holds the records and the count of requests per path.
type sink struct {
	mu      sync.Mutex
	fail    failFirst
	seen    map[string]int
	records []Record
}

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/received" && r.Method == http.MethodGet:
		s.mu.Lock()
		out, err := json.Marshal(s.records)
		s.mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	case strings.HasPrefix(r.URL.Path, hookPrefix) && r.Method == http.MethodPost:
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, hookPrefix)
		s.mu.Lock()
		s.seen[path]++
		status := http.StatusNoContent
		if s.seen[path] <= s.fail[path] {
			status = http.StatusServiceUnavailable
		}
		if len(s.records) < maxRecords {
			s.records = append(s.records, Record{
				Seq: len(s.records) + 1, Time: time.Now().UTC(), Method: r.Method, Path: path,
				Headers: r.Header.Clone(), Body: string(body), Status: status,
			})
		}
		s.mu.Unlock()
		w.WriteHeader(status)
	default:
		http.NotFound(w, r)
	}
}

func main() {
	listen := flag.String("listen", ":8080", "address to receive deliveries on and serve /received")
	get := flag.String("get", "", "fetch this URL once, print its body and exit (non-zero on failure)")
	fail := failFirst{}
	flag.Var(fail, "fail-first", "<path>=<n>: answer 503 to the first n requests of /hook/<path>; repeatable")
	flag.Parse()
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "hooksink: unexpected arguments %q\n", flag.Args())
		os.Exit(2)
	}
	if *get != "" {
		if err := fetch(*get, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "hooksink: %v\n", err)
			os.Exit(1)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	s := &sink{fail: fail, seen: map[string]int{}}
	srv := &http.Server{Addr: *listen, Handler: s, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "hooksink: %v\n", err)
		os.Exit(1)
	}
}

// fetch GETs url and copies the body to out; an answer other than 2xx is
// an error, after the body is copied.
func fetch(url string, out io.Writer) error {
	ctx, cancel := context.WithTimeout(context.Background(), getTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(out, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return nil
}
