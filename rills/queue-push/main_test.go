package main

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/rills/internal/rilltest"
)

type queues struct{}

func (queues) Lookup(_ context.Context, namespace, name string) (queueapi.QueueInfo, error) {
	if namespace == "team-a" && name == "q1" {
		return queueapi.QueueInfo{UID: "uid-1", KeepFinished: time.Hour}, nil
	}
	return queueapi.QueueInfo{}, queueapi.ErrNoQueue
}

// coordinator is the real queue API over a store in memory, taking the
// token "tok".
func coordinator(t *testing.T) *httptest.Server {
	t.Helper()
	st, err := bucket.New(objstore.NewMem(), "root", bucket.Options{})
	if err != nil {
		t.Fatal(err)
	}
	authz := func(_ context.Context, tok, _, _, _ string) error {
		if tok != "tok" {
			return queueapi.ErrUnauthenticated
		}
		return nil
	}
	srv := httptest.NewServer(queueapi.NewHandler(st, queues{}, authz, queueapi.Options{Logf: t.Logf}))
	t.Cleanup(srv.Close)
	return srv
}

func runPush(t *testing.T, srv *httptest.Server, cfg, in string) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	o := options{
		configPath: rilltest.Config(t, cfg),
		getenv: func(k string) string {
			if k == "RUNNEL_QUEUE_TOKEN" {
				return "tok"
			}
			return ""
		},
	}
	if srv != nil {
		o.conn = []string{"--coordinator", srv.URL, "--namespace", "team-a"}
	}
	code := run(context.Background(), o, strings.NewReader(in), &out, &errb)
	return code, out.String(), errb.String()
}

func TestPushRows(t *testing.T) {
	srv := coordinator(t)
	in := "{\"n\":1}\n{\"n\":2}\n"
	code, out, errb := runPush(t, srv, `{"queue":"q1"}`, in)
	if code != 0 || out != "" || !strings.Contains(errb, "pushed 2: 2 created") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errb)
	}
	// The same rows again: their keys are the same, nothing new.
	code, _, errb = runPush(t, srv, `{"queue":"q1"}`, in)
	if code != 0 || !strings.Contains(errb, "2 already there") {
		t.Fatalf("exit %d, stderr %q", code, errb)
	}
}

func TestPushParamAndKeyField(t *testing.T) {
	srv := coordinator(t)
	code, _, errb := runPush(t, srv, `{"queue":"q1","param":"url"}`, "https://a\nhttps://b\n")
	if code != 0 || !strings.Contains(errb, "2 created") {
		t.Fatalf("param: exit %d: %s", code, errb)
	}
	code, _, errb = runPush(t, srv, `{"queue":"q1","keyField":"id"}`, "{\"id\":1,\"v\":1}\n{\"id\":1,\"v\":2}\n")
	if code != 0 || !strings.Contains(errb, "1 created, 1 already there") {
		t.Fatalf("keyField: exit %d: %s", code, errb)
	}
}

func TestBadLineFails(t *testing.T) {
	srv := coordinator(t)
	code, _, errb := runPush(t, srv, `{"queue":"q1"}`, "{\"n\":1}\nnot json\n")
	if code != 1 || !strings.Contains(errb, "1 bad lines") {
		t.Fatalf("exit %d: %s", code, errb)
	}
}

func TestUnknownQueueFails(t *testing.T) {
	srv := coordinator(t)
	if code, _, errb := runPush(t, srv, `{"queue":"nope"}`, "{\"n\":1}\n"); code == 0 {
		t.Fatalf("exit 0: %s", errb)
	}
}

func TestBadConfig(t *testing.T) {
	for name, cfg := range map[string]string{
		"no queue":        `{}`,
		"option as queue": `{"queue":"--help"}`,
		"key and nokeys":  `{"queue":"q1","keyField":"id","noKeys":true}`,
		"key and param":   `{"queue":"q1","keyField":"id","param":"p"}`,
		"bad timeout":     `{"queue":"q1","waitTimeout":"soon","wait":true}`,
		"unknown key":     `{"queue":"q1","queues":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if code, _, errb := runPush(t, nil, cfg, ""); code != 1 {
				t.Fatalf("exit %d, want 1: %s", code, errb)
			}
		})
	}
}

func TestArgs(t *testing.T) {
	got, err := args(config{Queue: "q1", Param: "p", Wait: true, WaitTimeout: "30m", Namespace: "other"})
	if err != nil {
		t.Fatal(err)
	}
	want := "queue push q1 -f - --param p --wait --wait-timeout 30m --namespace other"
	if strings.Join(got, " ") != want {
		t.Fatalf("args %q", strings.Join(got, " "))
	}
}
