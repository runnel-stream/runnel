//go:build kafka_integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// TestRealKafka runs the rill on a real cluster:
//
//	cd rills/kafka && RUNNEL_KAFKA_TEST_BROKERS=127.0.0.1:9092 \
//	  go test -tags kafka_integration -run TestRealKafka -count=1 -v .
//
// RUNNEL_KAFKA_TEST_BROKERS has one or more host:port, with commas between
// them, without TLS and login. RUNNEL_KAFKA_TEST_SASL_BROKERS, optional, are
// those of a listener without TLS that wants SCRAM-SHA-256, for the user
// RUNNEL_KAFKA_TEST_USER with the password in the file
// RUNNEL_KAFKA_TEST_PASSWORD_FILE; every broker must be named there as that
// listener advertises it. It makes topics and groups named
// runnel-kafkatest-…, and deletes them at the end.
func TestRealKafka(t *testing.T) {
	brokers, saslBrokers := os.Getenv("RUNNEL_KAFKA_TEST_BROKERS"), os.Getenv("RUNNEL_KAFKA_TEST_SASL_BROKERS")
	if brokers == "" && saslBrokers == "" {
		t.Skip("neither RUNNEL_KAFKA_TEST_BROKERS nor RUNNEL_KAFKA_TEST_SASL_BROKERS is set")
	}
	t.Run("plaintext", func(t *testing.T) {
		if brokers == "" {
			t.Skip("RUNNEL_KAFKA_TEST_BROKERS is not set")
		}
		realKafka(t, brokers, "", "")
	})
	t.Run("scram-sha-256", func(t *testing.T) {
		if saslBrokers == "" {
			t.Skip("RUNNEL_KAFKA_TEST_SASL_BROKERS is not set")
		}
		b, err := os.ReadFile(os.Getenv("RUNNEL_KAFKA_TEST_PASSWORD_FILE"))
		if err != nil {
			t.Fatal("RUNNEL_KAFKA_TEST_PASSWORD_FILE cannot be read")
		}
		user, pass := os.Getenv("RUNNEL_KAFKA_TEST_USER"), strings.TrimRight(string(b), "\r\n")
		realKafka(t, saslBrokers, user, pass)

		cfg := fmt.Sprintf(`{"mode":"produce","brokers":[%q],"topic":"none","sasl":"scram-sha-256","allowPlaintextSasl":true,"credential":"box"}`,
			strings.Split(saslBrokers, ",")[0])
		r := doWith(t, cfg, creds(t, map[string]string{"username": user, "password": pass + "x", "brokers": saslBrokers, "allowPlaintext": "true"}), "")
		r.fails(t, "connecting to")
		if strings.Contains(r.err, pass) {
			t.Error("the log has the password")
		}
	})
}

func realKafka(t *testing.T, brokers, user, pass string) {
	t.Setenv(envWorkID, "")
	seeds := strings.Split(brokers, ",")
	dir, with := "", ""
	opts := []kgo.Opt{kgo.SeedBrokers(seeds...)}
	if user != "" {
		dir = creds(t, map[string]string{"username": user, "password": pass, "brokers": brokers, "allowPlaintext": "true"})
		with = `,"sasl":"scram-sha-256","allowPlaintextSasl":true,"credential":"box"`
		opts = append(opts, kgo.SASL(scram.Auth{User: user, Pass: pass}.AsSha256Mechanism()))
	}
	cl, err := kgo.NewClient(opts...)
	must(t, err)
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	name := fmt.Sprintf("runnel-kafkatest-%d", time.Now().UnixNano())
	made, err := adm.CreateTopic(ctx, 3, 1, nil, name)
	must(t, err)
	must(t, made.Err)
	t.Cleanup(func() {
		if _, err := adm.DeleteTopic(ctx, name); err != nil {
			t.Errorf("the topic %s was NOT deleted: %v", name, err)
		}
		if _, err := adm.DeleteGroups(ctx, name, name+"-work", name+"-latest"); err != nil {
			t.Errorf("the groups %s… were NOT deleted: %v", name, err)
		}
	})
	list, err := json.Marshal(seeds)
	must(t, err)
	rill := func(mode, more, in string) result {
		t.Helper()
		r := doWith(t, fmt.Sprintf(`{"mode":%q,"brokers":%s,"topic":%q%s%s}`, mode, list, name, with, more), dir, in)
		t.Logf("exit %d, stderr %s", r.code, r.err)
		if r.code != 0 {
			t.Fatal("the rill failed")
		}
		return r
	}
	group := func(suffix string) string { return fmt.Sprintf(`,"group":%q`, name+suffix) }

	rill(modeConsume, group("-latest")+`,"startFrom":"latest"`, "")

	const n = 5000
	var in strings.Builder
	for i := range n {
		fmt.Fprintf(&in, `{"id":%d,"text":"é <b>"}`+"\n", i)
	}
	rill(modeProduce, `,"keyField":"id","headers":{"source":"test"}`, in.String())

	ms := parse(t, rill(modeConsume, group("")+`,"maxMessages":1000`, "").out)
	if len(ms) != 1000 {
		t.Errorf("maxMessages 1000: %d rows", len(ms))
	}
	ms = append(ms, parse(t, rill(modeConsume, group(""), "").out)...)
	seen := map[string]bool{}
	for _, m := range ms {
		v, _ := m.Value.(map[string]any)
		if fmt.Sprint(v["id"]) != fmt.Sprint(m.Key) || v["text"] != "é <b>" || m.Headers["source"] != "test" {
			t.Fatalf("row %+v", m)
		}
		seen[fmt.Sprint(m.Key)] = true
	}
	if len(ms) != n || len(seen) != n {
		t.Errorf("%d rows, %d different, want %d", len(ms), len(seen), n)
	}
	if out := rill(modeConsume, group(""), "").out; out != "" {
		t.Errorf("a second time: %d rows, want none", len(parse(t, out)))
	}
	if got := len(parse(t, rill(modeConsume, group("-latest"), "").out)); got != n {
		t.Errorf("startFrom latest, then all that came: %d rows, want %d", got, n)
	}

	t.Run("started again", func(t *testing.T) {
		t.Setenv(envWorkID, "run-1_read")
		first := len(parse(t, rill(modeConsume, group("-work"), "").out))
		again := len(parse(t, rill(modeConsume, group("-work"), "").out))
		if first != n || again != n {
			t.Errorf("one work twice: %d and %d rows, want %d", first, again, n)
		}
		t.Setenv(envWorkID, "run-2_read")
		if out := rill(modeConsume, group("-work"), "").out; out != "" {
			t.Errorf("the next work: %d rows, want none", len(parse(t, out)))
		}
	})
}
