//go:build localup

package localup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"

	"runnel.stream/runnel/internal/credcli"
	"runnel.stream/runnel/internal/install"
	"runnel.stream/runnel/internal/local"
	pl "runnel.stream/runnel/internal/pipeline"
	"runnel.stream/runnel/internal/recipecli"
	"runnel.stream/runnel/recipes"
)

const (
	recipeProject = "recipes"
	recipeEnv     = "/api/envs/" + recipeProject + "/" + environment
	// servers is the namespace of the servers the recipes talk to.
	servers     = "recipe-servers"
	serversWait = 12 * time.Minute // Elasticsearch's image is large
	// recipeRunWait is one Run with the first pull of its rills' images.
	recipeRunWait = 6 * time.Minute
	// dbtRunWait is the same for dbt, whose image has Python and dbt in it.
	dbtRunWait = 15 * time.Minute
	// dbtRefEnv names the branch, tag or commit of the public repository
	// whose examples/dbt-shop the dbt recipe builds; default main.
	dbtRefEnv = "RUNNEL_LOCALUP_DBT_REF"

	pgHost     = "pg." + servers + ".svc"
	kafkaAddr  = "broker." + servers + ".svc:9092"
	searchURL  = "http://search." + servers + ".svc:9200"
	apiURL     = "http://api." + servers + ".svc:8080/v1/orders"
	ordersJSON = `{"items":[` +
		`{"id":1,"customer":{"id":"c-1"},"total":"12.50","status":"paid","updated_at":"2026-12-26T10:00:00Z","extra":true},` +
		`{"id":2,"customer":{"id":"c-2"},"total":"7.00","status":"open","updated_at":"2026-12-26T11:00:00Z"},` +
		`{"id":3,"customer":{"id":"c-1"},"total":"99.99","status":"paid","updated_at":"2026-12-26T12:00:00Z"}]}`
	ordersCSV = "11,c-7,5.25,paid,2026-12-25T08:00:00Z\n" +
		"12,c-8,1000.10,open,2026-12-25T09:30:00Z\n" +
		"13,\"Smith, J\",0.5,paid,2026-12-25T10:00:00Z\n"
)

type obj = map[string]any

// TestRecipes runs the recipes that need no cloud account, as they are in
// recipes/ but for the servers' addresses, against a PostgreSQL, a Kafka, an
// Elasticsearch and an HTTP server in the local cluster, and reads back what
// they wrote. TLS and logins are off: the servers here have none. The dbt
// recipe fetches its project from the public repository on GitHub.
//
//	RUNNEL_LOCALUP_TAG=0.2.0 go test -tags localup ./test/localup/ -run TestRecipes -count=1 -v -timeout 45m
func TestRecipes(t *testing.T) {
	tag := os.Getenv(tagEnv)
	if tag == "" {
		t.Fatalf("set %s to the tag of published images, for example 0.2.0", tagEnv)
	}
	if d, ok := t.Deadline(); ok && time.Until(d) < goTimeout-time.Minute {
		t.Fatalf("run with -timeout %v: go test's own limit would leave the cluster behind", goTimeout)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	t.Cleanup(stop)
	ctx, cancel := context.WithTimeout(ctx, testLimit)
	defer cancel()

	if nodeExists(ctx, t) {
		t.Fatalf("a container %s exists already; this test makes and deletes that cluster and does not touch one it did not make", local.NodeContainer)
	}
	t.Cleanup(func() {
		if code := runnel(context.Background(), t, "down", "--delete-data"); code != 0 {
			t.Errorf("runnel down --delete-data: exit %d; the local cluster may be left: run it by hand", code)
		}
	})
	require.Zero(t, runnel(ctx, t, "up", "--tag", tag, "--no-console", "--no-sample", "--wait", upWait), "runnel up")

	password := startServers(ctx, t)
	credDir := t.TempDir()
	pwFile := filepath.Join(credDir, "password")
	require.NoError(t, os.WriteFile(pwFile, []byte(password), 0o600))
	// The operator's part of the credential: the one server the login is
	// for, and a yes to the connection without TLS the test server takes.
	hostsFile := filepath.Join(credDir, "hosts")
	require.NoError(t, os.WriteFile(hostsFile, []byte(pgHost+":5432"), 0o600))
	plainFile := filepath.Join(credDir, "allowPlaintext")
	require.NoError(t, os.WriteFile(plainFile, []byte("true"), 0o600))

	c, _ := openConsole(ctx, t)
	c.want(ctx, http.StatusCreated, http.MethodPost, "/api/projects", obj{
		"name": recipeProject, "environments": []obj{{"name": environment}},
	}, nil)
	waitFor(ctx, t, envWait, "the environment to be Ready", func() (bool, string) {
		code, body := c.call(ctx, http.MethodGet, recipeEnv, nil)
		var env struct {
			Phase string `json:"phase"`
		}
		return code == http.StatusOK && json.Unmarshal(body, &env) == nil && env.Phase == "Ready", answer(code, body)
	})
	var out strings.Builder
	code := credcli.Main(ctx, []string{"create", "shop-db", "--local", "--kind", "static", "--source", "static",
		"--project", recipeProject, "--from-file", "password=" + pwFile,
		"--from-file", "hosts=" + hostsFile, "--from-file", "allowPlaintext=" + plainFile}, &out, &out)
	require.Zero(t, code, "runnel credential create: %s", out.String())
	// The dbt recipe's credential: the same login under the recipe's name.
	out.Reset()
	code = credcli.Main(ctx, []string{"create", "warehouse", "--local", "--kind", "static", "--source", "static",
		"--project", recipeProject, "--from-file", "password=" + pwFile,
		"--from-file", "hosts=" + hostsFile, "--from-file", "allowPlaintext=" + plainFile}, &out, &out)
	require.Zero(t, code, "runnel credential create: %s", out.String())

	r := &recipeRun{t: t, c: c}
	for _, name := range []string{"api-to-postgres", "kafka-to-elasticsearch", "s3-csv-to-postgres", "dbt-then-slack"} {
		rec, ok := recipes.Get(name)
		require.True(t, ok, name)
		r.install(ctx, rec.Rills...)
	}
	r.install(ctx, "sql@0.1.4", "kafka@0.1.3", "elasticsearch@0.1.1") // the checks' own nodes

	db := obj{"driver": "postgres", "credential": "shop-db", "host": pgHost, "database": "shop", "user": "postgres", "tls": "disable"}
	query := func(name, sql string) []obj {
		r.apply(ctx, chain(name,
			obj{"id": "q", "rill": "sql@0.1.4", "credentials": obj{"static": "shop-db"}, "config": with(db, obj{"mode": "query", "query": sql})}))
		return r.rows(ctx, r.run(ctx, name, nil), "q")
	}
	query("make-orders", `CREATE TABLE orders (id bigint PRIMARY KEY, customer text, total numeric(12,2), status text, updated_at timestamptz, created_at timestamptz)`)

	t.Run("api-to-postgres", func(t *testing.T) {
		p := r.recipe("api-to-postgres")
		fetch := node(t, p, "fetch")
		delete(fetch, "credentials")
		cfg := fetch["config"].(obj)
		cfg["url"] = apiURL
		delete(cfg, "auth")
		local := node(t, p, "write")["config"].(obj)
		local["host"], local["user"], local["tls"] = pgHost, "postgres", "disable"
		r.apply(ctx, p)

		first := r.run(ctx, "api-to-postgres", nil)
		require.Len(t, r.rows(ctx, first, "pick"), 3, "the rows picked out of the API's answer")
		r.run(ctx, "api-to-postgres", nil) // the upsert makes a second Run harmless
		got := query("read-api-orders", `SELECT id, customer, total, status FROM orders WHERE id < 10 ORDER BY id`)
		require.Equal(t, []obj{
			{"id": 1.0, "customer": "c-1", "total": "12.50", "status": "paid"},
			{"id": 2.0, "customer": "c-2", "total": "7.00", "status": "open"},
			{"id": 3.0, "customer": "c-1", "total": "99.99", "status": "paid"},
		}, got)
	})

	t.Run("first-pipeline", func(t *testing.T) {
		// Through the command a newcomer types: the rills installed, the
		// pipeline applied, a Run started and waited for.
		apply := func(more ...string) string {
			var out strings.Builder
			args := append([]string{"apply", "first-pipeline", "--local", "--project", recipeProject, "--env", environment, "--install-rills", "--run"}, more...)
			require.Zero(t, recipecli.Main(ctx, args, &out, &out), "runnel recipe %s:\n%s", strings.Join(args, " "), out.String())
			m := regexp.MustCompile(`(?m)^Run (\S+) succeeded`).FindStringSubmatch(out.String())
			require.NotNil(t, m, out.String())
			return m[1]
		}
		whole := apply()
		first := r.records(ctx, whole, "orders", true)
		require.Len(t, first, 100, "the first hundred of the thousand orders")
		require.Contains(t, first[0], `"id":1`)

		// Forty orders, so that every row of every node can be read back.
		run := apply("--set", "orders.generate.count=40")
		orders := r.rows(ctx, run, "orders")
		require.Len(t, orders, 40)
		var paid int
		for _, o := range orders {
			if o["paid"] == true {
				paid++
			}
		}
		require.NotZero(t, paid)
		marked := r.rows(ctx, run, "mark")
		require.Len(t, marked, paid, "only the paid orders pass")
		for _, o := range marked {
			want := "small"
			if o["total"].(float64) >= 500 {
				want = "big"
			}
			require.Equal(t, want, o["size"], "%v", o)
		}
		csv := r.records(ctx, run, "csv", false)
		require.Len(t, csv, paid+1, "a header and one line per paid order")
		require.Equal(t, "id,customer,total,size,created_at", csv[0])
	})

	t.Run("s3-csv-to-postgres", func(t *testing.T) {
		// No S3 here: the node that reads it is replaced by the files'
		// content, and the rest of the recipe is as it is.
		p := r.recipe("s3-csv-to-postgres")
		spec := p["spec"].(obj)
		delete(spec, "params")
		nodes := spec["nodes"].([]any)
		require.Equal(t, "read", nodes[0].(obj)["id"])
		nodes[0] = obj{"id": "read", "rill": "inline@0.1.1", "config": obj{"value": ordersCSV}}
		cfg := node(t, p, "write")["config"].(obj)
		cfg["host"], cfg["user"], cfg["tls"] = pgHost, "postgres", "disable"
		r.apply(ctx, p)

		r.run(ctx, "s3-csv-to-postgres", nil)
		r.run(ctx, "s3-csv-to-postgres", nil)
		got := query("read-csv-orders", `SELECT id, customer, total, status, created_at FROM orders WHERE id > 10 ORDER BY id`)
		require.Equal(t, []obj{
			{"id": 11.0, "customer": "c-7", "total": "5.25", "status": "paid", "created_at": "2026-12-25T08:00:00Z"},
			{"id": 12.0, "customer": "c-8", "total": "1000.10", "status": "open", "created_at": "2026-12-25T09:30:00Z"},
			{"id": 13.0, "customer": "Smith, J", "total": "0.50", "status": "paid", "created_at": "2026-12-25T10:00:00Z"},
		}, got)
	})

	t.Run("kafka-to-elasticsearch", func(t *testing.T) {
		// Five orders, and a message whose value is no object, which the
		// recipe leaves out.
		var msgs []string
		for i := 1; i <= 5; i++ {
			msgs = append(msgs, fmt.Sprintf(`{"key":"c-%d","value":{"id":%d,"total":%g,"status":"paid"}}`, i, i, float64(i)*1.5))
		}
		msgs = append(msgs, `{"key":"c-9","value":7}`)
		r.apply(ctx, obj{"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline", "metadata": obj{"name": "produce"}, "spec": obj{
			"nodes": []any{
				obj{"id": "rows", "rill": "inline@0.1.1", "config": obj{"value": strings.Join(msgs, "\n")}},
				obj{"id": "send", "rill": "kafka@0.1.3", "config": obj{"mode": "produce", "brokers": []string{kafkaAddr}, "topic": "orders", "keyField": "key", "valueField": "value"}},
				obj{"id": "end", "rill": "devnull@0.1.0"}},
			"edges": []any{obj{"from": "rows", "to": "send"}, obj{"from": "send", "to": "end"}}}})
		r.run(ctx, "produce", nil)

		p := r.recipe("kafka-to-elasticsearch")
		read := node(t, p, "read")
		delete(read, "credentials")
		cfg := read["config"].(obj)
		cfg["brokers"], cfg["tls"] = []string{kafkaAddr}, false
		delete(cfg, "sasl")
		delete(cfg, "credential")
		index := node(t, p, "index")
		delete(index, "credentials")
		cfg = index["config"].(obj)
		cfg["url"] = searchURL
		delete(cfg, "credential")
		r.apply(ctx, p)

		shaped := r.rows(ctx, r.run(ctx, "kafka-to-elasticsearch", nil), "shape")
		require.Len(t, shaped, 5, "the documents made of the messages")
		var ids []string
		for _, d := range shaped {
			id, _ := d["kafka_id"].(string)
			require.Regexp(t, regexp.MustCompile(`^orders-\d+-\d+$`), id)
			require.Contains(t, d, "id")
			require.Contains(t, d, "kafka_time")
			ids = append(ids, id)
		}
		slices.Sort(ids)
		require.Len(t, slices.Compact(slices.Clone(ids)), 5, "every document has its own _id")
		require.Empty(t, r.rows(ctx, r.run(ctx, "kafka-to-elasticsearch", nil), "shape"), "a second Run reads nothing new")

		r.apply(ctx, chain("find",
			obj{"id": "q", "rill": "elasticsearch@0.1.1", "config": obj{"mode": "search", "url": searchURL, "index": "orders"}}))
		// A document is found once the index was refreshed, within a second.
		var found []obj
		waitFor(ctx, t, 3*recipeRunWait, "the five documents in the index", func() (bool, string) {
			found = r.rows(ctx, r.run(ctx, "find", nil), "q")
			return len(found) == 5, fmt.Sprintf("%d documents", len(found))
		})
		var got []string
		for _, d := range found {
			got = append(got, d["_id"].(string))
			src := d["_source"].(obj)
			require.NotContains(t, src, "kafka_id", "the field of the _id is not in the document")
			require.Equal(t, "paid", src["status"])
		}
		slices.Sort(got)
		require.Equal(t, ids, got, "the documents' _ids are the messages' places in the topic")
	})

	t.Run("dbt-then-slack", func(t *testing.T) {
		// The recipe's own project, examples/dbt-shop of the public
		// repository, fetched from GitHub and built by a real dbt on the
		// PostgreSQL here. No Slack here: the node that posts is left out,
		// and the rows it would read are checked instead.
		p := r.recipe("dbt-then-slack")
		models := node(t, p, "models")
		cfg := models["config"].(obj)
		git := cfg["project"].(obj)["git"].(obj)
		require.Equal(t, "examples/dbt-shop", git["subdir"])
		if ref := os.Getenv(dbtRefEnv); ref != "" {
			git["ref"] = ref
		}
		target := cfg["target"].(obj)
		target["host"], target["user"], target["sslmode"] = pgHost, "postgres", "disable"
		spec := p["spec"].(obj)
		spec["nodes"] = slices.DeleteFunc(spec["nodes"].([]any), func(n any) bool { return n.(obj)["id"] == "tell" })
		spec["edges"] = []any{obj{"from": "start", "to": "models"}, obj{"from": "models", "to": "end"}}
		r.apply(ctx, p)

		results := r.rows(ctx, r.runFor(ctx, dbtRunWait, "dbt-then-slack", nil), "models")
		require.Len(t, results, 9, "a seed, two models and six tests")
		kinds := map[string]int{}
		for _, row := range results {
			kinds[row["resourceType"].(string)]++
			require.Contains(t, []string{"success", "pass"}, row["status"], "%v", row)
			require.NotEmpty(t, row["name"], "the summary's text reads last.name") // and last.status
		}
		require.Equal(t, map[string]int{"seed": 1, "model": 2, "test": 6}, kinds)

		r.runFor(ctx, dbtRunWait, "dbt-then-slack", nil) // a second build replaces the first
		got := query("read-daily-revenue", `SELECT day::text AS day, orders, revenue FROM analytics.daily_revenue ORDER BY day`)
		require.Equal(t, []obj{
			{"day": "2026-12-26", "orders": 2.0, "revenue": "112.49"},
			{"day": "2026-12-27", "orders": 1.0, "revenue": "40.00"},
			{"day": "2026-12-28", "orders": 1.0, "revenue": "8.75"},
		}, got)
	})

	t.Run("load-then-dbt", func(t *testing.T) {
		// A load that takes forty seconds, and a real dbt behind it with
		// startAfterInput: dbt's table is made by a later transaction than
		// the load's row. Without the option dbt, which needs some ten
		// seconds to fetch and parse the project, would be done first.
		query("make-load-marks", `CREATE TABLE load_marks (at timestamptz)`)
		p := r.recipe("dbt-then-slack")
		p["metadata"].(obj)["name"] = "load-then-dbt"
		models := node(t, p, "models")
		models["startAfterInput"] = true
		cfg := models["config"].(obj)
		if ref := os.Getenv(dbtRefEnv); ref != "" {
			cfg["project"].(obj)["git"].(obj)["ref"] = ref
		}
		target := cfg["target"].(obj)
		target["host"], target["user"], target["sslmode"] = pgHost, "postgres", "disable"
		spec := p["spec"].(obj)
		spec["nodes"] = []any{
			obj{"id": "start", "rill": "inline@0.1.1", "config": obj{"value": "go"}},
			obj{"id": "load", "rill": "sql@0.1.4", "credentials": obj{"static": "shop-db"}, "config": with(db, obj{"mode": "query",
				"query": `INSERT INTO load_marks (at) SELECT clock_timestamp() FROM pg_sleep(40) RETURNING at`})},
			models,
			obj{"id": "end", "rill": "devnull@0.1.0"},
		}
		spec["edges"] = []any{obj{"from": "start", "to": "load"}, obj{"from": "load", "to": "models"}, obj{"from": "models", "to": "end"}}
		r.apply(ctx, p)

		run := r.runFor(ctx, dbtRunWait, "load-then-dbt", nil)
		require.Len(t, r.rows(ctx, run, "load"), 1, "the load's row")
		require.Len(t, r.rows(ctx, run, "models"), 9, "a seed, two models and six tests")
		_, logs := c.call(ctx, http.MethodGet, recipeEnv+"/runs/"+run+"/logs?node=models", nil)
		require.Contains(t, string(logs), "startAfterInput: the process starts when the node's input has ended; waiting")
		require.Contains(t, string(logs), "startAfterInput: the input ended after")
		got := query("read-load-order", `SELECT (SELECT xmin::text::bigint FROM pg_class WHERE oid = 'analytics.daily_revenue'::regclass) >
			(SELECT max(xmin::text::bigint) FROM load_marks) AS dbt_after_load`)
		require.Equal(t, []obj{{"dbt_after_load": true}}, got)
	})
}

// chain is a Pipeline of an inline node, n and a devnull node, for a node
// that needs an input it does not read.
func chain(name string, n obj) obj {
	return obj{"apiVersion": "runnel.stream/v1alpha1", "kind": "Pipeline", "metadata": obj{"name": name}, "spec": obj{
		"nodes": []any{obj{"id": "start", "rill": "inline@0.1.1", "config": obj{"value": "go"}}, n, obj{"id": "end", "rill": "devnull@0.1.0"}},
		"edges": []any{obj{"from": "start", "to": n["id"]}, obj{"from": n["id"], "to": "end"}}}}
}

func with(a, b obj) obj {
	out := obj{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		out[k] = v
	}
	return out
}

// node is the node id of the Pipeline p.
func node(t *testing.T, p obj, id string) obj {
	t.Helper()
	for _, n := range p["spec"].(obj)["nodes"].([]any) {
		if n.(obj)["id"] == id {
			return n.(obj)
		}
	}
	t.Fatalf("the pipeline has no node %s", id)
	return nil
}

// recipeRun applies and runs Pipelines in the test's environment.
type recipeRun struct {
	t *testing.T
	c *client
}

// recipe is the Pipeline of a recipe, as the apply tools take it.
func (r *recipeRun) recipe(name string) obj {
	r.t.Helper()
	rec, ok := recipes.Get(name)
	require.True(r.t, ok, name)
	var p obj
	require.NoError(r.t, json.Unmarshal(rec.Objects[0].Object, &p))
	return p
}

// install installs rills, each name@version, from the starter registry;
// one that is installed already is left.
func (r *recipeRun) install(ctx context.Context, refs ...string) {
	r.t.Helper()
	for _, ref := range refs {
		name, version, _ := strings.Cut(ref, "@")
		if code, _ := r.c.call(ctx, http.MethodGet, "/api/rills/"+name+"/"+version, nil); code == http.StatusOK {
			continue
		}
		waitFor(ctx, r.t, 3*time.Minute, "the rill "+ref+" to be installed", func() (bool, string) {
			code, body := r.c.call(ctx, http.MethodPost, "/api/rills/install",
				obj{"registry": install.StarterRegistry, "repository": name, "tag": version})
			return code/100 == 2, answer(code, body)
		})
	}
}

func (r *recipeRun) apply(ctx context.Context, p obj) {
	r.t.Helper()
	name := p["metadata"].(obj)["name"].(string)
	waitFor(ctx, r.t, applyWait, "the pipeline "+name+" to be applied and valid", func() (bool, string) {
		code, body := r.c.call(ctx, http.MethodPut, recipeEnv+"/bundle/pipeline/"+name+"?wait=20", p)
		var res struct {
			Applied bool  `json:"applied"`
			Valid   *bool `json:"valid"`
		}
		ok := code == http.StatusOK && json.Unmarshal(body, &res) == nil && res.Applied && res.Valid != nil && *res.Valid
		return ok, answer(code, body)
	})
}

// run starts a Run of the pipeline and waits until it has succeeded. It
// returns the Run's name.
func (r *recipeRun) run(ctx context.Context, pipeline string, params obj) string {
	r.t.Helper()
	return r.runFor(ctx, recipeRunWait, pipeline, params)
}

// runFor is run with a wait of its own.
func (r *recipeRun) runFor(ctx context.Context, wait time.Duration, pipeline string, params obj) string {
	r.t.Helper()
	body := obj{"pipeline": pipeline}
	if params != nil {
		body["params"] = params
	}
	var started struct {
		Name string `json:"name"`
	}
	r.c.want(ctx, http.StatusCreated, http.MethodPost, recipeEnv+"/runs", body, &started)
	require.NotEmpty(r.t, started.Name)
	waitFor(ctx, r.t, wait, "run "+started.Name+" to succeed", func() (bool, string) {
		code, body := r.c.call(ctx, http.MethodGet, recipeEnv+"/runs/"+started.Name, nil)
		var run struct {
			Phase   string `json:"phase"`
			Message string `json:"message"`
		}
		if code != http.StatusOK || json.Unmarshal(body, &run) != nil {
			return false, answer(code, body)
		}
		if run.Phase == "failed" || run.Phase == "cancelled" {
			_, logs := r.c.call(ctx, http.MethodGet, recipeEnv+"/runs/"+started.Name+"/logs", nil)
			r.t.Fatalf("run %s: %s: %s\n%s", started.Name, run.Phase, run.Message, logs)
		}
		return run.Phase == "succeeded", run.Phase + " " + run.Message
	})
	return started.Name
}

// rows are the records a node of a Run wrote, each a JSON object.
func (r *recipeRun) rows(ctx context.Context, run, node string) []obj {
	r.t.Helper()
	var out []obj
	for _, rec := range r.records(ctx, run, node, false) {
		var o obj
		require.NoError(r.t, json.Unmarshal([]byte(rec), &o), "record %q", rec)
		out = append(out, o)
	}
	return out
}

// startServers makes the servers the recipes talk to, in their own
// namespace of the local cluster, and waits until they are ready and the
// topic exists. It returns the database's password, made for this test.
func startServers(ctx context.Context, t *testing.T) (password string) {
	t.Helper()
	path, err := local.KubeconfigPath()
	require.NoError(t, err)
	target, err := local.Target(path) // the guard: the local cluster or nothing
	require.NoError(t, err)
	cfg, err := target.RESTConfig()
	require.NoError(t, err)
	kc, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)

	raw := make([]byte, 12)
	_, err = rand.Read(raw)
	require.NoError(t, err)
	password = hex.EncodeToString(raw)

	_, err = kc.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: servers}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = kc.CoreV1().Secrets(servers).Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "pg"},
		StringData: map[string]string{"password": password}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = kc.CoreV1().ConfigMaps(servers).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "api"},
		Data: map[string]string{"orders": ordersJSON}}, metav1.CreateOptions{})
	require.NoError(t, err)

	env := func(kv ...string) []corev1.EnvVar {
		var out []corev1.EnvVar
		for i := 0; i < len(kv); i += 2 {
			out = append(out, corev1.EnvVar{Name: kv[i], Value: kv[i+1]})
		}
		return out
	}
	server := func(name string, port int32, c corev1.Container, volumes ...corev1.Volume) {
		c.Name = name
		if c.ReadinessProbe == nil { // ready when it takes connections
			c.ReadinessProbe = &corev1.Probe{PeriodSeconds: 3, ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(port)}}}
		}
		no := false
		_, err := kc.CoreV1().Pods(servers).Create(ctx, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"app": name}},
			// Without the Services' variables: Kafka's image reads KAFKA_*.
			Spec: corev1.PodSpec{EnableServiceLinks: &no, Containers: []corev1.Container{c}, Volumes: volumes},
		}, metav1.CreateOptions{})
		require.NoError(t, err, name)
		_, err = kc.CoreV1().Services(servers).Create(ctx, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: corev1.ServiceSpec{Selector: map[string]string{"app": name},
				Ports: []corev1.ServicePort{{Port: port, TargetPort: intstr.FromInt32(port)}}},
		}, metav1.CreateOptions{})
		require.NoError(t, err, name)
	}
	server("pg", 5432, corev1.Container{Image: "postgres:17-alpine", Env: append(env("POSTGRES_DB", "shop"), corev1.EnvVar{
		Name: "POSTGRES_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "pg"}, Key: "password"}}}),
		// The image starts PostgreSQL once to set it up, on a socket only,
		// and then for good: ready is when it answers on the network.
		ReadinessProbe: &corev1.Probe{PeriodSeconds: 3, ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{Command: []string{"pg_isready", "-h", "127.0.0.1", "-U", "postgres", "-d", "shop"}}}}})
	server("broker", 9092, corev1.Container{Image: "apache/kafka:3.9.0", Env: env(
		"KAFKA_NODE_ID", "1",
		"KAFKA_PROCESS_ROLES", "broker,controller",
		"KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093",
		"KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://"+kafkaAddr,
		"KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER",
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1",
		"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1",
		"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1",
		"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")})
	server("search", 9200, corev1.Container{Image: "elasticsearch:8.17.0", Env: env(
		"discovery.type", "single-node", "xpack.security.enabled", "false", "ES_JAVA_OPTS", "-Xms512m -Xmx512m"),
		ReadinessProbe: &corev1.Probe{PeriodSeconds: 3, ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{Path: "/_cluster/health", Port: intstr.FromInt32(9200)}}}})
	server("api", 8080, corev1.Container{Image: "python:3.12-alpine",
		Command:      []string{"python", "-m", "http.server", "8080", "--directory", "/srv"},
		VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/srv/v1"}}},
		corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "api"}}}})
	// The kafka rill never makes a topic: this pod does, and tries again
	// until the broker answers.
	_, err = kc.CoreV1().Pods(servers).Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "topic"},
		Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyOnFailure, Containers: []corev1.Container{{
			Name: "topic", Image: "apache/kafka:3.9.0",
			Command: []string{"/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", kafkaAddr,
				"--create", "--if-not-exists", "--topic", "orders", "--partitions", "2"}}}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	waitFor(ctx, t, serversWait, "the servers to be ready and the topic made", func() (bool, string) {
		pods, err := kc.CoreV1().Pods(servers).List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, err.Error()
		}
		var waiting []string
		for _, p := range pods.Items {
			done := p.Status.Phase == corev1.PodSucceeded
			for _, c := range p.Status.Conditions {
				// The pod that makes the topic is done when it has ended.
				done = done || (p.Name != "topic" && c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue)
			}
			if !done {
				waiting = append(waiting, p.Name+" "+string(p.Status.Phase))
			}
		}
		return len(pods.Items) == 5 && len(waiting) == 0, strings.Join(waiting, ", ")
	})
	return password
}

// records are the first records, a hundred at most, that a node of a Run
// wrote; more than that is a failure unless more may be there.
func (r *recipeRun) records(ctx context.Context, run, node string, more bool) []string {
	r.t.Helper()
	var sample struct {
		Records   []string `json:"records"`
		Truncated bool     `json:"truncated"`
	}
	r.c.want(ctx, http.StatusOK, http.MethodGet,
		recipeEnv+"/runs/"+run+"/streams/"+node+"/"+pl.DefaultPort+"?records=100", nil, &sample)
	if !more {
		require.False(r.t, sample.Truncated)
	}
	return sample.Records
}
