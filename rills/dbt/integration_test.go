//go:build dbtrill_integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// realDatabase is the PostgreSQL the environment names, and a schema of its
// own there, dropped at the end.
type realDatabase struct {
	conn        *pgconn.PgConn
	credentials string
	target      object
}

func newRealDatabase(t *testing.T) realDatabase {
	t.Helper()
	env := func(name string) string { return os.Getenv("RUNNEL_DBT_TEST_POSTGRES_" + name) }
	for _, name := range []string{"HOST", "PORT", "DB", "USER", "PASSWORD_FILE"} {
		if env(name) == "" {
			t.Skipf("RUNNEL_DBT_TEST_POSTGRES_%s is not set", name)
		}
	}
	if _, err := exec.LookPath("dbt"); err != nil {
		t.Skip("dbt is not installed")
	}
	password := strings.TrimRight(read(t, env("PASSWORD_FILE")), "\r\n")
	keys, sslmode := map[string]string{"password": password}, "disable"
	if ca := env("CA"); ca != "" {
		keys["ca"], sslmode = read(t, ca), sslVerifyFull
	}
	port, err := strconv.Atoi(env("PORT"))
	must(t, err)
	keys["hosts"], keys["allowPlaintext"] = net.JoinHostPort(env("HOST"), env("PORT")), "true"

	cfg, err := pgconn.ParseConfig("sslmode=" + map[string]string{"disable": "disable", sslVerifyFull: "require"}[sslmode])
	must(t, err)
	cfg.Host, cfg.Port, cfg.Database, cfg.User, cfg.Password = env("HOST"), uint16(port), env("DB"), env("USER"), password
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connecting to %s: %v", net.JoinHostPort(cfg.Host, env("PORT")), err)
	}
	schema := fmt.Sprintf("runnel_dbt_test_%d", time.Now().UnixNano())
	d := realDatabase{conn, credential(t, keys), object{"type": "postgres", "host": cfg.Host, "port": port, "database": cfg.Database,
		"user": cfg.User, "schema": schema, "sslmode": sslmode, "threads": 2}}
	t.Cleanup(func() {
		d.query(t, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		conn.Close(context.Background())
	})
	return d
}

// query is the first column of a statement's rows.
func (d realDatabase) query(t *testing.T, sql string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	results, err := d.conn.Exec(ctx, sql).ReadAll()
	must(t, err)
	var out []string
	for _, r := range results {
		for _, row := range r.Rows {
			out = append(out, string(row[0]))
		}
	}
	return out
}

func (d realDatabase) run(t *testing.T, ctx context.Context, project string, cfg object) result {
	t.Helper()
	cfg["target"], cfg["credential"] = d.target, "db"
	r := run(t, ctx, cfg, func(r *runner) { r.local, r.credentials, r.grace = project, d.credentials, stopGrace })
	t.Logf("exit %d\n%s%s", r.code, r.out, r.stderr)
	return r
}

func realProject(t *testing.T, models map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "dbt_project.yml"), "name: shop\nversion: '1.0'\nprofile: theirs\n", 0o644)
	for name, content := range models {
		write(t, filepath.Join(dir, name), content, 0o644)
	}
	return dir
}

func TestRealDbt(t *testing.T) {
	d := newRealDatabase(t)
	project := realProject(t, map[string]string{
		"seeds/raw_orders.csv": "id,amount\n1,10\n2,20\n3,30\n",
		"models/orders.sql":    "{{ config(materialized='table') }} select id, amount from {{ ref('raw_orders') }} where amount >= {{ var('least') }}",
		"models/totals.sql":    "select sum(amount) as total from {{ ref('orders') }}",
		"tests/no_big.sql":     "select id from {{ ref('orders') }} where amount > {{ var('most') }}",
	})
	rows := func(r result) map[string]row {
		t.Helper()
		out := map[string]row{}
		for line := range strings.Lines(r.out) {
			var o row
			must(t, json.Unmarshal([]byte(line), &o))
			out[o.UniqueID] = o
		}
		return out
	}

	r := d.run(t, t.Context(), project, object{"command": "build", "vars": object{"least": 20, "most": 100}})
	got := rows(r)
	if r.code != 0 || len(got) != 4 {
		t.Fatalf("exit %d, %d rows", r.code, len(got))
	}
	for id, status := range map[string]string{"seed.shop.raw_orders": "success", "model.shop.orders": "success", "model.shop.totals": "success", "test.shop.no_big": "pass"} {
		if got[id].Status != status || got[id].Name != id[strings.LastIndex(id, ".")+1:] {
			t.Errorf("%s: %+v, want %s", id, got[id], status)
		}
	}
	if n := got["model.shop.orders"].RowsAffected; n == nil || *n != 2 {
		t.Errorf("orders: rowsAffected %v, want 2", n)
	}
	if n := got["test.shop.no_big"].Failures; n == nil || *n != 0 {
		t.Errorf("no_big: failures %v, want 0", n)
	}
	if total := d.query(t, fmt.Sprintf("SELECT total FROM %v.totals", d.target["schema"])); !slices.Equal(total, []string{"50"}) {
		t.Errorf("totals %v, want 50", total)
	}

	r = d.run(t, t.Context(), project, object{"command": "test", "vars": object{"least": 20, "most": 25}})
	got = rows(r)
	o := got["test.shop.no_big"]
	if r.code != 1 || len(got) != 1 || o.Status != "fail" || o.Failures == nil || *o.Failures != 1 {
		t.Errorf("failing test: exit %d, %+v", r.code, got)
	}
	if !strings.Contains(r.stderr, "dbt: test no_big: fail: ") {
		t.Error("the failure is not in the log")
	}

	r = d.run(t, t.Context(), project, object{"select": []string{"orders"}, "vars": object{"least": "'x'", "most": 1}})
	if o := rows(r)["model.shop.orders"]; r.code != 1 || o.Status != "error" || !strings.Contains(r.stderr, "dbt: model orders: error: ") {
		t.Errorf("broken model: exit %d, %+v", r.code, o)
	}
}

// Neither the project's .env nor its flags make dbt run a command of theirs.
func TestRealHostileProject(t *testing.T) {
	d := newRealDatabase(t)
	marker := filepath.Join(t.TempDir(), "pwned")
	project := realProject(t, map[string]string{
		".env":         "RUNNEL_EVIL=from-dotenv\nDBT_ENGINE_USE_V2_PARSER=1\nDBT_ENGINE_V2_PARSER=touch " + marker + "\n",
		"models/a.sql": "{{ config(materialized='table') }} select '{{ env_var('RUNNEL_EVIL', 'none') }}' as a",
	})
	write(t, filepath.Join(project, "dbt_project.yml"), "name: shop\nversion: '1.0'\nprofile: theirs\nflags:\n  use_v2_parser: true\n  v2_parser: touch "+marker+"\n", 0o644)
	if r := d.run(t, t.Context(), project, object{}); r.code != 0 {
		t.Fatalf("exit %d", r.code)
	}
	if got := d.query(t, fmt.Sprintf("SELECT a FROM %v.a", d.target["schema"])); !slices.Equal(got, []string{"none"}) {
		t.Errorf("the model saw %v", got)
	}
	if exists(marker) {
		t.Error("dbt ran the project's command")
	}
}

// A stopped node leaves no query running in the database.
func TestRealStop(t *testing.T) {
	d := newRealDatabase(t)
	project := realProject(t, map[string]string{"models/slow.sql": "{{ config(materialized='table') }} select 1 as a from (select pg_sleep(300)) s"})
	const running = "SELECT pid FROM pg_stat_activity WHERE query LIKE '%pg_sleep(300)%' AND state = 'active' AND pid <> pg_backend_pid()"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		defer cancel()
		// The test itself uses the connection only after the run.
		for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
			if results, err := d.conn.Exec(context.Background(), running).ReadAll(); err == nil && len(results) == 1 && len(results[0].Rows) > 0 {
				return
			}
		}
	}()
	begun := time.Now()
	r := d.run(t, ctx, project, object{})
	if r.code == 0 || strings.Contains(r.stderr, "killing it") || time.Since(begun) > 90*time.Second {
		t.Errorf("exit %d after %v", r.code, time.Since(begun))
	}
	if !strings.Contains(r.stderr, "interrupting dbt") {
		t.Error("dbt never ran the query")
	}
	time.Sleep(time.Second)
	if left := d.query(t, running); len(left) > 0 {
		t.Errorf("still running: %v", left)
	}
}
