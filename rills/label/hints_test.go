package main

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

// The starter rills whose config schemas carry the console's form hints:
// a title and a description on every property, at any depth.
var annotated = []string{"router", "devnull", "random", "inline", "mock", "duckdb",
	"js", "python", "filter", "dedupe", "json-map", "json-split", "csv-json", "json-csv", "parquet-json", "json-parquet", "decompress", "http",
	"gcs-read", "gcs-list", "gcs-write", "queue-push", "zip-list", "zip-read", "face-landmarks", "pose-landmarks",
	"s3-read", "s3-list", "s3-write", "pytorch", "sql", "shell", "slack", "sftp", "bigquery", "dbt", "kafka", "email",
	"mongodb", "redis", "elasticsearch", "clickhouse", "sqs", "pubsub"}

func configSchema(t *testing.T, name string) map[string]any {
	t.Helper()
	label, err := Label(filepath.Join("..", name))
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(label)
	if err != nil {
		t.Fatal(err)
	}
	if err := params.CheckSchema(d.ConfigSchema); err != nil {
		t.Fatalf("configSchema: %v", err)
	}
	var s map[string]any
	if err := json.Unmarshal(d.ConfigSchema, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// walkProps calls f with the pointer and schema of every property under s:
// its properties, its items' and its additionalProperties' properties.
func walkProps(base string, s map[string]any, f func(path string, p map[string]any)) {
	if props, ok := s["properties"].(map[string]any); ok {
		for k, v := range props {
			p, _ := v.(map[string]any)
			f(base+"/"+k, p)
			walkProps(base+"/"+k, p, f)
		}
	}
	if items, ok := s["items"].(map[string]any); ok {
		walkProps(base+"/*", items, f)
	}
	if ap, ok := s["additionalProperties"].(map[string]any); ok {
		walkProps(base+"/*", ap, f)
	}
}

func TestStarterSchemasAnnotated(t *testing.T) {
	for _, name := range annotated {
		t.Run(name, func(t *testing.T) {
			walkProps("", configSchema(t, name), func(path string, p map[string]any) {
				title, _ := p["title"].(string)
				desc, _ := p["description"].(string)
				if strings.TrimSpace(title) == "" || strings.TrimSpace(desc) == "" {
					t.Errorf("%s: title and description must be set", path)
				}
				if strings.Contains(desc, "\n") {
					t.Errorf("%s: description is more than one line", path)
				}
				if en, ok := p["enum"].([]any); ok {
					titles, ok := p["x-enumTitles"].([]any)
					if !ok || len(titles) != len(en) {
						t.Errorf("%s: x-enumTitles must title every enum choice", path)
					}
				}
				if ap, ok := p["additionalProperties"].(map[string]any); ok {
					if en, ok := ap["enum"].([]any); ok {
						titles, ok := ap["x-enumTitles"].([]any)
						if !ok || len(titles) != len(en) {
							t.Errorf("%s/*: x-enumTitles must title every enum choice", path)
						}
					}
				}
			})
		})
	}
}

func TestStarterSchemaHints(t *testing.T) {
	prop := func(s map[string]any, path ...string) map[string]any {
		for _, k := range path {
			if k == "*" {
				s, _ = s["items"].(map[string]any)
				continue
			}
			s, _ = s["properties"].(map[string]any)[k].(map[string]any)
		}
		return s
	}
	router := configSchema(t, "router")
	if got := prop(router, "routes", "*", "filter")["x-lang"]; got != "javascript" {
		t.Errorf("router routes[].filter x-lang = %v, want javascript", got)
	}
	if got := prop(router, "routes")["x-key"]; got != "port" {
		t.Errorf("router routes x-key = %v, want port", got)
	}
	if got := prop(router, "timeoutMs")["default"]; got != float64(1000) {
		t.Errorf("router timeoutMs default = %v, want 1000", got)
	}
	filter := configSchema(t, "filter")
	if got := prop(filter, "where")["x-lang"]; got != "javascript" {
		t.Errorf("filter where x-lang = %v, want javascript", got)
	}
	if got := prop(filter, "timeoutMs")["default"]; got != float64(1000) {
		t.Errorf("filter timeoutMs default = %v, want 1000", got)
	}
	if got := prop(configSchema(t, "dedupe"), "maxKeys")["default"]; got != float64(10000000) {
		t.Errorf("dedupe maxKeys default = %v, want 10000000", got)
	}
	toParquet := configSchema(t, "json-parquet")
	if got := prop(toParquet, "columns")["x-key"]; got != "name" {
		t.Errorf("json-parquet columns x-key = %v, want name", got)
	}
	if got := prop(toParquet, "rowGroupRows")["default"]; got != float64(100000) {
		t.Errorf("json-parquet rowGroupRows default = %v, want 100000", got)
	}
	duckdb := configSchema(t, "duckdb")
	if got := prop(duckdb, "sql")["x-lang"]; got != "sql" {
		t.Errorf("duckdb sql x-lang = %v, want sql", got)
	}
	if got := prop(duckdb, "format")["default"]; got != "ndjson" {
		t.Errorf("duckdb format default = %v, want ndjson", got)
	}
	if got := prop(configSchema(t, "inline"), "repeat")["default"]; got != float64(1) {
		t.Errorf("inline repeat default = %v, want 1", got)
	}
	js := configSchema(t, "js")
	if got := prop(js, "code")["x-lang"]; got != "javascript" {
		t.Errorf("js code x-lang = %v, want javascript", got)
	}
	if got := prop(js, "code")["x-runnel-editor"]; got != "javascript" {
		t.Errorf("js code x-runnel-editor = %v, want javascript (kept)", got)
	}
	if got := prop(js, "timeoutMs")["default"]; got != float64(1000) {
		t.Errorf("js timeoutMs default = %v, want 1000", got)
	}
	if got := prop(js, "maxReadBytes")["default"]; got != float64(16777216) {
		t.Errorf("js maxReadBytes default = %v, want 16777216", got)
	}
	if got := prop(js, "maxListItems")["default"]; got != float64(10000) {
		t.Errorf("js maxListItems default = %v, want 10000", got)
	}
	if got := prop(configSchema(t, "python"), "code")["x-lang"]; got != "text" {
		t.Errorf("python code x-lang = %v, want text", got)
	}
	http := configSchema(t, "http")
	for k, want := range map[string]any{"mode": "transform", "method": "GET", "output": "body", "timeoutMs": float64(30000), "maxBodyBytes": float64(32 << 20), "retries": float64(2)} {
		if got := prop(http, k)["default"]; got != want {
			t.Errorf("http %s default = %v, want %v", k, got, want)
		}
	}
	sql := configSchema(t, "sql")
	if got := prop(sql, "query")["x-lang"]; got != "sql" {
		t.Errorf("sql query x-lang = %v, want sql", got)
	}
	for k, want := range map[string]any{"tls": "verify-full", "emit": "rows", "batchSize": float64(500), "onConflict": "error", "connectTimeoutMs": float64(30000)} {
		if got := prop(sql, k)["default"]; got != want {
			t.Errorf("sql %s default = %v, want %v", k, got, want)
		}
	}
	shell := configSchema(t, "shell")
	if got := prop(shell, "script")["x-lang"]; got != "text" {
		t.Errorf("shell script x-lang = %v, want text", got)
	}
	for k, want := range map[string]any{"shell": "bash", "strict": true, "timeoutMs": float64(0)} {
		if got := prop(shell, k)["default"]; got != want {
			t.Errorf("shell %s default = %v, want %v", k, got, want)
		}
	}
	slack := configSchema(t, "slack")
	for k, want := range map[string]any{"mode": "each", "sendWhenEmpty": false, "maxRetries": float64(5)} {
		if got := prop(slack, k)["default"]; got != want {
			t.Errorf("slack %s default = %v, want %v", k, got, want)
		}
	}
	sftp := configSchema(t, "sftp")
	for k, want := range map[string]any{"port": float64(22), "insecureIgnoreHostKey": false, "connectTimeoutMs": float64(30000),
		"recursive": false, "afterRead": "none", "createDirs": false} {
		if got := prop(sftp, k)["default"]; got != want {
			t.Errorf("sftp %s default = %v, want %v", k, got, want)
		}
	}
	bigquery := configSchema(t, "bigquery")
	if got := prop(bigquery, "query")["x-lang"]; got != "sql" {
		t.Errorf("bigquery query x-lang = %v, want sql", got)
	}
	for k, want := range map[string]any{"dryRun": false, "writeDisposition": "append", "createDisposition": "never", "autodetect": false,
		"ignoreUnknownValues": false, "maxBadRecords": float64(0), "timeoutMs": float64(0), "maximumBytesBilled": nil} {
		if got := prop(bigquery, k)["default"]; got != want {
			t.Errorf("bigquery %s default = %v, want %v", k, got, want)
		}
	}
	kafka := configSchema(t, "kafka")
	for k, want := range map[string]any{"tls": false, "sasl": "none", "allowPlaintextSasl": false, "connectTimeoutMs": float64(30000), "timeoutMs": float64(0),
		"startFrom": "earliest", "maxMessages": float64(0), "maxWaitMs": float64(0), "valueFormat": "json", "keyFormat": "text", "acks": "all"} {
		if got := prop(kafka, k)["default"]; got != want {
			t.Errorf("kafka %s default = %v, want %v", k, got, want)
		}
	}
	email := configSchema(t, "email")
	for k, want := range map[string]any{"port": nil, "security": "starttls", "allowPlaintextAuth": false, "mode": "each", "maxMessages": float64(100),
		"sendWhenEmpty": false, "connectTimeoutMs": float64(30000), "timeoutMs": float64(120000)} {
		if got := prop(email, k)["default"]; got != want {
			t.Errorf("email %s default = %v, want %v", k, got, want)
		}
	}
	if got := prop(email, "attachRows", "format")["default"]; got != "ndjson" {
		t.Errorf("email attachRows.format default = %v, want ndjson", got)
	}
	if got := prop(email, "attachRows", "escapeFormulas")["default"]; got != true {
		t.Errorf("email attachRows.escapeFormulas default = %v, want true", got)
	}
	mongodb := configSchema(t, "mongodb")
	for k, want := range map[string]any{"srv": false, "tls": false, "authSource": "admin", "allowPlaintextAuth": false, "connectTimeoutMs": float64(30000), "timeoutMs": float64(0),
		"batchSize": float64(1000), "limit": float64(0), "maxRows": float64(0), "allowWrite": false, "onDuplicate": "fail", "merge": false} {
		if got := prop(mongodb, k)["default"]; got != want {
			t.Errorf("mongodb %s default = %v, want %v", k, got, want)
		}
	}
	redis := configSchema(t, "redis")
	for k, want := range map[string]any{"db": float64(0), "tls": false, "allowPlaintextAuth": false, "connectTimeoutMs": float64(30000), "timeoutMs": float64(0), "batchSize": float64(100),
		"maxKeys": float64(100000), "values": true, "valueFormat": "text", "maxValueBytes": float64(1048576), "into": "value", "onMissing": "null",
		"ttlSeconds": float64(0), "onlyIfAbsent": false, "hashFields": false, "side": nil, "maxLength": float64(0), "maxItems": nil} {
		if got := prop(redis, k)["default"]; got != want {
			t.Errorf("redis %s default = %v, want %v", k, got, want)
		}
	}
	elasticsearch := configSchema(t, "elasticsearch")
	for k, want := range map[string]any{"allowPlaintextAuth": false, "limit": float64(0), "maxRows": float64(0), "flatten": false, "pageSize": float64(1000), "scrollKeepAliveMinutes": float64(5),
		"op": "index", "removeIdField": false, "upsert": false, "onConflict": "fail", "onError": "fail", "refresh": false, "batchRows": float64(1000), "batchBytes": float64(5242880),
		"connectTimeoutMs": float64(30000), "requestTimeoutMs": float64(60000), "timeoutMs": float64(0)} {
		if got := prop(elasticsearch, k)["default"]; got != want {
			t.Errorf("elasticsearch %s default = %v, want %v", k, got, want)
		}
	}
	clickhouse := configSchema(t, "clickhouse")
	if got := prop(clickhouse, "sql")["x-lang"]; got != "sql" {
		t.Errorf("clickhouse sql x-lang = %v, want sql", got)
	}
	for k, want := range map[string]any{"port": nil, "tls": "verify-full", "batchRows": float64(100000), "batchBytes": float64(16777216),
		"connectTimeoutMs": float64(30000), "statementTimeoutMs": float64(0)} {
		if got := prop(clickhouse, k)["default"]; got != want {
			t.Errorf("clickhouse %s default = %v, want %v", k, got, want)
		}
	}
	dbt := configSchema(t, "dbt")
	for k, want := range map[string]any{"command": "run", "fullRefresh": false, "failFast": false, "deps": nil, "timeoutMs": float64(0)} {
		if got := prop(dbt, k)["default"]; got != want {
			t.Errorf("dbt %s default = %v, want %v", k, got, want)
		}
	}
	for k, want := range map[string]any{"sslmode": "verify-full", "threads": float64(4), "name": "runnel", "priority": "interactive", "maximumBytesBilled": nil} {
		if got := prop(dbt, "target", k)["default"]; got != want {
			t.Errorf("dbt target.%s default = %v, want %v", k, got, want)
		}
	}
	if got := prop(configSchema(t, "gcs-write"), "chunkSizeMiB")["default"]; got != float64(16) {
		t.Errorf("gcs-write chunkSizeMiB default = %v, want 16", got)
	}
	if got := prop(configSchema(t, "decompress"), "format")["default"]; got != "auto" {
		t.Errorf("decompress format default = %v, want auto", got)
	}
	for _, name := range []string{"csv-json", "json-csv"} {
		s := configSchema(t, name)
		if got := prop(s, "header")["default"]; got != true {
			t.Errorf("%s header default = %v, want true", name, got)
		}
		if got := prop(s, "delimiter")["default"]; got != "," {
			t.Errorf("%s delimiter default = %v, want ,", name, got)
		}
	}
}

// Every default is a value its own property takes: its type, range,
// pattern and enum.
func TestStarterSchemaDefaultsFit(t *testing.T) {
	for _, name := range annotated {
		t.Run(name, func(t *testing.T) {
			walkProps("", configSchema(t, name), func(path string, p map[string]any) {
				def, ok := p["default"]
				if !ok {
					return
				}
				schema, err := json.Marshal(map[string]any{"type": "object", "properties": map[string]any{"v": p}})
				if err != nil {
					t.Fatal(err)
				}
				config, err := json.Marshal(map[string]any{"v": def})
				if err != nil {
					t.Fatal(err)
				}
				errs, err := params.ValidateConfig(schema, config)
				if err != nil || len(errs) != 0 {
					t.Errorf("%s: default %v does not fit: %v %v", path, def, err, errs)
				}
			})
		})
	}
}

// The configs each starter rill took before its schema was annotated: the
// examples of its docs and the shapes its tests use. They must all still
// be valid.
func TestStarterSchemasKeepConfigs(t *testing.T) {
	configs := map[string][]string{
		"router": {
			`{"routes": [{"port": "big", "filter": "row.amount > 1000"}], "default": "rest"}`,
			`{"default": "rest", "timeoutMs": 600000}`,
			`{"routes": [], "timeoutMs": 0}`,
		},
		"devnull": {`{}`},
		"random": {
			`{"mode": "lines", "count": 1000, "rate": "100/s"}`,
			`{"mode": "bytes"}`,
			`{"mode": "lines", "count": "{{$.n}}"}`,
		},
		"inline": {
			`{"value": {"url": "https://example.com/a.csv"}}`,
			`{"value": "{{$.date}}", "repeat": 3}`,
			`{"value": null, "repeat": 0}`,
		},
		"mock": {
			`{"generate": {"count": 100, "fields": {"id": "seq", "name": "string", "amount": "float"}}, "failAfter": 50, "exitCode": 3}`,
			`{"rows": ["a", {"b": 1}, 2], "exitCode": 255, "delayMs": 5}`,
			`{"generate": {"fields": {"t": "time", "b": "bool", "i": "int"}}}`,
		},
		"duckdb": {
			`{"sql": "SELECT 1"}`,
			`{"sql": "SELECT region, count(*) AS n FROM read_parquet('s3://my-bucket/events/*.parquet') GROUP BY region", "format": "ndjson"}`,
			`{"sql": "SELECT 1", "format": "csv", "region": "eu-west-1"}`,
		},
		"js": {
			`{"code": "function transform(row) {\n  if (row.amount < 0) return null;\n  return row;\n}"}`,
			`{"code": "function transform(r){return r}", "timeoutMs": 600000}`,
			`{"code": "var seen = 0; function process(lines) { return lines; }", "timeoutMs": 0}`,
			`{"code": "function transform(r){return r}", "region": "eu-west-1", "maxReadBytes": 1, "maxListItems": 1000000}`,
		},
		"python": {
			`{"code": "import sys\nfor line in sys.stdin:\n    sys.stdout.write(line)\n"}`,
			`{"code": "print(1)", "packages": ["requests", "pandas>=2,<3", "Flask[async]~=3.0"]}`,
			`{"code": "print(1)", "packages": []}`,
		},
		"filter": {
			`{"where": "row.status === 'paid' && row.amount > 100"}`,
			`{"where": "{{$.where}}", "timeoutMs": 0}`,
		},
		"dedupe": {
			`{}`,
			`{"keys": ["user.id", "day"], "maxKeys": 100000000}`,
		},
		"json-map": {
			`{"fields": {"id": "user.id", "city": "user.address.city", "firstTag": "tags.0"}}`,
		},
		"json-split": {
			`{}`,
			`{"path": "data.rows", "with": {"order_id": "id"}, "missing": "skip"}`,
		},
		"csv-json": {
			`{}`,
			`{"delimiter": "\t", "columns": ["x", "y"]}`,
			`{"header": false, "delimiter": ";"}`,
			`{"columns": ["x", "y"], "header": false}`,
		},
		"json-csv": {
			`{}`,
			`{"columns": ["a", "b"], "header": false, "delimiter": ";"}`,
		},
		"decompress": {
			`{}`,
			`{"format": "auto"}`,
			`{"format": "gzip"}`,
			`{"format": "zip"}`,
		},
		"http": {
			`{"url": "https://api.example.com/users/{{id}}", "params": {"fields": "name,email"}, "headers": {"Accept": "application/json"}, "auth": {"credential": "example-api", "type": "bearer"}}`,
			`{"mode": "source", "url": "http://127.0.0.1:1", "auth": {"credential": "api", "type": "header", "header": "X-Api-Key", "key": "key"}}`,
			`{"method": "POST", "url": "http://example.invalid/x", "retries": 2, "body": {"n": "{{n}}"}, "output": "response", "timeoutMs": 0, "maxBodyBytes": 1}`,
			`{"method": "PUT", "url": "https://x", "body": "text", "auth": {"credential": "c", "type": "basic"}}`,
		},
		"gcs-read": {
			`{"bucket": "my-data", "prefix": "exports/2026-12-10/"}`,
			`{"bucket": "bkt", "prefix": ""}`,
			`{"bucket": "bkt", "object": "in/1.ndjson"}`,
			`{"bucket": "bkt", "objects": ["in/2.ndjson", "in/1.ndjson", "with space"]}`,
		},
		"gcs-list": {
			`{"bucket": "bkt", "prefix": "in/", "delimiter": "/"}`,
			`{"bucket": "nope"}`,
		},
		"gcs-write": {
			`{"bucket": "my-data", "object": "exports/rows.ndjson", "contentType": "application/x-ndjson"}`,
			`{"bucket": "bkt", "object": "big", "chunkSizeMiB": 1}`,
			`{"bucket": "bkt", "object": "x", "chunkSizeMiB": 256}`,
		},
		"s3-read": {
			`{"bucket": "my-data", "prefix": "exports/2026-12-22/", "region": "eu-west-1"}`,
			`{"bucket": "bkt", "prefix": ""}`,
			`{"bucket": "bkt", "key": "in/1.ndjson"}`,
			`{"bucket": "bkt", "keys": ["in/2.ndjson", "in/1.ndjson", "with space"]}`,
		},
		"s3-list": {
			`{"bucket": "my-data", "prefix": "in/", "delimiter": "/", "region": "eu-west-1"}`,
			`{"bucket": "bkt", "prefix": ""}`,
			`{"bucket": "nope"}`,
		},
		"s3-write": {
			`{"bucket": "my-data", "key": "exports/rows.ndjson", "contentType": "application/x-ndjson", "region": "eu-west-1"}`,
			`{"bucket": "bkt", "key": "big", "partSizeMiB": 5}`,
			`{"bucket": "bkt", "key": "x", "partSizeMiB": 256}`,
		},
		"queue-push": {
			`{"queue": "q1"}`,
			`{"queue": "q1", "param": "url", "namespace": "team-a"}`,
			`{"queue": "q1", "keyField": "id"}`,
			`{"queue": "q1", "noKeys": true, "wait": true, "waitTimeout": "30m"}`,
		},
		"face-landmarks": {
			`{}`,
			`{"fps": 10, "faces": 2}`,
			`{"fps": 0.5, "faces": 4, "blendshapes": false, "pose": false, "landmarks": true, "minConfidence": 0}`,
		},
		"pose-landmarks": {
			`{}`,
			`{"fps": 15, "points": [11, 12, 23, 24]}`,
			`{"fps": 0.5, "poses": 4, "points": [32, 0], "world": false, "minConfidence": 0}`,
		},
		"sql": {
			`{"driver": "postgres", "mode": "query", "credential": "db", "query": "SELECT 1"}`,
			`{"driver": "mysql", "mode": "query", "credential": "db", "host": "h", "port": 3307, "database": "d", "user": "u", "tls": "verify-full", "connectionParams": {"sql_mode": "ANSI"}, "query": "SELECT ?, ?", "params": [1, null], "statementTimeoutMs": 1000}`,
			`{"driver": "sqlserver", "mode": "query", "credential": "db", "host": "h", "database": "d", "user": "u", "connectionParams": {"app name": "x"}, "query": "SELECT @p1 AS a", "params": [1]}`,
			`{"driver": "postgres", "mode": "lookup", "credential": "db", "query": "SELECT 1 WHERE $1", "args": ["user.id"], "emit": "merged"}`,
			`{"driver": "postgres", "mode": "write", "credential": "db", "table": "sales.orders", "columns": ["id", "total"], "batchSize": 10000, "onConflict": "update", "keyColumns": ["id"], "connectTimeoutMs": 0}`,
		},
		"shell": {
			`{"script": "jq -c 'select(.amount > 1000)'"}`,
			`{"script": "echo \"$1\" \"$DAY\"", "shell": "sh", "args": ["{{$.name}}", "x"], "env": {"DAY": "{{$.day}}"}, "strict": false, "timeoutMs": 60000}`,
		},
		"slack": {
			`{"credential": "team", "channel": "#alerts", "text": "{{id}}", "threadKey": "{{id}}", "blocks": [{"type": "divider"}], "maxRetries": 0}`,
			`{"credential": "team", "text": "{{count}} rows", "mode": "summary", "sendWhenEmpty": true}`,
		},
		"sftp": {
			`{"mode": "list", "host": "h", "port": 2222, "user": "u", "credential": "box", "hostKey": "ssh-ed25519 AAAA", "path": "in", "recursive": true, "glob": "*.csv"}`,
			`{"mode": "read", "host": "h", "user": "u", "credential": "box", "afterRead": "move", "moveTo": "done", "connectTimeoutMs": 0}`,
			`{"mode": "read", "host": "h", "user": "u", "credential": "box", "insecureIgnoreHostKey": true, "paths": ["in/a.csv"], "afterRead": "delete"}`,
			`{"mode": "write", "host": "h", "user": "u", "credential": "box", "path": "/out/{{$.day}}.csv", "createDirs": true, "fileMode": "0640"}`,
		},
		"bigquery": {
			`{"project": "my-project", "mode": "query", "query": "SELECT @a", "params": {"a": [1, 2], "d": {"type": "DATE", "value": null}}, "maximumBytesBilled": 10485760}`,
			`{"project": "example.com:my-project", "location": "europe-west1", "mode": "query", "query": "SELECT 1", "dryRun": true, "timeoutMs": 0}`,
			`{"project": "my-project", "mode": "load", "dataset": "sales", "table": "orders$20261224", "writeDisposition": "truncate", "ignoreUnknownValues": true, "maxBadRecords": 3}`,
			`{"project": "my-project", "mode": "load", "dataset": "sales", "table": "orders", "createDisposition": "ifNeeded", "schema": [{"name": "id", "type": "INT64", "mode": "REQUIRED"}, {"name": "t", "type": "DATE"}]}`,
		},
		"kafka": {
			`{"mode": "consume", "brokers": ["a:9092", "b:9092"], "topic": "t", "group": "g", "startFrom": "latest", "maxMessages": 10, "maxWaitMs": 0, "valueFormat": "base64"}`,
			`{"mode": "produce", "brokers": ["a:9093"], "topic": "t.{{$.env}}", "tls": true, "sasl": "scram-sha-512", "credential": "box", "keyField": "id", "headers": {"a": "b"}, "acks": "leader"}`,
		},
		"email": {
			`{"host": "h", "credential": "mail", "from": "A <a@example.com>", "to": ["{{name}} <{{mail}}>"], "cc": ["b@example.com"], "replyTo": "{{mail}}", "subject": "s {{id}}", "text": "t", "html": "<p>{{id}}</p>", "maxMessages": 500}`,
			`{"host": "h", "port": 465, "security": "tls", "from": "a@example.com", "bcc": ["{{$.to}}"], "subject": "{{count}}", "text": "{{rows}}", "mode": "summary", "sendWhenEmpty": true, "attachRows": {"filename": "{{$.day}}.csv", "format": "csv"}, "connectTimeoutMs": 0, "timeoutMs": 60000}`,
			`{"host": "10.0.0.5", "port": 25, "security": "none", "allowPlaintextAuth": true, "credential": "mail", "from": "a@example.com", "to": ["b@example.com"], "subject": "s", "text": "t"}`,
		},
		"mongodb": {
			`{"mode": "find", "srv": true, "hosts": ["cluster0.abcde.mongodb.net"], "credential": "mongo", "database": "shop", "collection": "orders", "filter": {"status": "{{$.status}}", "at": {"$gte": {"$date": "2026-12-01T00:00:00Z"}}}, "projection": {"_id": 0}, "sort": [{"at": 1}, {"_id": -1}], "limit": 10, "maxRows": 1000000}`,
			`{"mode": "aggregate", "hosts": ["a:27017"], "database": "shop", "collection": "orders", "pipeline": "[{\"$sort\": {\"total\": -1, \"_id\": 1}}]", "timeoutMs": 60000}`,
			`{"mode": "aggregate", "hosts": ["a:27017"], "database": "shop", "collection": "orders", "pipeline": [{"$match": {"n": 1}}, {"$out": "copy"}], "allowWrite": true}`,
			`{"mode": "insert", "hosts": ["a:27017"], "database": "shop", "collection": "orders", "credential": "mongo", "allowPlaintextAuth": true, "onDuplicate": "skip", "batchSize": 500}`,
			`{"mode": "upsert", "hosts": ["a:27017", "b:27017"], "replicaSet": "rs0", "tls": true, "credential": "mongo", "authSource": "$external", "database": "shop", "collection": "prices", "keyFields": ["sku", "customer.id"], "merge": true}`,
		},
		"redis": {
			`{"mode": "scan", "host": "redis.example.com:6380", "db": 2, "tls": true, "credential": "box", "match": "cart:*", "type": "hash", "maxKeys": 1000, "valueFormat": "base64"}`,
			`{"mode": "get", "host": "h:6379", "key": "profile:{{user.id}}", "into": "profile", "onMissing": "drop", "valueFormat": "json"}`,
			`{"mode": "set", "host": "h:6379", "credential": "box", "allowPlaintextAuth": true, "key": "price:{{sku}}", "hashFields": true, "ttlSeconds": 86400}`,
			`{"mode": "publish", "host": "h:6379", "channel": "orders.{{region}}", "valueField": "body"}`,
			`{"mode": "pop", "host": "h:6379", "key": "jobs", "maxItems": 10000, "side": "right", "batchSize": 10}`,
		},
		"elasticsearch": {
			`{"mode": "search", "url": "https://search.example.com:9200", "credential": "search", "index": "logs-*,-logs-old", "query": {"term": {"status": "{{$.status}}"}}, "sort": [{"created": "desc"}, "_doc"], "source": ["customer", "total"], "maxRows": 5000, "flatten": true, "pageSize": 500, "scrollKeepAliveMinutes": 10}`,
			`{"mode": "bulk", "url": "http://es:9200/base", "credential": "search", "allowPlaintextAuth": true, "index": "products", "idField": "order.id", "removeIdField": true, "routingField": "shop", "refresh": "wait_for", "onError": "skip"}`,
			`{"mode": "bulk", "url": "https://es:9200", "index": "events", "op": "create", "idField": "id", "onConflict": "skip", "refresh": false, "batchRows": 100, "batchBytes": 1048576}`,
		},
		"sqs": {
			`{"mode": "receive", "queueUrl": "https://sqs.eu-west-1.amazonaws.com/123456789012/orders", "format": "json", "maxMessages": 500, "maxSeconds": 60, "emptyPolls": 1, "delete": "batch", "timeoutMs": 120000}`,
			`{"mode": "send", "queue": "orders.fifo", "region": "eu-west-1", "accountId": "123456789012", "bodyField": "order", "groupIdField": "customer.id", "deduplicationIdField": "id", "attributes": {"kind": "meta.kind"}}`,
		},
		"pubsub": {
			`{"mode": "pull", "project": "my-project", "subscription": "orders-sub", "format": "json", "maxMessages": 500, "maxSeconds": 60, "emptyPulls": 1, "timeoutMs": 120000}`,
			`{"mode": "publish", "project": "my-project", "region": "europe-west2", "topic": "orders", "dataField": "order", "dataFormat": "text", "attributes": {"kind": "meta.kind"}, "orderingKeyField": "customer.id"}`,
		},
		"clickhouse": {
			`{"mode": "query", "host": "ch.example.com", "credential": "warehouse", "database": "shop", "sql": "SELECT * FROM orders WHERE day = {day:Date} AND id IN {ids:Array(UInt64)}", "params": {"day": "{{$.day}}", "ids": [1, 2], "none": null}, "settings": {"output_format_json_quote_64bit_integers": true, "date_time_output_format": "iso"}}`,
			`{"mode": "write", "host": "10.0.0.7", "port": 8123, "tls": "disable", "user": "loader", "table": "shop.orders", "columns": ["id", "items.sku"], "batchRows": 5000, "batchBytes": 1048576, "settings": {"input_format_skip_unknown_fields": 1}, "statementTimeoutMs": 60000}`,
		},
		"dbt": {
			`{"project": {"bucket": "s3://my-data/dbt/", "region": "eu-west-1"}, "credential": "db", "target": {"type": "postgres", "host": "h", "port": 6432, "database": "d", "user": "u", "schema": "s", "sslmode": "require"}, "command": "build", "select": ["tag:{{$.tag}}", "+orders"], "exclude": ["path:models/x"], "vars": {"day": "{{$.day}}", "n": [1, null]}}`,
			`{"project": {"git": {"url": "https://github.com/a/b.git", "ref": "{{$.ref}}", "subdir": "dbt"}}, "target": {"type": "bigquery", "name": "prod", "threads": 8, "project": "my-project", "dataset": "d", "location": "EU", "maximumBytesBilled": 1000000000, "priority": "batch"}, "command": "test", "failFast": true, "deps": false, "timeoutMs": 600000}`,
		},
		"pytorch": {
			`{"code": "print(1)"}`,
			`{"package": "gs://my-data/train.zip", "entry": "src/train.py", "args": ["--epochs", "10"], "packages": ["einops>=0.8"]}`,
			`{"code": "print(1)", "checkpoint": {"url": "s3://my-data/ckpt/{{$.job}}/", "syncSeconds": 10}, "region": "eu-west-1"}`,
			`{"package": "{{$.package}}", "checkpoint": {"url": "{{$.checkpoints}}"}}`,
		},
	}
	for _, name := range annotated {
		t.Run(name, func(t *testing.T) {
			label, err := Label(filepath.Join("..", name))
			if err != nil {
				t.Fatal(err)
			}
			d, err := pipeline.ParseDescriptor(label)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range configs[name] {
				errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c))
				if err != nil || len(errs) != 0 {
					t.Errorf("%s: %v %v", c, err, errs)
				}
			}
		})
	}
}

func TestPytorchSchemaRefuses(t *testing.T) {
	label, err := Label(filepath.Join("..", "pytorch"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(label)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{
		`{"code": "x", "checkpoint": {"url": "gs://b/c/", "syncSeconds": 9}}`,
		`{"code": "x", "checkpoint": {}}`,
		`{"code": "x", "packages": ["-e ."]}`,
		`{"code": "x", "epochs": 1}`,
	} {
		errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c))
		if err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
}

func TestPoseLandmarksSchemaRefuses(t *testing.T) {
	label, err := Label(filepath.Join("..", "pose-landmarks"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(label)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []string{
		`{"fps": "10"}`,
		`{"poses": 1.5}`,
		`{"points": []}`,
		`{"points": [1.5]}`,
		`{"minConfidence": null}`,
		`{"world": null}`,
		`{"faces": 1}`,
	} {
		errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c))
		if err != nil || len(errs) == 0 {
			t.Errorf("%s: %v %v, want an error of the config", c, err, errs)
		}
	}
	// The schema compares no numbers (params.MaxNumberComparisons): the
	// script refuses these (test_config_errors in test_pose_landmarks.py).
	for _, c := range []string{
		`{"fps": 0}`,
		`{"poses": 5}`,
		`{"points": [33]}`,
		`{"points": [1, 1]}`,
		`{"minConfidence": 1.5}`,
	} {
		errs, err := params.ValidateConfig(d.ConfigSchema, []byte(c))
		if err != nil || len(errs) != 0 {
			t.Errorf("%s: %v %v, want it left to the script", c, err, errs)
		}
	}
}

// The console's form hints are annotations: a schema using them is in the
// subset and checks configs as it would without them.
func TestFormHintsAreAnnotations(t *testing.T) {
	schema := []byte(`{"type": "object", "properties": {
		"q": {"type": "string", "x-lang": "sql", "format": "textarea"},
		"m": {"enum": ["a", "b"], "x-enumTitles": ["A", "B"]},
		"l": {"type": "array", "x-key": "k", "items": {"type": "object", "properties": {"k": {"type": "string"}}}}}}`)
	errs, err := params.ValidateConfig(schema, []byte(`{"q": "any text", "m": "a", "l": [{"k": "x"}]}`))
	if err != nil || len(errs) != 0 {
		t.Fatalf("%v %v", err, errs)
	}
}
