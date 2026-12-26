//go:build elasticsearch_integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// TestRealServer writes to an index of its own on a real Elasticsearch or
// OpenSearch server, searches it, and deletes it at the end:
//
//	ELASTICSEARCH_TEST_URL=http://127.0.0.1:9200 \
//	  go test -tags elasticsearch_integration -run TestRealServer -count=1 -v ./rills/elasticsearch
//
// A server that wants a login takes ELASTICSEARCH_TEST_USERNAME and
// ELASTICSEARCH_TEST_PASSWORD_FILE, one with a certificate of a private
// authority ELASTICSEARCH_TEST_CA_FILE.
func TestRealServer(t *testing.T) {
	server := strings.TrimRight(os.Getenv("ELASTICSEARCH_TEST_URL"), "/")
	if server == "" {
		t.Skip("ELASTICSEARCH_TEST_URL is not set")
	}
	index := fmt.Sprintf("runnel-rill-test-%d", time.Now().UnixNano())
	u, err := url.Parse(server)
	must(t, err)
	host := u.Host
	if u.Port() == "" {
		host += map[string]string{"http": ":80", "https": ":443"}[u.Scheme]
	}
	keys := map[string]string{}
	if name := os.Getenv("ELASTICSEARCH_TEST_USERNAME"); name != "" {
		b, err := os.ReadFile(os.Getenv("ELASTICSEARCH_TEST_PASSWORD_FILE"))
		must(t, err)
		keys["username"], keys["password"], keys["hosts"] = name, string(b), host
		if u.Scheme == "http" {
			keys["allowPlaintext"] = "true"
		}
	}
	if file := os.Getenv("ELASTICSEARCH_TEST_CA_FILE"); file != "" {
		b, err := os.ReadFile(file)
		must(t, err)
		keys["ca"] = string(b)
	}
	dir := creds(t, keys)
	conf := func(mode string, more obj) string {
		c := obj{"mode": mode, "url": server, "index": index}
		if len(keys) > 0 {
			c["credential"], c["allowPlaintextAuth"] = "es", true
		}
		return with(c, more)
	}

	// The index is deleted with the rill's own client, which has the login.
	t.Cleanup(func() {
		var c config
		must(t, json.Unmarshal([]byte(conf("search", nil)), &c))
		must(t, c.check())
		scrub := &scrubber{}
		sec, err := c.readSecrets(dir, scrub, t.Logf)
		must(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cl := newClient(&c, sec, options{}, scrub)
		defer cl.http.CloseIdleConnections()
		r := &request{what: "deleting " + index, method: http.MethodDelete, path: "/" + index, contentType: "application/json", limit: maxErrorBody}
		j := &job{}
		if status, _, err := cl.once(ctx, r, &j.answer); err != nil && status != http.StatusNotFound {
			t.Errorf("the test's index is left: %v", err)
		}
	})

	const n = 5000
	var in strings.Builder
	for i := range n {
		fmt.Fprintf(&in, "{\"id\":\"doc-%d\",\"n\":%d,\"even\":%v,\"text\":\"привіт <%d>\"}\n", i, i, i%2 == 0, i)
	}
	search := func(want int, more obj) []obj {
		t.Helper()
		r := runES(t, dir, conf("search", more), "")
		wantOK(t, r, fmt.Sprintf("read %d document", want))
		var rows []obj
		for line := range strings.Lines(r.out) {
			var row obj
			must(t, json.Unmarshal([]byte(line), &row))
			rows = append(rows, row)
		}
		if len(rows) != want {
			t.Fatalf("%d rows, want %d", len(rows), want)
		}
		return rows
	}
	index5000 := func() {
		t.Helper()
		r := runES(t, dir, conf("bulk", obj{"idField": "id", "refresh": "wait_for"}), in.String())
		wantOK(t, r, "indexed 5000 documents in 5 batches")
		if r.out != in.String() {
			t.Error("the rows are not passed on as they were")
		}
	}

	index5000()
	seen := map[any]bool{}
	for _, row := range search(n, obj{"pageSize": 500}) {
		seen[row["_id"]] = true
		if src := row["_source"].(obj); row["_index"] != index || src["id"] != row["_id"] || row["sort"] != nil {
			t.Fatalf("row %v", row)
		}
	}
	if len(seen) != n {
		t.Errorf("%d different documents, want %d", len(seen), n)
	}

	rows := search(50, obj{"query": obj{"bool": obj{"filter": []obj{{"range": obj{"n": obj{"lt": 100}}}, {"term": obj{"even": true}}}}},
		"sort": []any{obj{"n": "desc"}}, "source": []string{"n"}, "pageSize": 7})
	for i, row := range rows {
		want := float64(98 - 2*i)
		src := row["_source"].(obj)
		if len(src) != 1 || src["n"] != want || row["sort"].([]any)[0] != want {
			t.Fatalf("row %d: %v, want n %v", i, row, want)
		}
	}
	search(12, obj{"pageSize": 5, "limit": 12})
	wantFail(t, runES(t, dir, conf("search", obj{"maxRows": 4999}), ""), "5000 hits")

	// Again, as a node that is started again does.
	index5000()
	search(n, obj{"flatten": true})

	one := func(conf, row, want string) {
		t.Helper()
		wantOK(t, runES(t, dir, conf, row+"\n"), want)
	}
	byID := func(id string) obj { return obj{"query": obj{"ids": obj{"values": []string{id}}}, "flatten": true} }
	upsert := conf("bulk", obj{"op": "update", "idField": "id", "upsert": true, "refresh": "wait_for"})
	one(upsert, `{"id":"doc-7","more":1}`, "updated 1 document")
	one(upsert, `{"id":"new","more":2}`, "updated 1 document")
	if row := search(1, byID("doc-7"))[0]; row["n"] != 7.0 || row["more"] != 1.0 {
		t.Errorf("updated %v", row)
	}
	if row := search(1, byID("new"))[0]; row["more"] != 2.0 {
		t.Errorf("upserted %v", row)
	}
	wantFail(t, runES(t, dir, conf("bulk", obj{"op": "update", "idField": "id"}), `{"id":"missing"}`), "HTTP 404 document_missing_exception")

	one(conf("bulk", obj{"op": "create", "idField": "id", "onConflict": "skip"}), `{"id":"new"}`, "1 existed already")
	wantFail(t, runES(t, dir, conf("bulk", obj{"op": "create", "idField": "id"}), `{"id":"new"}`), "HTTP 409 version_conflict_engine_exception")
	r := runES(t, dir, conf("bulk", obj{"idField": "id", "onError": "skip"}), `{"id":"bad","n":"DOC-text"}`)
	wantOK(t, r, "1 refused and skipped", "HTTP 400")
	wantOut(t, r, "")

	del := conf("bulk", obj{"op": "delete", "idField": "id", "refresh": "wait_for"})
	one(del, `{"id":"new"}`, "deleted 1 document")
	one(del, `{"id":"new"}`, "1 were not there")
	search(n, nil)
	wantFail(t, runES(t, dir, strings.Replace(conf("search", nil), index, index+"-none", 1), ""), "HTTP 404 index_not_found_exception")
}
