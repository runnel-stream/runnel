//go:build mongodb_integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	mongooptions "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestRealMongoDB runs the rill on a real server:
//
//	cd rills/mongodb && MONGODB_TEST_HOSTS=127.0.0.1:27017 \
//	  go test -tags mongodb_integration -run TestRealMongoDB -count=1 -v .
//
// MONGODB_TEST_HOSTS has one or more host:port, with commas between them,
// without TLS. With MONGODB_TEST_USERNAME, and the password in the file
// MONGODB_TEST_PASSWORD_FILE, it logs in (the user is in the database admin,
// and may make and drop databases). It makes a database named
// runnel_mongodbtest_…, and drops it at the end.
func TestRealMongoDB(t *testing.T) {
	hosts, user := os.Getenv("MONGODB_TEST_HOSTS"), os.Getenv("MONGODB_TEST_USERNAME")
	if hosts == "" {
		t.Skip("MONGODB_TEST_HOSTS is not set")
	}
	seeds := strings.Split(hosts, ",")
	db := fmt.Sprintf("runnel_mongodbtest_%d", time.Now().UnixNano())
	opts := mongooptions.Client().SetHosts(seeds)
	dir, with, pass := "", "", ""
	if user != "" {
		b, err := os.ReadFile(os.Getenv("MONGODB_TEST_PASSWORD_FILE"))
		if err != nil {
			t.Fatal("MONGODB_TEST_PASSWORD_FILE cannot be read")
		}
		pass = strings.TrimRight(string(b), "\r\n")
		dir = creds(t, map[string]string{"username": user, "password": pass, "hosts": hosts, "allowPlaintext": "true"})
		with = `,"credential":"box","allowPlaintextAuth":true`
		opts.SetAuth(mongooptions.Credential{Username: user, Password: pass})
	}
	cl, err := mongo.Connect(opts)
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	t.Cleanup(func() {
		if err := cl.Database(db).Drop(ctx); err != nil {
			t.Errorf("the database %s was NOT dropped: %v", db, err)
		}
		_ = cl.Disconnect(ctx)
	})
	list, err := json.Marshal(seeds)
	must(t, err)
	config := func(mode, coll, more string) string {
		return fmt.Sprintf(`{"mode":%q,"hosts":%s,"database":%q,"collection":%q%s%s}`, mode, list, db, coll, with, more)
	}
	rill := func(mode, coll, more, in string, says ...string) string {
		t.Helper()
		r := doWith(t, config(mode, coll, more), dir, in)
		t.Logf("exit %d, stderr %s", r.code, r.err)
		if r.code != 0 {
			t.Fatal("the rill failed")
		}
		for _, s := range says {
			if !strings.Contains(r.err, s) {
				t.Errorf("the log does not say %q", s)
			}
		}
		if mode != modeFind && mode != modeAggregate && r.out != in {
			t.Errorf("%s: the rows were not passed on unchanged", mode)
		}
		return r.out
	}

	const n = 5000
	var in strings.Builder
	for i := range n {
		fmt.Fprintf(&in, `{"_id":%d,"group":"g%d","text":"é <b>","at":{"$date":"2026-12-26T12:00:00Z"},"in":{"id":%d}}`+"\n", i, i%5, i)
	}
	rill(modeInsert, "docs", "", in.String(), "inserted 5000")
	if out := rill(modeFind, "docs", `,"sort":[{"_id":1}]`, "", "read 5000 documents"); out != in.String() {
		t.Error("find does not give the rows that were inserted")
	}
	want := strings.Join(strings.SplitAfter(in.String(), "\n")[n-1:n], "")
	if out := rill(modeFind, "docs", `,"filter":{"_id":{"$gte":100},"group":"g4"},"sort":[{"group":1},{"_id":-1}],"limit":1`, ""); out != want {
		t.Errorf("find: %s, want %s", out, want)
	}
	doWith(t, config(modeFind, "docs", `,"maxRows":4999`), dir, "").fails(t, "maxRows")

	out := rill(modeAggregate, "docs", `,"pipeline":"[{\"$group\":{\"_id\":\"$group\",\"n\":{\"$sum\":1}}},{\"$sort\":{\"n\":-1,\"_id\":1}},{\"$limit\":2}]"`, "")
	if out != "{\"_id\":\"g0\",\"n\":1000}\n{\"_id\":\"g1\",\"n\":1000}\n" {
		t.Errorf("aggregate: %s", out)
	}
	rill(modeAggregate, "docs", `,"allowWrite":true,"pipeline":[{"$limit":7},{"$out":"copy"}]`, "", "read 0 documents")
	rill(modeFind, "copy", "", "", "read 7 documents")

	// Started again.
	doWith(t, config(modeInsert, "docs", ""), dir, in.String()).fails(t, "line 1: ", "the index _id_", "inserted 0")
	rill(modeInsert, "docs", `,"onDuplicate":"skip"`, in.String()+"{\"_id\":-1}\n", "inserted 1, skipped 5000")

	for _, c := range []struct{ coll, more string }{
		{"replaced", `,"keyFields":["_id"]`},
		{"merged", `,"keyFields":["_id"],"merge":true`},
		{"nested", `,"keyFields":["in.id","group"]`},
		{"nested-merged", `,"keyFields":["in.id","group"],"merge":true`},
	} {
		// A collection scan per row is slow without an index.
		_, err := cl.Database(db).Collection(c.coll).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "in.id", Value: 1}}})
		must(t, err)
		rill(modeUpsert, c.coll, c.more, in.String(), "matched 0 (changed 0), upserted 5000")
		rill(modeUpsert, c.coll, c.more, in.String(), "matched 5000 (changed 0), upserted 0")
		out, want := rill(modeFind, c.coll, `,"sort":[{"_id":1}]`, ""), in.String()
		if strings.Contains(c.more, "merge") {
			// The server chooses the order of the fields of a document that
			// $set makes.
			out, want = sortFields(t, out), sortFields(t, want)
		}
		if out != want {
			t.Errorf("%s: the documents are not the rows", c.coll)
		}
	}
	rill(modeUpsert, "merged", `,"keyFields":["_id"],"merge":true`, "{\"_id\":1,\"new\":true}\n", "changed 1")
	if out := rill(modeFind, "merged", `,"filter":{"_id":1}`, ""); !strings.Contains(out, `"group":"g1"`) || !strings.Contains(out, `"new":true`) {
		t.Errorf("merge: %s", out)
	}
	doWith(t, config(modeUpsert, "replaced", `,"keyFields":["group"]`), dir, "{\"_id\":-5,\"group\":\"g1\"}\n").fails(t, "line 1: MongoDB error 66")

	rill(modeDelete, "replaced", `,"keyFields":["_id"]`, "{\"_id\":{\"$gte\":0}}\n", "deleted 0")
	rill(modeDelete, "replaced", `,"keyFields":["_id"]`, "{\"_id\":3}\n{\"_id\":4}\n{\"_id\":99999}\n", "read 3 rows", "deleted 2")
	rill(modeFind, "replaced", `,"projection":{"_id":1}`, "", "read 4998 documents")

	doWith(t, config(modeFind, "docs", `,"filter":{"a":{"$nope":1}}`), dir, "").fails(t, "MongoDB error 2 (BadValue)")
	if user != "" {
		bad := creds(t, map[string]string{"username": user, "password": pass + "x", "hosts": hosts, "allowPlaintext": "true"})
		r := doWith(t, config(modeFind, "docs", ""), bad, "")
		r.fails(t, "MongoDB error 18")
		if strings.Contains(r.err, pass) {
			t.Error("the log has the password")
		}
	}
}

// sortFields is rows with the fields of each in the order of their names.
func sortFields(t *testing.T, rows string) string {
	t.Helper()
	var b strings.Builder
	for _, l := range strings.Split(strings.TrimSuffix(rows, "\n"), "\n") {
		var fields map[string]json.RawMessage // its order below is its own
		must(t, json.Unmarshal([]byte(l), &fields))
		j, err := json.Marshal(fields)
		must(t, err)
		b.Write(append(j, '\n'))
	}
	return b.String()
}
