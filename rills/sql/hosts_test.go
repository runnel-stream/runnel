package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"runnel.stream/runnel/rills/internal/rilltest"
)

var realDrivers = map[string]opener{driverPostgres: openPostgres, driverMySQL: openMySQL, driverSQLServer: openSQLServer}

// countingServer accepts connections, counts them and hangs up.
func countingServer(t *testing.T) (port int, accepts *atomic.Int32) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	accepts = &atomic.Int32{}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			c.Close()
		}
	}()
	return l.Addr().(*net.TCPAddr).Port, accepts
}

// login runs the real drivers with a credential db that has keys, and returns
// stderr. A login that is let through reaches the server, which hangs up: the
// node fails either way.
func login(t *testing.T, driver, conn string, keys map[string]string) string {
	t.Helper()
	files := map[string]string{}
	for k, v := range keys {
		files["db/"+k] = v
	}
	var out, errb bytes.Buffer
	code := run(context.Background(), options{open: realDrivers, credentialsDir: creds(t, files),
		configPath: rilltest.Config(t, fmt.Sprintf(`{"driver":%q,"credential":"db","mode":"query","query":"Q"%s}`, driver, conn))}, nil, &out, &errb)
	if code != 1 || strings.Contains(errb.String(), "s3cr3t") {
		t.Errorf("%s %s: exit %d, stderr %s", driver, conn, code, errb.String())
	}
	return errb.String()
}

func byHost(port int, more string) string {
	return fmt.Sprintf(`,"host":"127.0.0.1","port":%d,"database":"d","user":"u"%s`, port, more)
}

// check compares what a login said, and whether it reached the server, with
// want, the error; "" is a login that is let through.
func check(t *testing.T, name, got, want string, reached bool) {
	t.Helper()
	if want == "" {
		want = "connecting to 127.0.0.1"
	} else if reached {
		t.Errorf("%s: a connection was made", name)
	}
	if !strings.Contains(got, want) || !reached && want == "connecting to 127.0.0.1" {
		t.Errorf("%s: reached %v, stderr %s; want %q", name, reached, got, want)
	}
}

// A password is sent only to servers the operator named.
func TestPasswordNeedsHosts(t *testing.T) {
	const other, list = "is not one of those the credential db is for (its key hosts): no connection was made", "credential file db/hosts is not a list of host or host:port"
	for driver := range realDrivers {
		port, accepts := countingServer(t)
		here := fmt.Sprintf("127.0.0.1:%d", port)
		for hosts, want := range map[string]string{
			"-":                             "the credential db has a password and no key hosts, so nothing was sent: add the key hosts to it",
			"127.0.0.1":                     "",
			here:                            "",
			"db.example.com, " + here:       "",
			"db.example.com\r\n127.0.0.1\n": "",
			"*":                             "",
			"db.example.com,*\n":            "",
			"db.example.com":                "config: the server " + here + " " + other,
			"127.0.0.1:1":                   other,
			"127.0.0.10":                    other,
			" ,\n":                          "credential file db/hosts is empty",
			"SENTINEL://127.0.0.1":          list,
			"127.0.0.1:SENTINEL":            list,
			"127.0.0.1:0":                   list,
			"127.0.0.1, SENTINEL b":         list,
			"*.SENTINEL":                    list,
		} {
			name := fmt.Sprintf("%s %q", driver, hosts)
			before := accepts.Load()
			got := login(t, driver, byHost(port, ""), map[string]string{"password": "s3cr3t", "hosts": hosts})
			check(t, name, got, want, accepts.Load() != before)
			warns := strings.Count(got, "sql: WARNING: the key hosts of the credential db has *: whoever edits the Pipeline can have its login sent to any server\n")
			if star := strings.Contains(hosts, "*") && want == ""; (warns == 1) != star || strings.Contains(got, "SENTINEL") {
				t.Errorf("%s: %d warnings, stderr %s", name, warns, got)
			}
		}
	}
}

func TestHostsCompare(t *testing.T) {
	for _, tc := range []struct {
		driver, host string
		port         int
		hosts        string
		ok           bool
	}{
		{driverPostgres, "db.example.com", 0, "db.example.com:5432", true},
		{driverPostgres, "db.example.com", 0, "db.example.com:3306", false},
		{driverMySQL, "db.example.com", 0, "db.example.com:3306", true},
		{driverMySQL, "db.example.com", 0, "db.example.com:5432", false},
		{driverMySQL, "db.example.com", 3307, "db.example.com:3306", false},
		{driverPostgres, "DB.Example.com", 0, "db.example.COM", true},
		{driverPostgres, "db.example.com.", 0, "db.example.com", true},
		{driverPostgres, "my_db", 0, "my_db", true},
		{driverPostgres, "x.db.example.com", 0, "db.example.com", false},
		{driverPostgres, "::1", 0, "[0:0::1]:5432", true},
		{driverPostgres, "::1", 0, "::1", true},
		{driverPostgres, "/run/pg", 0, "db.example.com", false},
		{driverSQLServer, "db.example.com", 0, "db.example.com:1433", true},
		{driverSQLServer, "db.example.com", 0, "db.example.com:3306", false},
		{driverSQLServer, "db.example.com", 14330, "db.example.com:1433", false},
	} {
		cfg := config{Driver: tc.driver, Credential: "db", Host: tc.host, Port: tc.port, Database: "d", User: "u"}
		if err := cfg.checkConnection(); err != nil {
			t.Fatal(err)
		}
		_, err := cfg.readSecrets(creds(t, map[string]string{"db/password": "p", "db/hosts": tc.hosts}), t.Logf)
		if (err == nil) != tc.ok || err != nil && !strings.Contains(err.Error(), "is not one of those") {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

// Without TLS a password goes only when the credential allows it.
func TestPlaintextNeedsAllowPlaintext(t *testing.T) {
	const refused = "config: tls disable sends the login over a connection anyone in the network path can read, and the credential db does not allow that, so nothing was sent"
	for driver := range realDrivers {
		port, accepts := countingServer(t)
		silent, off := fmt.Sprintf("postgres://u:s3cr3t@127.0.0.1:%d/d", port), "?sslmode=disable"
		if driver == driverMySQL {
			silent, off = fmt.Sprintf("u:s3cr3t@tcp(127.0.0.1:%d)/d", port), "?tls=false"
		}
		if driver == driverSQLServer {
			silent, off = fmt.Sprintf("sqlserver://u:s3cr3t@127.0.0.1:%d", port), "?encrypt=disable"
		}
		const disable = `,"tls":"disable"`
		for _, tc := range []struct{ name, key, value, conn, allow, want string }{
			{"no key", "password", "s3cr3t", byHost(port, disable), "-", refused},
			{"yes", "password", "s3cr3t", byHost(port, disable), "yes", refused},
			{"false", "password", "s3cr3t", byHost(port, disable), "false", refused},
			{"TRUE", "password", "s3cr3t", byHost(port, disable), "TRUE", refused},
			{"empty", "password", "s3cr3t", byHost(port, disable), "", refused},
			{"true", "password", "s3cr3t", byHost(port, disable), " true\n", ""},
			{"verify-full", "password", "s3cr3t", byHost(port, ""), "-", ""},
			// The config takes TLS away from a dsn that does not speak of it.
			{"dsn", "dsn", silent, disable, "-", refused},
			{"dsn, true", "dsn", silent, disable, "true", ""},
			{"dsn, verify-full", "dsn", silent, "", "-", ""},
			// Here the operator's own text does.
			{"dsn that disables", "dsn", silent + off, disable, "-", ""},
		} {
			keys := map[string]string{tc.key: tc.value}
			if tc.allow != "-" {
				keys["allowPlaintext"] = tc.allow
			}
			before := accepts.Load()
			got := login(t, driver, tc.conn, keys)
			check(t, driver+" "+tc.name, got, tc.want, accepts.Load() != before)
		}
	}
}

// Nothing the author of a Pipeline sets changes the server of a dsn.
func TestDSNKeepsItsServer(t *testing.T) {
	port, accepts := countingServer(t)
	for _, dsn := range []string{"postgres://u:s3cr3t@/d", "user=u password=s3cr3t dbname=d"} {
		// The node unsets them, so they are set for each.
		t.Setenv("PGHOST", "127.0.0.1")
		t.Setenv("PGPORT", fmt.Sprint(port))
		// The default is a socket's directory or localhost, on the default port.
		login(t, driverPostgres, "", map[string]string{"dsn": dsn})
	}
	t.Setenv("PGSERVICE", "x")
	t.Setenv("PGSERVICEFILE", "/x")
	if got := login(t, driverPostgres, byHost(port, `,"tls":"disable"`), map[string]string{"password": "s3cr3t", "allowPlaintext": "true"}); !strings.Contains(got, "connecting to 127.0.0.1") {
		t.Errorf("PGSERVICE was read: %s", got)
	}
	accepts.Add(-1)
	if n := accepts.Load(); n != 0 {
		t.Errorf("PGHOST got %d connections", n)
	}
	for _, conn := range []string{`,"host":"evil.test"`, `,"port":1`, `,"database":"x"`, `,"user":"x"`} {
		if got := login(t, driverPostgres, conn, map[string]string{"dsn": "postgres://u:s3cr3t@127.0.0.1/d"}); !strings.Contains(got, "required with") {
			t.Errorf("%s: %s", conn, got)
		}
	}
	for _, dsn := range []string{"postgres://u:s3cr3t@h/d?service=x", "service=x password=s3cr3t", "postgres:///d?serv%69cefile=/x"} {
		if got := login(t, driverPostgres, "", map[string]string{"dsn": dsn}); !strings.Contains(got, "credential file db/dsn sets service or servicefile") {
			t.Errorf("%s", got)
		}
	}
	// Settings of connectionParams are session settings, whatever their names.
	params := map[string]string{"host": "evil.test", "hostaddr": "192.0.2.1", "port": "1", "service": "x", "tls": "false"}
	pc, err := postgresConfig(&config{Credential: "db", TLS: tlsVerifyFull, ConnectionParams: params}, secrets{dsn: "postgres://u:p@h/d"})
	if err != nil || pc.Host != "h" || pc.Port != 5432 || len(pc.Fallbacks) != 0 || pc.TLSConfig == nil {
		t.Errorf("postgres: %+v, %v", pc, err)
	}
	mc, err := mysqlConfig(&config{Credential: "db", TLS: tlsVerifyFull, ConnectionParams: params}, secrets{dsn: "u:p@tcp(h:3306)/d"})
	if err != nil || mc.Addr != "h:3306" || mc.TLS == nil {
		t.Errorf("mysql: %+v, %v", mc, err)
	}
}

// loginCase is a login with a credential of keys; want is as in check.
type loginCase struct {
	name, conn string
	keys       map[string]string
	want       string
}

func (tc loginCase) run(t *testing.T, driver string, accepts *atomic.Int32) {
	t.Helper()
	before := accepts.Load()
	got := login(t, driver, tc.conn, tc.keys)
	check(t, driver+" "+tc.name, got, tc.want, accepts.Load() != before)
	if strings.Contains(got, "SENTINEL") {
		t.Errorf("%s %s: stderr %s", driver, tc.name, got)
	}
}

// dsnTo is driver's connection string to host and port, and what it adds to
// ask for TLS that is not verified.
func dsnTo(driver, host string, port int) (dsn, require string) {
	if driver == driverMySQL {
		return fmt.Sprintf("u:s3cr3t@tcp(%s:%d)/d", host, port), "?tls=skip-verify"
	}
	if driver == driverSQLServer {
		return fmt.Sprintf("sqlserver://u:s3cr3t@%s:%d", host, port), "?encrypt=true&TrustServerCertificate=true"
	}
	return fmt.Sprintf("postgres://u:s3cr3t@%s:%d/d", host, port), "?sslmode=require"
}

// A password goes to a server that is not checked only when the credential
// allows it.
func TestRequireNeedsAllowUnverifiedTLS(t *testing.T) {
	const refused = "config: tls require does not check who the server is, so whoever is in the network path can take the login, and the credential db does not allow that, so nothing was sent"
	const hasCA = "config: tls require does not check who the server is, and the credential db has the key ca to check it with, so nothing was sent: use tls verify-full"
	const require = `,"tls":"require"`
	ca := newCA(t, "SENTINEL").pem
	for driver := range realDrivers {
		port, accepts := countingServer(t)
		silent, asks := dsnTo(driver, "127.0.0.1", port)
		for kind, secret := range map[string][2]string{"password": {"s3cr3t", byHost(port, require)}, "dsn": {silent, require}} {
			for _, tc := range []struct{ key, value, want string }{
				{"", "", refused},
				{"allowUnverifiedTLS", "yes", refused},
				{"allowUnverifiedTLS", "false", refused},
				{"allowUnverifiedTLS", "True", refused},
				{"allowUnverifiedTLS", "", refused},
				{"allowUnverifiedTLS", "true\n", ""},
				{"allowPlaintext", "true", ""},
				{"allowPlaintext", "no", refused},
			} {
				keys := map[string]string{kind: secret[0]}
				if tc.key != "" {
					keys[tc.key] = tc.value
				}
				loginCase{fmt.Sprintf("%s, %s %q", kind, tc.key, tc.value), secret[1], keys, tc.want}.run(t, driver, accepts)
			}
			loginCase{kind + ", ca", secret[1], map[string]string{kind: secret[0], "ca": ca, "allowUnverifiedTLS": "true", "allowPlaintext": "true"}, hasCA}.run(t, driver, accepts)
		}
		for _, tc := range []loginCase{
			// It allows no plain text.
			{"disable", byHost(port, `,"tls":"disable"`), map[string]string{"password": "s3cr3t", "allowUnverifiedTLS": "true"}, "config: tls disable sends the login"},
			{"verify-full", byHost(port, ""), map[string]string{"password": "s3cr3t", "ca": ca}, ""},
			// The operator's own text asks for it.
			{"dsn that requires", require, map[string]string{"dsn": silent + asks}, ""},
			{"dsn that requires, tls disable", `,"tls":"disable"`, map[string]string{"dsn": silent + asks}, ""},
			{"dsn, verify-full", "", map[string]string{"dsn": silent, "ca": ca}, ""},
		} {
			tc.run(t, driver, accepts)
		}
	}
}

// The name a server is checked for is the operator's too.
func TestTLSServerNameNeedsHosts(t *testing.T) {
	const byConfig = "config: tlsServerName is neither the config's host nor one of the servers the credential db is for (its key hosts): no connection was made"
	const byDSN = "config: tlsServerName is neither the server in the dsn of the credential db nor one of those in its key hosts: no connection was made"
	name := func(s string) string { return fmt.Sprintf(`,"tlsServerName":%q`, s) }
	for driver := range realDrivers {
		port, accepts := countingServer(t)
		dsn, asks := dsnTo(driver, "127.0.0.1", port)
		password := func(hosts string) map[string]string { return map[string]string{"password": "s3cr3t", "hosts": hosts} }
		inDSN := func(hosts string) map[string]string { return map[string]string{"dsn": dsn, "hosts": hosts} }
		for _, tc := range []loginCase{
			{"other", byHost(port, name("evil.test")), password("127.0.0.1, SENTINEL.test"), byConfig},
			{"below a listed one", byHost(port, name("x.db.test")), password("127.0.0.1, db.test"), byConfig},
			{"other, require", byHost(port, name("evil.test")+`,"tls":"require"`), map[string]string{"password": "s3cr3t", "hosts": "127.0.0.1", "allowUnverifiedTLS": "true"}, byConfig},
			{"the host", byHost(port, name("127.0.0.1")), password("127.0.0.1"), ""},
			{"listed", byHost(port, name("DB.test")), password("127.0.0.1, db.test"), ""},
			{"listed with a port", byHost(port, name("db.test")), password("127.0.0.1\ndb.test:1"), ""},
			{"any", byHost(port, name("db.test")), password("*"), ""},
			{"dsn, other", name("evil.test"), inDSN("-"), byDSN},
			{"dsn, not listed", name("evil.test"), inDSN("SENTINEL.test"), byDSN},
			{"dsn that requires, other", name("evil.test") + `,"tls":"require"`, map[string]string{"dsn": dsn + asks}, byDSN},
			{"dsn, its host", name("127.0.0.1"), inDSN("-"), ""},
			{"dsn, listed", name("db.test"), inDSN("db.test:5432"), ""},
			{"dsn, any", name("db.test"), inDSN("*"), ""},
			{"dsn, malformed list", name("db.test"), inDSN("SENTINEL://"), "credential file db/hosts is not a list"},
			{"dsn, list not read", "", inDSN("SENTINEL://"), ""},
		} {
			if driver == driverSQLServer && tc.name == "dsn, list not read" {
				continue // it is read: the server may send the login on
			}
			tc.run(t, driver, accepts)
		}
		if got := login(t, driver, name("db.test"), inDSN("*")); !strings.Contains(got, "sql: WARNING: the key hosts of the credential db has *: whoever edits the Pipeline can choose the name") {
			t.Errorf("%s: no warning: %s", driver, got)
		}
	}
}
