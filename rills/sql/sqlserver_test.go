package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/microsoft/go-mssqldb/msdsn"

	"runnel.stream/runnel/rills/internal/rilltest"
)

func TestSQLServerConfigErrors(t *testing.T) {
	const conn = `"driver":"sqlserver","mode":"query","query":"Q","credential":"db"`
	for cfg, want := range map[string]string{
		`"host":"db\\SQLEXPRESS","database":"d","user":"u"`:           "names an instance",
		`"host":"tcp:db","database":"d","user":"u"`:                   "is not a host name or address",
		`"host":"(local)","database":"d","user":"u"`:                  "is not a host name or address",
		`"host":"db","database":"d","user":"CORP\\u"`:                 "Windows login",
		`"connectionParams":{"packet size":"1"}`:                      "packet size: want 512 to 32767",
		`"connectionParams":{"ApplicationIntent":"x"}`:                "applicationintent: want ReadOnly or ReadWrite",
		`"connectionParams":{"app name":"a","App Name":"b"}`:          "app name is given twice",
		`"mode":"write","query":"","table":"t","onConflict":"ignore"`: "keyColumns is required with onConflict ignore when the driver is sqlserver",
	} {
		if code, _, errb := runFake(t, context.Background(), &fakeDB{}, "{"+conn+","+cfg+"}", nil); code != 1 || !strings.Contains(errb, want) {
			t.Errorf("%s: exit %d: %s", cfg, code, errb)
		}
	}
	// What says who connects, to what or how it is trusted is no setting.
	for _, name := range []string{"server", "port", "database", "user id", "user", "password", "encrypt", "TrustServerCertificate", "hostNameInCertificate",
		"certificate", "serverCertificate", "tlsmin", "failoverpartner", "failoverport", "protocol", "pipe", "authenticator", "fedauth", "ServerSPN", "change password",
		"krb5-configfile", "epa enabled", "log", "dial timeout", "columnencryption", "search_path"} {
		cfg := fmt.Sprintf(`{%s,"connectionParams":{%q:"SENTINEL"}}`, conn, name)
		if code, _, errb := runFake(t, context.Background(), &fakeDB{}, cfg, nil); code != 1 || !strings.Contains(errb, "cannot be set for sqlserver") || strings.Contains(errb, "SENTINEL") {
			t.Errorf("%s: exit %d: %s", name, code, errb)
		}
		_, err := sqlserverConfig(&config{Credential: "db", TLS: tlsDisable}, secrets{dsn: "sqlserver://u:p@h?database=d&" + strings.ReplaceAll(name, " ", "+") + "=SENTINEL", allowPlaintext: true})
		if name == "database" || name == "encrypt" || name == "TrustServerCertificate" {
			continue
		}
		if err == nil || !strings.Contains(err.Error(), "db/dsn has a setting that is not supported") || strings.Contains(err.Error(), "SENTINEL") {
			t.Errorf("dsn, %s: %v", name, err)
		}
	}
}

func TestSQLServerConfig(t *testing.T) {
	cfg := config{Driver: driverSQLServer, Credential: "db", Host: "db.example.com", Database: "shop", User: "u",
		ConnectionParams: map[string]string{"App Name": "loader", "applicationintent": "readonly", "Packet Size": "8192", "workstation id": "w"}}
	if err := cfg.checkConnection(); err != nil {
		t.Fatal(err)
	}
	mc, err := sqlserverConfig(&cfg, secrets{password: secret})
	if err != nil {
		t.Fatal(err)
	}
	if mc.Host != "db.example.com" || mc.Port != 1433 || mc.Database != "shop" || mc.User != "u" || mc.Password != secret || mc.AppName != "loader" ||
		!mc.ReadOnlyIntent || mc.PacketSize != 8192 || mc.Workstation != "w" || mc.HostInCertificateProvided || len(mc.Parameters) != 0 || mc.LogFlags != 0 {
		t.Errorf("%+v", mc)
	}
	dsn := "sqlserver://us%5Fer:p%40ss%3F@[::1]:1434/?Database=shop&encrypt=true&app+name=x"
	if mc, err = sqlserverConfig(&config{Credential: "db", TLS: tlsVerifyFull}, secrets{dsn: dsn}); err != nil {
		t.Fatal(err)
	}
	if mc.Host != "::1" || mc.Port != 1434 || mc.Database != "shop" || mc.User != "us_er" || mc.Password != "p@ss?" || mc.AppName != "x" || mc.Encryption != msdsn.EncryptionRequired {
		t.Errorf("dsn: %+v", mc)
	}
	const form = "is not a SQL Server connection string"
	for dsn, want := range map[string]string{
		"sqlserver://u:SENTINEL@h/SQLEXPRESS":                    form,
		`sqlserver://u:SENTINEL@h\SQLEXPRESS`:                    form,
		"server=h;user id=u;password=SENTINEL":                   form,
		"odbc:server=h;uid=u;pwd=SENTINEL":                       form,
		"mssql://u:SENTINEL@h":                                   form,
		"sqlserver://u:SENTINEL@":                                form,
		"sqlserver://u:SENTINEL@h:0":                             form,
		"sqlserver://u:SENTINEL@h:70000":                         form,
		"sqlserver://h?database=d":                               form,
		"sqlserver://u@h":                                        "has no user or no password",
		"sqlserver://CORP%5Cu:SENTINEL@h":                        "Windows login",
		"sqlserver://u:p@h?database=a&Database=b":                "gives a setting twice",
		"sqlserver://u:p@h?database=a&database=b":                "gives a setting twice",
		"sqlserver://u:p@h?packet+size=SENTINEL":                 "sets packet size: want",
		"sqlserver://u:p@h?ApplicationIntent=ReadOnly":           "names no database",
		"sqlserver://u:p@h?encrypt=":                             "is not true, false or disable",
		"sqlserver://u:p@h?SENTINEL":                             "has a setting that is not supported",
		"sqlserver://u:p@h?encrypt=t&TrustServerCertificate=":    "TrustServerCertificate that is not",
		"sqlserver://u:p@h?encrypt=t&TrustServerCertificate=abc": "TrustServerCertificate that is not",
	} {
		_, err := sqlserverConfig(&config{Credential: "db", TLS: tlsVerifyFull}, secrets{dsn: dsn})
		if err == nil || !strings.Contains(err.Error(), "credential file db/dsn ") || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "SENTINEL") {
			t.Errorf("%s: %v", dsn, err)
		}
	}
	// encrypt=false is TLS for the login elsewhere, and none here: the text
	// alone does not allow that.
	_, err = sqlserverConfig(&config{Credential: "db", TLS: tlsDisable}, secrets{dsn: "sqlserver://u:p@h?encrypt=false"})
	if err == nil || !strings.Contains(err.Error(), "allowPlaintext") {
		t.Errorf("encrypt=false: %v", err)
	}
}

func TestLoginDialer(t *testing.T) {
	list := func(s string) *hostList {
		cfg := config{Credential: "db"}
		l, err := cfg.readHosts(creds(t, map[string]string{"db/hosts": s}))
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	own := hostEntry{"h.example", 1433}
	for _, tc := range []struct {
		own     hostEntry
		hosts   *hostList
		network string
		addr    string
		ok      bool
	}{
		{hostEntry{}, list("a.test, b.test:1433"), "tcp", "a.test:11000", true},
		{hostEntry{}, list("a.test, b.test:1433"), "tcp", "B.test.:1433", true},
		{hostEntry{}, list("a.test, b.test:1433"), "tcp", "b.test:1434", false},
		{hostEntry{}, list("a.test"), "tcp", "x.a.test:1433", false},
		{hostEntry{}, list("a.test"), "udp", "a.test:1434", false},
		{hostEntry{}, list("::1"), "tcp", "[0::1]:1433", true},
		{hostEntry{}, list("*"), "tcp", "any.test:1", true},
		{hostEntry{}, nil, "tcp", "a.test:1433", false},
		{hostEntry{}, list("a.test"), "tcp", ":1433", false},
		{own, nil, "tcp", "H.example:1433", true},
		{own, nil, "tcp", "h.example:1434", false},
		{own, nil, "tcp", "evil.test:1433", false},
		{own, list("a.test"), "tcp", "a.test:5", true},
	} {
		dialed := ""
		d := &loginDialer{ctx: context.Background(), credential: "db", own: tc.own, hosts: tc.hosts, dial: func(_ context.Context, _, addr string) (net.Conn, error) {
			dialed = addr
			return nil, errors.New("dialed")
		}}
		_, err := d.DialContext(context.Background(), tc.network, tc.addr)
		if (dialed != "") != tc.ok || err == nil || !tc.ok && (d.refused == nil || !strings.Contains(err.Error(), strings.Split(tc.addr, ":")[0])) {
			t.Errorf("%+v: dialed %q, %v", tc, dialed, err)
		}
		if !tc.ok && tc.network == "tcp" && !strings.Contains(err.Error(), "add it to the credential's key hosts") {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}

// tdsRead reads one message of SQL Server's protocol.
func tdsRead(r io.Reader) (typ byte, msg []byte, err error) {
	for {
		h := make([]byte, 8)
		if _, err := io.ReadFull(r, h); err != nil {
			return 0, nil, err
		}
		b := make([]byte, int(binary.BigEndian.Uint16(h[2:]))-8)
		if _, err := io.ReadFull(r, b); err != nil {
			return 0, nil, err
		}
		if msg = append(msg, b...); h[1]&1 != 0 {
			return h[0], msg, nil
		}
	}
}

func tdsWrite(w io.Writer, typ byte, msg []byte) error {
	h := []byte{typ, 1, 0, 0, 0, 0, 1, 0}
	binary.BigEndian.PutUint16(h[2:], uint16(len(msg)+8))
	_, err := w.Write(append(h, msg...))
	return err
}

// tdsPrelogin answers a client's first message; encrypt is 0 (off), 1 (on), 2
// (not supported) or 3 (required).
func tdsPrelogin(c net.Conn, encrypt byte) error {
	if _, _, err := tdsRead(c); err != nil {
		return err
	}
	return tdsWrite(c, 4, []byte{0, 0, 11, 0, 6, 1, 0, 17, 0, 1, 0xff, 16, 0, 0, 0, 0, 0, encrypt})
}

// tdsHandshake is a connection whose TLS handshake goes inside messages.
type tdsHandshake struct {
	net.Conn
	wrapped bool
	rest    []byte
}

func (h *tdsHandshake) Read(b []byte) (int, error) {
	if len(h.rest) == 0 {
		if !h.wrapped {
			return h.Conn.Read(b)
		}
		var err error
		if _, h.rest, err = tdsRead(h.Conn); err != nil {
			return 0, err
		}
	}
	n := copy(b, h.rest)
	h.rest = h.rest[n:]
	return n, nil
}

func (h *tdsHandshake) Write(b []byte) (int, error) {
	if !h.wrapped {
		return h.Conn.Write(b)
	}
	return len(b), tdsWrite(h.Conn, 18, b)
}

func ucs2(s string) (b []byte) {
	for _, u := range utf16.Encode([]rune(s)) {
		b = binary.LittleEndian.AppendUint16(b, u)
	}
	return b
}

// tdsRoute sends a client that has logged in on to host and port.
func tdsRoute(host string, port int) []byte {
	name := ucs2(host)
	val := binary.LittleEndian.AppendUint16([]byte{0}, uint16(port))
	val = binary.LittleEndian.AppendUint16(val, uint16(len(host)))
	val = append(val, name...)
	env := binary.LittleEndian.AppendUint16([]byte{20}, uint16(len(val)))
	env = append(append(env, val...), 0, 0)
	return append(binary.LittleEndian.AppendUint16([]byte{0xe3}, uint16(len(env))), env...)
}

// tdsError is an error of the server's.
func tdsError(number int, text string) []byte {
	b := binary.LittleEndian.AppendUint32(nil, uint32(number))
	b = append(b, 1, 14)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(text)))
	b = append(append(b, ucs2(text)...), 0, 0, 1, 0, 0, 0)
	return append(binary.LittleEndian.AppendUint16([]byte{0xaa}, uint16(len(b))), b...)
}

var (
	tdsLoginAck = append([]byte{0xad, 10, 0, 1, 0x74, 0, 0, 4, 0}, 16, 0, 0, 0)
	tdsDone     = append([]byte{0xfd, 0, 0}, make([]byte, 10)...)
	tdsFailed   = append([]byte{0xfd, 2, 0}, make([]byte, 10)...)
)

// tdsServer answers each login with reply and sends the login's bytes; with a
// certificate it has TLS.
func tdsServer(t *testing.T, encrypt byte, cert *tls.Certificate, reply []byte) (port int, logins chan []byte) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	logins = make(chan []byte, 10)
	serve := func(c net.Conn) {
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(10 * time.Second))
		if tdsPrelogin(c, encrypt) != nil {
			return
		}
		if cert != nil {
			h := &tdsHandshake{Conn: c, wrapped: true}
			tc := tls.Server(h, &tls.Config{Certificates: []tls.Certificate{*cert}, MaxVersion: tls.VersionTLS12})
			if tc.Handshake() != nil {
				return
			}
			h.wrapped = false
			c = tc
		}
		typ, msg, err := tdsRead(c)
		if err != nil || typ != 16 {
			return
		}
		logins <- msg
		_ = tdsWrite(c, 4, reply)
		_, _, _ = tdsRead(c)
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return l.Addr().(*net.TCPAddr).Port, logins
}

func sqlserverRun(t *testing.T, files map[string]string, conn string) string {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(context.Background(), options{open: realDrivers, credentialsDir: creds(t, files),
		configPath: rilltest.Config(t, `{"driver":"sqlserver","credential":"db","mode":"query","query":"SELECT 1 AS a"`+conn+`}`)}, nil, &out, &errb)
	if code != 1 || strings.Contains(errb.String(), "s3cr3t") {
		t.Errorf("exit %d: %s", code, errb.String())
	}
	return errb.String()
}

// A server sends the login on to another: the password follows only to one of
// the credential's hosts.
func TestSQLServerLoginSentOn(t *testing.T) {
	second, logins := tdsServer(t, 2, nil, append(tdsError(18456, "Login failed for user 'SENTINEL'."), tdsFailed...))
	routed := append(append(tdsRoute("127.0.0.1", second), tdsLoginAck...), tdsDone...)
	first, firstLogins := tdsServer(t, 2, nil, routed)
	here := fmt.Sprintf("127.0.0.1:%d", first)
	refused := fmt.Sprintf(`the server sent the login on to "127.0.0.1:%d", which is not one of the servers the credential db is for: nothing was sent to it`, second)
	const failed = "database error 18456: Login failed for user '…'."
	dsn := "sqlserver://u:s3cr3t@" + here + "?encrypt=disable"
	for _, tc := range []struct {
		name  string
		files map[string]string
		conn  string
		want  string
	}{
		{"listed with its port only", map[string]string{"db/password": "s3cr3t", "db/hosts": here}, byHost(first, `,"tls":"disable"`), refused},
		{"both listed", map[string]string{"db/password": "s3cr3t", "db/hosts": here + fmt.Sprintf("\n127.0.0.1:%d", second)}, byHost(first, `,"tls":"disable"`), failed},
		{"dsn", map[string]string{"db/dsn": dsn}, `,"tls":"disable"`, refused},
		{"dsn, other hosts", map[string]string{"db/dsn": dsn, "db/hosts": "db.test"}, `,"tls":"disable"`, refused},
		{"dsn, listed", map[string]string{"db/dsn": dsn, "db/hosts": "127.0.0.1"}, `,"tls":"disable"`, failed},
	} {
		tc.files["db/allowPlaintext"] = "true"
		got := sqlserverRun(t, tc.files, tc.conn)
		if !strings.Contains(got, tc.want) || strings.Contains(got, "SENTINEL") || len(firstLogins) != 1 || len(logins) != map[bool]int{true: 1}[tc.want == failed] {
			t.Errorf("%s: %d, then %d logins: %s", tc.name, len(firstLogins), len(logins), got)
		}
		<-firstLogins
		for len(logins) > 0 {
			<-logins
		}
	}
	// To a named instance without a port: the driver would ask for it over UDP.
	named, _ := tdsServer(t, 2, nil, append(append(tdsRoute(`127.0.0.1\X`, 0), tdsLoginAck...), tdsDone...))
	got := sqlserverRun(t, map[string]string{"db/password": "s3cr3t", "db/hosts": "*", "db/allowPlaintext": "true"}, byHost(named, `,"tls":"disable"`))
	if !strings.Contains(got, `named instance of "127.0.0.1" without its port`) {
		t.Errorf("named instance: %s", got)
	}
}

// The server a login is sent on to is checked for its own name.
func TestSQLServerSentOnIsVerified(t *testing.T) {
	ca := newCA(t, "ca")
	cert := ca.server(time.Now().Add(time.Hour)) // for db.test
	second, logins := tdsServer(t, 1, &cert, append(tdsError(18456, "no"), tdsFailed...))
	first, _ := tdsServer(t, 1, &cert, append(append(tdsRoute("127.0.0.1", second), tdsLoginAck...), tdsDone...))
	connect := func(serverName string) (*msdsn.Config, error) {
		cfg := &config{Driver: driverSQLServer, Credential: "db", Host: "db.test", Port: first, Database: "d", User: "u", TLS: tlsVerifyFull, TLSServerName: serverName}
		caPool, _ := parseCA([]byte(ca.pem))
		mc, err := sqlserverConfig(cfg, secrets{password: "p", ca: caPool})
		if err != nil {
			t.Fatal(err)
		}
		c := mssql.NewConnectorConfig(*mc)
		c.Dialer = &loginDialer{ctx: context.Background(), hosts: &hostList{any: true}, dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, strings.Replace(addr, "db.test", "127.0.0.1", 1))
		}}
		_, err = c.Connect(context.Background())
		return mc, err
	}
	// The first server is db.test, the second one has no certificate for 127.0.0.1.
	if _, err := connect(""); err == nil || !strings.Contains(err.Error(), "cannot validate certificate for 127.0.0.1") || len(logins) != 0 {
		t.Errorf("own name: %v, %d logins", err, len(logins))
	}
	if _, err := connect("db.test"); err == nil || !strings.Contains(err.Error(), "no (18456)") || len(logins) != 1 {
		t.Errorf("tlsServerName: %v, %d logins", err, len(logins))
	}
}

// A server that has no TLS, or takes it back after the login, gets no login
// unless the mode is disable; one that insists on it is checked.
func TestSQLServerNoSilentPlaintext(t *testing.T) {
	keys := map[string]string{"db/password": "s3cr3t", "db/allowUnverifiedTLS": "true"}
	for _, mode := range []string{tlsRequire, tlsVerifyFull} {
		for _, encrypt := range []byte{0, 2} {
			port, logins := tdsServer(t, encrypt, nil, nil)
			if got := sqlserverRun(t, keys, byHost(port, fmt.Sprintf(`,"tls":%q`, mode))); !strings.Contains(got, "server does not support encryption") || len(logins) != 0 {
				t.Errorf("%s, server %d: %d logins: %s", mode, encrypt, len(logins), got)
			}
		}
	}
	cert := newCA(t, "x").server(time.Now().Add(time.Hour))
	port, logins := tdsServer(t, 3, &cert, nil)
	keys["db/allowPlaintext"] = "true"
	if got := sqlserverRun(t, keys, byHost(port, `,"tls":"disable"`)); !strings.Contains(got, "not trusted") || len(logins) != 0 {
		t.Errorf("disable, server insists: %d logins: %s", len(logins), got)
	}
}

// A server that takes the connection and says nothing, and one that says
// what makes the driver panic.
func TestSQLServerLoginEnds(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	keys := map[string]string{"db/password": "s3cr3t", "db/allowPlaintext": "true"}
	start := time.Now()
	got := sqlserverRun(t, keys, byHost(l.Addr().(*net.TCPAddr).Port, `,"connectTimeoutMs":200`))
	if d := time.Since(start); d > 5*time.Second || !strings.Contains(got, "no login within 200 ms (connectTimeoutMs)") {
		t.Errorf("%s: %s", d, got)
	}
	port, _ := tdsServer(t, 2, nil, []byte{0xed, 1, 0, 1}) // a Windows login's challenge
	if got := sqlserverRun(t, keys, byHost(port, `,"tls":"disable"`)); !strings.Contains(got, "the server's answer could not be read") {
		t.Errorf("challenge: %s", got)
	}
}

func TestSQLServerPlaceholders(t *testing.T) {
	for query, want := range map[string]int{
		"SELECT 1":                                 0,
		"SELECT @p1, @P2, @p1":                     2,
		"SELECT @p10+@p2":                          10,
		"SELECT '@p1', \"@p2\", [@p3]]":            0,
		"SELECT 'it''s @p4', @p1":                  1,
		"-- @p2\nSELECT @p1 /* @p3\n */":           1,
		"SELECT @@p1, @p1x, @p, x@p1, @p01, @page": 0,
		"SELECT * FROM t WHERE a=@p1;":             1,
		"SELECT @p99999999999999999999":            0,
	} {
		if got := sqlserverPlaceholders(query); got != want {
			t.Errorf("%s: %d, want %d", query, got, want)
		}
	}
}

func TestSQLServerValuesToJSON(t *testing.T) {
	at := time.Date(2026, 12, 24, 10, 0, 0, 500_000_000, time.FixedZone("", 7200))
	utc := time.Date(2026, 12, 24, 10, 0, 0, 123_456_700, time.UTC)
	for _, tc := range []struct {
		typ  string
		v    any
		want string
	}{
		{"INT", nil, `null`},
		{"BIT", true, `true`},
		{"TINYINT", int64(255), `255`},
		{"BIGINT", int64(-1 << 53), `-9007199254740992`},
		{"BIGINT", int64(1<<53 + 1), `"9007199254740993"`},
		{"DECIMAL", []byte("12345678901234567890.10"), `"12345678901234567890.10"`},
		{"MONEY", []byte("-0.0500"), `"-0.0500"`},
		{"SMALLMONEY", []byte("1.0000"), `"1.0000"`},
		{"REAL", float64(float32(0.1)), `0.1`},
		{"FLOAT", 0.1, `0.1`},
		{"NVARCHAR", "a\"<é", `"a\"<é"`},
		{"XML", "<a/>", `"<a/>"`},
		// The bytes as SQL Server keeps 0192d3a4-1b2c-7def-8123-456789abcdef.
		{"UNIQUEIDENTIFIER", []byte{0xa4, 0xd3, 0x92, 0x01, 0x2c, 0x1b, 0xef, 0x7d, 0x81, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}, `"0192d3a4-1b2c-7def-8123-456789abcdef"`},
		{"DATE", utc, `"2026-12-24"`},
		{"TIME", utc, `"10:00:00.1234567"`},
		{"TIME", utc.Truncate(time.Second), `"10:00:00"`},
		{"DATETIME2", utc, `"2026-12-24T10:00:00.1234567Z"`},
		{"DATETIMEOFFSET", at, `"2026-12-24T08:00:00.5Z"`},
		{"BINARY", []byte{0, 255}, `"AP8="`},
		{"VARBINARY", []byte{}, `""`},
		{"HIERARCHYID", []byte{0x58}, `"WA=="`},
		{"SQL_VARIANT", int64(5), `5`},
	} {
		if got, err := mssqlJSON(tc.typ, tc.v); err != nil || string(got) != tc.want {
			t.Errorf("%s %v: %s, %v; want %s", tc.typ, tc.v, got, err, tc.want)
		}
	}
	if _, err := mssqlJSON("UNIQUEIDENTIFIER", []byte{1}); err == nil {
		t.Error("a short uniqueidentifier was read")
	}
}

func TestSQLServerParams(t *testing.T) {
	for _, tc := range []struct {
		typ, in string
		want    any
	}{
		{"", `null`, nil},
		{"varbinary", `null`, []byte(nil)},
		{"varbinary", `"AP8="`, []byte{0, 255}},
		{"image", `""`, []byte{}},
		{"", `"é"`, "é"},
		{"", `true`, true},
		{"", `5`, int64(5)},
		{"", `1e3`, int64(1000)},
		{"", `1.25`, 1.25},
		{"", `12345678901234567.25`, "12345678901234567.25"},
		{"", `9007199254740993`, int64(9007199254740993)},
		{"", `18446744073709551616`, "18446744073709551616"},
		{"", `[1,"a"]`, `[1,"a"]`},
		{"nvarchar", `{"a": 1}`, `{"a": 1}`},
		{"nvarchar", `5.0`, "5.0"},
		{"nvarchar", `false`, "false"},
		{"varchar", `"abc"`, mssql.VarChar("abc")},
		{"varchar", `"é"`, "é"},
		{"varchar", `""`, ""},
		{"int", `true`, int64(1)},
		{"int", `false`, int64(0)},
		{"int", `5.0`, int64(5)},
		{"int", `5.5`, "5.5"},
		{"bigint", `"9007199254740993"`, "9007199254740993"},
		{"bit", `false`, false},
		{"decimal", `1.10`, "1.10"},
		{"decimal", `12.5E-3`, "0.0125"},
		{"money", `-1.5e+2`, "-150"},
		{"decimal", `1e999999999`, "1e999999999"},
		{"float", `1.5e+20`, 1.5e20},
		{"real", `1e999`, "1e999"},
		{"datetime2", `"2026-12-24T10:00:00.1234567+02:00"`, "2026-12-24T08:00:00.1234567"},
		{"datetime", `"2026-12-24T10:00:00.123456Z"`, "2026-12-24T10:00:00.123"},
		{"datetime", `"2026-12-24"`, "2026-12-24T00:00:00"},
		{"smalldatetime", `"2026-12-24 10:01:00"`, "2026-12-24T10:01:00"},
		{"datetimeoffset", `"2026-12-24T10:00:00.123456789+02:00"`, "2026-12-24T10:00:00.1234567+02:00"},
		{"datetime", `"yesterday"`, "yesterday"},
		{"date", `"2026-12-24"`, "2026-12-24"},
		{"uniqueidentifier", `"0192d3a4-1b2c-7def-8123-456789abcdef"`, "0192d3a4-1b2c-7def-8123-456789abcdef"},
	} {
		got, err := mssqlParam(tc.typ, json.RawMessage(tc.in))
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s %s: %#v, %v; want %#v", tc.typ, tc.in, got, err, tc.want)
		}
	}
	if _, err := mssqlParam("varbinary", json.RawMessage(`"SENTINEL!"`)); err == nil || !strings.Contains(err.Error(), "must be base64") || strings.Contains(err.Error(), "SENTINEL") {
		t.Errorf("%v", err)
	}
}

func TestSQLServerSQL(t *testing.T) {
	id := newMSSQLColumn("int", 10, 0, "")
	name := newMSSQLColumn("varchar", 0, 0, "Latin1_General_CI_AS")
	price := newMSSQLColumn("DECIMAL", 30, 2, "")
	abc := []string{"id", "name", "price"}
	cols := []mssqlColumn{id, name, price}
	const source = "(CAST(@p1 AS int), @p2, CAST(@p3 AS decimal(30, 2)))"
	for _, tc := range []struct {
		name string
		ins  insert
		cols []mssqlColumn
		n    int
		want string
	}{
		{"error", insert{table: "dbo.t", columns: abc, onConflict: conflictError}, cols, 2,
			"INSERT INTO [dbo].[t] ([id], [name], [price]) VALUES " + source + ", (CAST(@p4 AS int), @p5, CAST(@p6 AS decimal(30, 2)))"},
		{"unknown types", insert{table: "t", columns: abc, onConflict: conflictError}, make([]mssqlColumn, 3), 1,
			"INSERT INTO [t] ([id], [name], [price]) VALUES (@p1, @p2, @p3)"},
		{"update", insert{table: "t", columns: abc, onConflict: conflictUpdate, keys: []string{"id", "name"}}, cols, 1,
			"MERGE INTO [t] WITH (HOLDLOCK) AS t USING (SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY [id], [name] COLLATE Latin1_General_CI_AS ORDER BY [runnel-row] DESC) AS [runnel-nth] " +
				"FROM (VALUES (0, CAST(@p1 AS int), @p2, CAST(@p3 AS decimal(30, 2)))) AS v ([runnel-row], [id], [name], [price])) AS r WHERE [runnel-nth] = 1) AS s " +
				"ON t.[id] = s.[id] AND t.[name] = s.[name] WHEN MATCHED THEN UPDATE SET t.[price] = s.[price] " +
				"WHEN NOT MATCHED THEN INSERT ([id], [name], [price]) VALUES (s.[id], s.[name], s.[price]);"},
		{"ignore", insert{table: "t", columns: []string{"id"}, onConflict: conflictIgnore, keys: []string{"id"}}, cols[:1], 2,
			"MERGE INTO [t] WITH (HOLDLOCK) AS t USING (SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY [id] ORDER BY [runnel-row] ASC) AS [runnel-nth] " +
				"FROM (VALUES (0, CAST(@p1 AS int)), (1, CAST(@p2 AS int))) AS v ([runnel-row], [id])) AS r WHERE [runnel-nth] = 1) AS s " +
				"ON t.[id] = s.[id] WHEN NOT MATCHED THEN INSERT ([id]) VALUES (s.[id]);"},
	} {
		if got := tc.ins.sqlserverSQL(tc.cols, tc.n); got != tc.want {
			t.Errorf("%s\n%s\nwant\n%s", tc.name, got, tc.want)
		}
	}
	only := insert{table: "t", columns: []string{"id"}, onConflict: conflictUpdate, keys: []string{"id"}}
	if got := only.sqlserverSQL(cols[:1], 1); strings.Contains(got, "WHEN MATCHED") {
		t.Errorf("update, only keys: %s", got)
	}
	bad := insert{table: "t", columns: []string{"id"}, onConflict: conflictUpdate, keys: []string{"id"}}
	if got := bad.sqlserverSQL([]mssqlColumn{{collation: "x; DROP"}}, 1); strings.Contains(got, "DROP") {
		t.Errorf("a collation's name was not checked: %s", got)
	}
	if got := brackets("a]b.c"); got != "[a]]b].[c]" {
		t.Errorf("got %s", got)
	}
	for columns, want := range map[int]int{1: 1000, 2: 1000, 3: 699, 100: 20, 2098: 1, 3000: 1} {
		ins := insert{columns: make([]string, columns)}
		if got := ins.sqlserverRows(); got != want {
			t.Errorf("%d columns: %d rows, want %d", columns, got, want)
		}
	}
}

func TestSQLServerKeyValues(t *testing.T) {
	ins := &insert{columns: []string{"a", "id"}, keys: []string{"id"}, onConflict: conflictUpdate}
	rows := []row{{1, raws("null", "1")}, {2, raws("1", "null")}}
	if err := ins.checkKeyValues(rows[:1]); err != nil {
		t.Error(err)
	}
	if err := ins.checkKeyValues(rows); err == nil || !strings.Contains(err.Error(), "line 2: the key column id is null") {
		t.Error(err)
	}
}

func TestSQLServerErrorHidesValues(t *testing.T) {
	const masked = "a message of the database's own code"
	for _, tc := range []struct {
		number int32
		msg    string
		params []json.RawMessage
		want   string
	}{
		{245, "Conversion failed when converting the nvarchar value 'SENTINEL' to data type int.", nil, "Conversion failed when converting the nvarchar value '…' to data type int."},
		{245, "Conversion failed when converting the nvarchar value 'a' SENTINEL' to data type int.", nil, "value '…' to data type int."},
		{248, "The conversion of the nvarchar value '4242424242' overflowed an int column. Use a larger integer column.", nil, "The conversion of the nvarchar value '…' overflowed an int column. …"},
		{2627, "Violation of PRIMARY KEY constraint 'PK_t'. Cannot insert duplicate key in object 'dbo.t'. The duplicate key value is (SENTINEL, 5).", nil, "Violation of PRIMARY KEY constraint '…'. …"},
		{2601, "Cannot insert duplicate key row in object 'dbo.t' with unique index 'ix'. The duplicate key value is (O'SENTINEL).", nil, "Cannot insert duplicate key row in object '…' …"},
		{2628, "String or binary data would be truncated in table 'd.dbo.t', column 's'. Truncated value: 'SENT'.", nil, "String or binary data would be truncated in table '…'. (column s)"},
		{2628, "String or binary data would be truncated in table 'd.dbo.t', column 'x'. Truncated value: 'column 's''.", nil, "truncated in table '…'."},
		{515, "Cannot insert the value NULL into column 's', table 'd.dbo.t'; column does not allow nulls. INSERT fails.", nil, "Cannot insert the value NULL into column '…'; column does not allow nulls. INSERT fails. (column s)"},
		{208, "Invalid object name 'none'.", nil, "Invalid object name '…'."},
		{8115, "Arithmetic overflow error converting expression to data type int.", nil, "Arithmetic overflow error converting expression to data type int."},
		{1, "Something about SENTINEL and 4242 here", raws(`"SENTINEL"`), "Something about … and … here"},
		{1, "The value is (SENTINEL) and SENTINEL", nil, "The value is (…)"},
		{50000, "SENTINEL", nil, masked},
		{51234, "SENTINEL", nil, masked},
	} {
		err := plainError(fmt.Errorf("x: %w", mssql.Error{Number: tc.number, Message: tc.msg}), tc.params, "s")
		got := err.Error()
		if !strings.HasPrefix(got, fmt.Sprintf("database error %d: ", tc.number)) || !strings.Contains(got, tc.want) || strings.Contains(got, "SENT") || strings.Contains(got, "4242") {
			t.Errorf("%s\n%s\nwant\n%s", tc.msg, got, tc.want)
		}
	}
	// The first of several is the cause.
	all := []mssql.Error{{Number: 50001, Message: "SENTINEL"}, {Number: 3609, Message: "The transaction ended in the trigger."}}
	last := all[1]
	last.All = all
	if got := plainError(last, nil).Error(); !strings.HasPrefix(got, "database error 50001: "+masked) {
		t.Error(got)
	}
}
