package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

const listAll = `"mode":"list","path":"."`

func TestConfigErrors(t *testing.T) {
	const conn = `"host":"h","user":"u","credential":"box",`
	for cfg, want := range map[string]string{
		`{}`:                         "mode is required",
		`{"mode":"copy","path":"x"}`: `mode "copy"`,
		`{"mode":"list","path":"x"}`: "host is required",
		`{"mode":"list","path":"x","host":"h h"}`:                                                                "not a host name",
		`{"mode":"list","path":"x","host":"h"}`:                                                                  "user is required",
		`{"mode":"list","path":"x","host":"h","user":"u"}`:                                                       "credential is required",
		`{"mode":"list","path":"x","host":"h","user":"u","credential":"../x"}`:                                   "not a credential name",
		`{` + conn + `"mode":"list","path":"x","password":"p"}`:                                                  "unknown field",
		`{` + conn + `"mode":"list","path":"x","port":70000}`:                                                    "port is 70000",
		`{` + conn + `"mode":"list","path":"x","connectTimeoutMs":-1}`:                                           "connectTimeoutMs",
		`{` + conn + `"mode":"list"}`:                                                                            "path is required",
		`{` + conn + `"mode":"list","path":"a/../b"}`:                                                            ".. segment",
		`{` + conn + `"mode":"list","path":"a\u0000b"}`:                                                          "NUL",
		`{` + conn + `"mode":"list","path":"x","glob":"["}`:                                                      "glob",
		`{` + conn + `"mode":"list","path":"x","glob":"a/*"}`:                                                    "not its path",
		`{` + conn + `"mode":"list","path":"x","createDirs":true}`:                                               "createDirs is not for mode list",
		`{` + conn + `"mode":"read","path":"x"}`:                                                                 "path is not for mode read",
		`{` + conn + `"mode":"read","paths":[]}`:                                                                 "paths is empty",
		`{` + conn + `"mode":"read","paths":["a",""]}`:                                                           "paths[1] is empty",
		`{` + conn + `"mode":"read","paths":["../a"]}`:                                                           "paths[0] has a ..",
		`{` + conn + `"mode":"read","afterRead":"burn"}`:                                                         `afterRead "burn"`,
		`{` + conn + `"mode":"read","afterRead":"move"}`:                                                         "moveTo is required",
		`{` + conn + `"mode":"read","afterRead":"delete","createDirs":true}`:                                     "createDirs in mode read is for",
		`{` + conn + `"mode":"read","afterRead":"delete","moveTo":"x"}`:                                          "moveTo is for",
		`{` + conn + `"mode":"read","afterRead":"move","moveTo":"../x"}`:                                         "moveTo has a ..",
		`{` + conn + `"mode":"write","path":"out/"}`:                                                             "names a directory",
		`{` + conn + `"mode":"write","path":"."}`:                                                                "names a directory",
		`{` + conn + `"mode":"write","path":"x","fileMode":"9"}`:                                                 "fileMode",
		`{` + conn + `"mode":"write","path":"x","recursive":true}`:                                               "recursive is not for mode write",
		`{` + conn + `"mode":"list","path":"x","hostKey":"SHA256:abc"}`:                                          "is a fingerprint",
		`{` + conn + `"mode":"list","path":"x","hostKey":"what is this"}`:                                        "hostKey: line 1",
		`{` + conn + `"mode":"list","path":"x","insecureIgnoreHostKey":true,"hostKey":"` + pub(newKey(t)) + `"}`: "leave one of them out",
	} {
		code, out, log := exec(t, creds(t, map[string]string{"password": password}), cfg, "")
		if code != 1 || !strings.Contains(log, want) {
			t.Errorf("%s: exit %d %q: %s, want %q", cfg, code, out, log, want)
		}
	}
}

func pub(s ssh.Signer) string {
	return strings.TrimSpace(string(ssh.MarshalAuthorizedKey(s.PublicKey())))
}

func TestCredentialErrors(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	locked := opensshKey(t, priv, passphrase)
	for name, c := range map[string]struct {
		files map[string]string
		want  string
	}{
		"none":             {nil, "neither the key password nor privateKey"},
		"empty":            {map[string]string{"password": "\n"}, "box/password is empty"},
		"two lines":        {map[string]string{"password": password + "\nx"}, "more than one line"},
		"no key":           {map[string]string{"privateKey": password}, "is not a private key"},
		"no passphrase":    {map[string]string{"privateKey": locked}, "add its passphrase"},
		"wrong passphrase": {map[string]string{"privateKey": locked, "passphrase": "pa55phrase"}, "does not open"},
		"known hosts":      {map[string]string{"password": password, "knownHosts": "x"}, "box/knownHosts: line 1"},
	} {
		code, out, log := exec(t, creds(t, c.files), `{"host":"127.0.0.1","user":"u","credential":"box",`+listAll+`}`, "")
		wantFail(t, code, out, log, c.want)
		for _, l := range strings.Split(locked, "\n") {
			if l != "" && !strings.HasPrefix(l, "-") && strings.Contains(log, l) {
				t.Errorf("%s: the log holds a line of the key: %s", name, log)
			}
		}
	}
}

func TestLogin(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	edSigner, err := ssh.NewSignerFromKey(priv)
	must(t, err)
	rsaPriv, rsaSigner := rsaKey(t)
	for name, c := range map[string]struct {
		server serverOpts
		files  map[string]string
		logins int32 // -1: any
	}{
		"password":       {serverOpts{}, map[string]string{"password": password + "\n"}, 1},
		"as a question":  {serverOpts{keyboard: true}, map[string]string{"password": password}, 1},
		"key":            {serverOpts{userKey: edSigner.PublicKey(), noPassword: true}, map[string]string{"privateKey": opensshKey(t, priv, "")}, -1},
		"locked key":     {serverOpts{userKey: edSigner.PublicKey(), noPassword: true}, map[string]string{"privateKey": opensshKey(t, priv, passphrase), "passphrase": passphrase + "\n"}, -1},
		"rsa key":        {serverOpts{userKey: rsaSigner.PublicKey(), noPassword: true}, map[string]string{"privateKey": opensshKey(t, rsaPriv, "")}, -1},
		"needless words": {serverOpts{userKey: edSigner.PublicKey()}, map[string]string{"privateKey": opensshKey(t, priv, ""), "passphrase": passphrase, "password": "wrong"}, -1},
		"then password":  {serverOpts{userKey: rsaSigner.PublicKey()}, map[string]string{"privateKey": opensshKey(t, priv, ""), "password": password}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, c.server)
			s.put(t, "a", "1")
			code, out, log := exec(t, s.creds(t, c.files), `{`+s.conn()+listAll+`}`, "")
			if code != 0 || !strings.Contains(out, `"path":"a"`) {
				t.Errorf("exit %d %q: %s", code, out, log)
			}
			if n := s.logins.Load(); c.logins >= 0 && n != c.logins {
				t.Errorf("%d logins tried, want %d", n, c.logins)
			}
		})
	}
}

func TestLoginRefused(t *testing.T) {
	s := newServer(t, serverOpts{})
	code, out, log := exec(t, s.creds(t, map[string]string{"password": "s3cr3t-wrong"}), `{`+s.conn()+listAll+`}`, "")
	wantFail(t, code, out, log, "logging in to 127.0.0.1:", "as partner", "unable to authenticate")

	// Only a password is answered.
	if _, err := (secrets{password: password}).ask()("", "", []string{"Code: ", "Password: "}, []bool{false, false}); err == nil {
		t.Error("answered two questions")
	}
	if _, err := (secrets{password: password}).ask()("", "", []string{"Name: "}, []bool{true}); err == nil {
		t.Error("gave the password to a question that shows the answer")
	}
}

func TestHostKey(t *testing.T) {
	other := pub(newKey(t))
	s := newServer(t, serverOpts{})
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(s.port))
	at := knownhosts.Normalize(addr)
	mine := s.hostLine()
	print := ssh.FingerprintSHA256(s.host.PublicKey())
	pinIt := []string{"No login was tried", "ssh-ed25519 key with the fingerprint " + print,
		"`ssh-keyscan -t ed25519 -p " + strconv.Itoa(s.port) + " 127.0.0.1`"}

	for name, c := range map[string]struct {
		hostKey, knownHosts string
		want                []string // nil: accepted
	}{
		"key":                 {hostKey: mine},
		"key and comment":     {hostKey: "# from the partner\r\n" + mine + " root@box\r\n"},
		"second line":         {hostKey: other + "\n" + mine},
		"known_hosts line":    {hostKey: at + " " + mine},
		"hashed":              {knownHosts: knownhosts.HashHostname(at) + " " + mine + "\n"},
		"wildcard":            {knownHosts: "[127.*]:" + strconv.Itoa(s.port) + " " + mine},
		"credential":          {knownHosts: at + " " + mine},
		"credential's second": {knownHosts: at + " " + other + "\n" + at + " " + mine},
		"missing":             {want: append(pinIt, "no host key is given")},
		"mismatch":            {hostKey: other, want: append(pinIt, "not the key given for it")},
		"credential's":        {knownHosts: at + " " + other, want: append(pinIt, "not the key given for it")},
		"another host":        {hostKey: "example.com " + mine, want: append(pinIt, "for another host name or port")},
		"another port":        {hostKey: "127.0.0.1 " + mine, want: append(pinIt, "for another host name or port")},
		"excluded":            {knownHosts: "!" + at + ",[*]:* " + mine, want: append(pinIt, "for another host name or port")},
		"revoked":             {knownHosts: mine + "\n@revoked " + at + " " + mine, want: []string{"@revoked", print}},
		"authority is none":   {knownHosts: "@cert-authority " + at + " " + mine, want: append(pinIt, "no host key is given")},
	} {
		t.Run(name, func(t *testing.T) {
			before := s.logins.Load()
			files := map[string]string{"password": password}
			if c.knownHosts != "" {
				files["knownHosts"] = c.knownHosts
			}
			if c.hostKey != "" {
				files["allowInsecureHostKey"] = "true"
			}
			cfg := `{` + s.conn() + `"hostKey":` + quote(t, c.hostKey) + `,` + listAll + `}`
			code, out, log := exec(t, creds(t, files), cfg, "")
			if c.want == nil {
				if code != 0 {
					t.Errorf("exit %d: %s", code, log)
				}
				return
			}
			wantFail(t, code, out, log, c.want...)
			if strings.Contains(log, "put the line") {
				place := "into the key knownHosts of the credential box"
				if c.hostKey != "" {
					place = "into the config's hostKey"
				}
				wantLog(t, log, place)
			}
			if n := s.logins.Load(); n != before {
				t.Error("a login was tried")
			}
		})
	}
}

func quote(t testing.TB, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	must(t, err)
	return string(b)
}

// A server has several keys and shows one: the pinned kind is asked for.
func TestHostKeyKinds(t *testing.T) {
	_, rsaHost := rsaKey(t)
	keys := []ssh.Signer{newKey(t), ecdsaSigner(t), rsaHost}
	s := newServer(t, serverOpts{hostKeys: keys})
	for _, k := range keys {
		code, out, log := exec(t, s.creds(t, map[string]string{"password": password, "knownHosts": pub(k)}), `{`+s.conn()+listAll+`}`, "")
		if code != 0 {
			t.Errorf("%s: exit %d %q: %s", k.PublicKey().Type(), code, out, log)
		}
	}
	// Without the pinned kind the message still names the key there is.
	s = newServer(t, serverOpts{hostKeys: keys[2:]})
	code, out, log := exec(t, s.creds(t, map[string]string{"password": password, "knownHosts": pub(keys[0])}), `{`+s.conn()+listAll+`}`, "")
	wantFail(t, code, out, log, ssh.FingerprintSHA256(rsaHost.PublicKey()), "ssh-keyscan -t rsa")
}

func TestInsecureIgnoreHostKey(t *testing.T) {
	s := newServer(t, serverOpts{})
	s.put(t, "a", "1")
	dir := creds(t, map[string]string{"password": password, "allowInsecureHostKey": "true\n"})
	code, out, log := exec(t, dir, `{`+s.conn()+`"insecureIgnoreHostKey":true,`+listAll+`}`, "")
	if code != 0 || !strings.Contains(out, `"a"`) {
		t.Errorf("exit %d %q", code, out)
	}
	wantLog(t, log, "WARNING", "capture the password", ssh.FingerprintSHA256(s.host.PublicKey()))
}

func TestNoLegacyKeyExchange(t *testing.T) {
	s := newServer(t, serverOpts{kex: []string{ssh.InsecureKeyExchangeDH14SHA1}})
	code, out, log := exec(t, s.withPassword(t), `{`+s.conn()+listAll+`}`, "")
	wantFail(t, code, out, log, "no common algorithm")
}

func TestConnectTimeout(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0") // accepts and says nothing
	must(t, err)
	defer l.Close()
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	code, out, log := exec(t, creds(t, map[string]string{"password": password}), `{"host":"127.0.0.1","port":`+port+`,"user":"u","credential":"box","connectTimeoutMs":100,`+listAll+`}`, "")
	wantFail(t, code, out, log, "more than 100ms (connectTimeoutMs)")
}

// A server that goes silent must not hold the node forever.
func TestSilentServer(t *testing.T) {
	s := newServer(t, serverOpts{})
	o := testOptions(t, s.withPassword(t), `{`+s.conn()+`"mode":"read"}`)
	o.keepAlive, o.keepAliveTimeout = 20*time.Millisecond, 100*time.Millisecond
	r := start(t, o)
	eventually(t, "login", func() bool { return s.logins.Load() == 1 })
	time.Sleep(150 * time.Millisecond)
	select {
	case <-r.code:
		t.Fatalf("a server that answers was given up: %s", r.log.String())
	default:
	}
	s.frozen.Store(true)
	if code := r.wait(t); code != 1 {
		t.Errorf("exit %d", code)
	}
	wantLog(t, r.log.String(), "connection to the server was lost")
}

func TestScrubber(t *testing.T) {
	s := &scrubber{}
	s.add(password)
	s.add(passphrase)
	for _, v := range []string{password, passphrase, strconv.Quote(password), quote(t, passphrase)} {
		if got := s.scrub("x " + v + " y"); strings.Contains(got, "s3cr3t") || strings.Contains(got, "pa55") {
			t.Errorf("%q", got)
		}
	}
}

// A server may put what it was sent into its answer: a path named like the
// password shows it, and a line of the private key too.
func TestSecretsInErrorsAreScrubbed(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	key := opensshKey(t, priv, passphrase)
	signer, err := ssh.NewSignerFromKey(priv)
	must(t, err)
	s := newServer(t, serverOpts{userKey: signer.PublicKey()})
	dir := s.creds(t, map[string]string{"privateKey": key, "passphrase": passphrase, "password": password})
	line := strings.Split(key, "\n")[1]
	for _, secret := range []string{password, passphrase, line} {
		code, out, log := exec(t, dir, `{`+s.conn()+`"mode":"read","paths":[`+quote(t, secret)+`]}`, "")
		wantFail(t, code, out, log, "***", "no such file")
		if strings.Contains(log, line) {
			t.Errorf("a line of the key: %s", log)
		}
	}
}
