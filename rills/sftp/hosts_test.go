package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"maps"
	"strconv"
	"strings"
	"testing"
)

const anyWarning = "WARNING: the key hosts of the credential box has *: whoever edits the Pipeline can have its login sent to any server"

func testKey(t *testing.T) string {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	return opensshKey(t, priv, "")
}

// refused checks that the rill failed before it connected to s.
func refused(t *testing.T, s *server, files map[string]string, cfg string, want ...string) {
	t.Helper()
	code, out, log := exec(t, rawCreds(t, files), cfg, "")
	wantFail(t, code, out, log, want...)
	if n := s.dials.Load(); n != 0 {
		t.Errorf("%d connections, want none", n)
	}
}

func TestHostsRequired(t *testing.T) {
	s := newServer(t, serverOpts{})
	for has, files := range map[string]map[string]string{
		"a password":                   {"password": password},
		"a private key":                {"privateKey": testKey(t)},
		"a password and a private key": {"password": password, "privateKey": testKey(t)},
	} {
		refused(t, s, files, `{`+s.conn()+listAll+`}`,
			"the credential box has "+has+" and no key hosts, so nothing was sent: add the key hosts to it with the servers the login is for, such as sftp.example.com:22, or * for any server")
	}
}

func TestHosts(t *testing.T) {
	const malformed = "credential file box/hosts is not a list of host or host:port, with commas or line ends between them"
	s := newServer(t, serverOpts{})
	port := strconv.Itoa(s.port)
	for hosts, want := range map[string]string{ // "": accepted
		"127.0.0.1":                          "",
		"127.0.0.1:" + port + "\n":           "",
		"a.example:22, 127.0.0.1:" + port:    "",
		"a.example\r\n\r\n127.0.0.1\r\n":     "",
		"::ffff:127.0.0.1":                   "",
		"*":                                  "",
		"a.example, *":                       "",
		"a.example":                          "config: the server 127.0.0.1:" + port + " is not one of those the credential box is for (its key hosts): no connection was made",
		"127.0.0.1:22":                       "is not one of those",
		"127.0.0.10":                         "is not one of those",
		"":                                   "credential file box/hosts is empty",
		" ,\n":                               "credential file box/hosts is empty",
		"127.0.0.1 sentinel.example":         malformed,
		"127.0.0.1, sftp://sentinel.example": malformed,
		"127.0.0.1, sentinel.example:0":      malformed,
		"127.0.0.1, sentinel.example:70000":  malformed,
		"127.0.0.1, sentinel.example:":       malformed,
		"127.0.0.1, *.sentinel.example":      malformed,
		"*, sentinel.example:ssh":            malformed,
		"127.0.0.1, partner@sentinel.example:" + port: malformed,
	} {
		t.Run(hosts, func(t *testing.T) {
			before := s.dials.Load()
			code, out, log := exec(t, rawCreds(t, map[string]string{"password": password, "hosts": hosts, "knownHosts": s.hostLine()}), `{`+s.conn()+listAll+`}`, "")
			n := s.dials.Load() - before
			if want == "" {
				if code != 0 || n != 1 {
					t.Errorf("exit %d, %d connections: %s", code, n, log)
				}
			} else {
				wantFail(t, code, out, log, want)
				if n != 0 {
					t.Errorf("%d connections, want none", n)
				}
			}
			warnings := 0
			if want == "" && strings.Contains(hosts, "*") {
				warnings = 1
			}
			if got := strings.Count(log, anyWarning); got != warnings {
				t.Errorf("%d warnings of *, want %d: %s", got, warnings, log)
			}
			if strings.Contains(log, "sentinel") {
				t.Errorf("the log holds the list: %s", log)
			}
		})
	}
}

// The port compared is the one dialled, and names are compared as DNS does.
func TestHostsCompare(t *testing.T) {
	for _, c := range []struct {
		host  string
		port  int
		hosts string
		ok    bool
	}{
		{"sftp.example.com", 0, "sftp.example.com:22", true},
		{"sftp.example.com", 0, "sftp.example.com", true},
		{"sftp.example.com", 0, "sftp.example.com:2222", false},
		{"sftp.example.com", 2222, "sftp.example.com:22", false},
		{"sftp.example.com", 2222, "sftp.example.com:2222", true},
		{"SFTP.example.com", 0, "sftp.EXAMPLE.com:22", true},
		{"sftp.example.com.", 0, "sftp.example.com", true},
		{"sftp.example.com.evil.example", 0, "sftp.example.com", false},
		{"sftp.example.com:22", 0, "sftp.example.com:22", false},
		{"::1", 0, "[0:0::1]:22", true},
		{"::1", 0, "::1", true},
		{"::1", 2222, "[::1]:22", false},
	} {
		cfg := config{Mode: modeList, Path: ".", Host: c.host, Port: c.port, User: "u", Credential: "box"}
		must(t, cfg.check())
		if _, err := cfg.checkHosts(c.hosts); (err == nil) != c.ok {
			t.Errorf("%s port %d with %q: %v, want accepted %v", c.host, c.port, c.hosts, err, c.ok)
		}
	}
}

// Whoever edits the config cannot replace, add to or turn off the operator's
// knownHosts.
func TestKnownHostsBeatsConfig(t *testing.T) {
	s := newServer(t, serverOpts{})
	at := "[127.0.0.1]:" + strconv.Itoa(s.port) + " "
	other := pub(newKey(t))
	for name, knownHosts := range map[string]string{
		"right key":    at + s.hostLine(),
		"another key":  at + other,
		"another host": "a.example " + other,
		"empty":        "",
	} {
		for field, value := range map[string]string{"hostKey": quote(t, s.hostLine()), "insecureIgnoreHostKey": "true"} {
			for login, secret := range map[string]string{"password": password, "privateKey": testKey(t)} {
				t.Run(name+" "+field+" "+login, func(t *testing.T) {
					refused(t, s, map[string]string{login: secret, "hosts": "127.0.0.1", "knownHosts": knownHosts, "allowInsecureHostKey": "true"},
						`{`+s.conn()+`"`+field+`":`+value+`,`+listAll+`}`,
						"config: "+field+" is set, and the credential box has the key knownHosts, which alone says what the server's key is, so nothing was sent: leave "+field+" out")
				})
			}
		}
	}
	// What a form may write says nothing.
	code, _, log := exec(t, creds(t, map[string]string{"password": password, "knownHosts": at + s.hostLine()}),
		`{`+s.conn()+`"hostKey":"","insecureIgnoreHostKey":false,`+listAll+`}`, "")
	if code != 0 {
		t.Errorf("exit %d: %s", code, log)
	}
}

// With a password a config that names the server's key, or turns the check
// off, needs the credential's yes.
func TestConfigDecidesHostKeyNeedsBothYeses(t *testing.T) {
	const insecure = `"insecureIgnoreHostKey":true,`
	base := map[string]string{"password": password, "hosts": "127.0.0.1"}
	with := func(allow string) map[string]string {
		files := maps.Clone(base)
		files["allowInsecureHostKey"] = allow
		return files
	}
	for name, files := range map[string]map[string]string{
		"no key": base, "yes": with("yes"), "false": with("false"), "empty": with(""), "True": with("True"),
		"with a private key": {"password": password, "privateKey": testKey(t), "hosts": "127.0.0.1"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, serverOpts{})
			const rest = ", and the credential box does not allow that, so nothing was sent: put the server's key into the credential's key knownHosts, " +
				"or, if it is meant, give the credential the key allowInsecureHostKey with the text true"
			refused(t, s, files, `{`+s.conn()+insecure+listAll+`}`,
				"config: insecureIgnoreHostKey sends the password to whatever machine answers"+rest)
			for _, key := range []string{s.hostLine(), pub(newKey(t))} {
				refused(t, s, files, `{`+s.conn()+`"hostKey":`+quote(t, key)+`,`+listAll+`}`,
					"config: hostKey sends the password to a server whose key the Pipeline names"+rest)
			}
		})
	}
	// Without the config's yes the key is checked as ever.
	for name, files := range map[string]map[string]string{"neither": base, "only the credential": with("true")} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, serverOpts{})
			code, out, log := exec(t, rawCreds(t, files), `{`+s.conn()+listAll+`}`, "")
			wantFail(t, code, out, log, "no host key is given for it", "No login was tried")
			if n := s.logins.Load(); n != 0 {
				t.Errorf("%d logins", n)
			}
		})
	}
	t.Run("both", func(t *testing.T) {
		s := newServer(t, serverOpts{})
		code, _, log := exec(t, rawCreds(t, with(" true\n")), `{`+s.conn()+insecure+listAll+`}`, "")
		if code != 0 {
			t.Errorf("exit %d", code)
		}
		wantLog(t, log, "WARNING: insecureIgnoreHostKey is set")
	})
	t.Run("both, hostKey", func(t *testing.T) {
		s := newServer(t, serverOpts{})
		dir := rawCreds(t, with(" true\n"))
		if code, _, log := exec(t, dir, `{`+s.conn()+`"hostKey":`+quote(t, s.hostLine())+`,`+listAll+`}`, ""); code != 0 {
			t.Errorf("exit %d: %s", code, log)
		}
		before := s.logins.Load()
		code, out, log := exec(t, dir, `{`+s.conn()+`"hostKey":"`+pub(newKey(t))+`",`+listAll+`}`, "")
		wantFail(t, code, out, log, "not the key given for it", "No login was tried")
		if n := s.logins.Load(); n != before {
			t.Error("a login was tried with the wrong host key")
		}
	})
}

// A private key's login gives a server nothing it could use elsewhere, so the
// config alone decides about the host key.
func TestConfigDecidesWithPrivateKeyOnly(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	key := opensshKey(t, priv, "")
	signer, err := parseKey(key, "")
	must(t, err)
	s := newServer(t, serverOpts{userKey: signer.PublicKey(), noPassword: true})
	code, _, log := exec(t, creds(t, map[string]string{"privateKey": key}), `{`+s.conn()+`"insecureIgnoreHostKey":true,`+listAll+`}`, "")
	if code != 0 {
		t.Errorf("exit %d", code)
	}
	wantLog(t, log, "WARNING: insecureIgnoreHostKey is set")
	dir := creds(t, map[string]string{"privateKey": key})
	if code, _, log := exec(t, dir, `{`+s.conn()+`"hostKey":`+quote(t, s.hostLine())+`,`+listAll+`}`, ""); code != 0 {
		t.Errorf("hostKey: exit %d: %s", code, log)
	}
	code, out, log := exec(t, dir, `{`+s.conn()+`"hostKey":"`+pub(newKey(t))+`",`+listAll+`}`, "")
	wantFail(t, code, out, log, "not the key given for it", "into the config's hostKey")
}
