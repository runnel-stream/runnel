package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/crypto/ssh"
)

// hostKeyAlgorithms are the host keys taken, the one asked for first in
// front. Certificates are not supported, nor is anything signed with SHA-1.
var hostKeyAlgorithms = []string{ssh.KeyAlgoED25519, ssh.KeyAlgoECDSA256, ssh.KeyAlgoECDSA384, ssh.KeyAlgoECDSA521,
	ssh.KeyAlgoRSASHA256, ssh.KeyAlgoRSASHA512}

// pin is a host key the user gave.
type pin struct {
	hosts   []string // known_hosts patterns; nil: whatever the host's name
	key     ssh.PublicKey
	revoked bool
}

// parsePins reads lines of known_hosts and lines that are a public key.
// Certificate authorities are left out: host certificates are not supported.
func parsePins(text string) ([]pin, error) {
	var pins []pin
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		if strings.HasPrefix(line, "SHA256:") {
			return nil, fmt.Errorf("line %d is a fingerprint: give the key itself, as ssh-keyscan prints it", i+1)
		}
		if f := strings.Fields(line); len(f) > 1 {
			if b, err := base64.StdEncoding.DecodeString(f[1]); err == nil {
				if key, err := ssh.ParsePublicKey(b); err == nil && key.Type() == f[0] {
					pins = append(pins, pin{key: key})
					continue
				}
			}
		}
		marker, hosts, key, _, _, err := ssh.ParseKnownHosts([]byte(line))
		if err != nil {
			return nil, fmt.Errorf("line %d is neither a line of known_hosts (HOST ssh-ed25519 AAAA...) nor a public key (ssh-ed25519 AAAA...)", i+1)
		}
		if marker == "cert-authority" {
			continue
		}
		pins = append(pins, pin{hosts: hosts, key: key, revoked: marker == "revoked"})
	}
	return pins, nil
}

// isFor reports whether p is for the server at host and port.
func (p pin) isFor(host string, port int) bool {
	if p.hosts == nil {
		return true
	}
	name := strings.ToLower(host)
	if port != defaultPort {
		name = "[" + name + "]:" + strconv.Itoa(port)
	}
	found := false
	for _, h := range p.hosts {
		h, not := strings.CutPrefix(h, "!")
		if !hostMatches(strings.ToLower(h), h, name) {
			continue
		}
		if not {
			return false
		}
		found = true
	}
	return found
}

// hostMatches matches name with one pattern of known_hosts: its hash
// (|1|salt|HMAC-SHA1, of which raw keeps the case), or a name with * and ?.
func hostMatches(pattern, raw, name string) bool {
	if rest, ok := strings.CutPrefix(raw, "|1|"); ok {
		salt, sum, _ := strings.Cut(rest, "|")
		key, err1 := base64.StdEncoding.DecodeString(salt)
		want, err2 := base64.StdEncoding.DecodeString(sum)
		if err1 != nil || err2 != nil {
			return false
		}
		mac := hmac.New(sha1.New, key)
		mac.Write([]byte(name))
		return hmac.Equal(mac.Sum(nil), want)
	}
	// Brackets stand for themselves here, and * for any characters.
	ok, err := path.Match(strings.NewReplacer("[", `\[`, "]", `\]`).Replace(pattern), name)
	return err == nil && ok
}

// hostKeys checks the key of the server at host and port.
type hostKeys struct {
	host     string
	port     int
	pins     []pin
	insecure bool
	pinTo    string // where the user can put the server's key
	log      func(format string, args ...any)

	refused error // the reason the server's key was refused
}

// algorithms asks for a pinned kind of key first: a server has several and
// shows one. The others follow, so that a server without the pinned kind
// still shows a key that the message can name.
func (h *hostKeys) algorithms() []string {
	pinned := func(algo string) bool {
		if strings.HasPrefix(algo, "rsa-") {
			algo = ssh.KeyAlgoRSA
		}
		return slices.ContainsFunc(h.pins, func(p pin) bool {
			return !p.revoked && p.key.Type() == algo && p.isFor(h.host, h.port)
		})
	}
	var first, rest []string
	for _, a := range hostKeyAlgorithms {
		if pinned(a) {
			first = append(first, a)
		} else {
			rest = append(rest, a)
		}
	}
	return append(first, rest...)
}

// check is the connection's ssh.HostKeyCallback. It is called before any
// login is tried.
func (h *hostKeys) check(_ string, _ net.Addr, key ssh.PublicKey) error {
	at := net.JoinHostPort(h.host, strconv.Itoa(h.port))
	shown := fmt.Sprintf("%s key with the fingerprint %s", key.Type(), ssh.FingerprintSHA256(key))
	if h.insecure {
		h.log("WARNING: insecureIgnoreHostKey is set: the server at %s is not checked (it showed an %s). "+
			"Anyone in the network path can read and change the files and capture the password", at, shown)
		return nil
	}
	h.refused = h.verify(key, at, shown)
	return h.refused
}

func (h *hostKeys) verify(key ssh.PublicKey, at, shown string) error {
	pinned, elsewhere, matches := false, false, false
	for _, p := range h.pins {
		same := bytes.Equal(p.key.Marshal(), key.Marshal())
		switch mine := p.isFor(h.host, h.port); {
		case p.revoked:
			if same && mine {
				return fmt.Errorf("the server at %s showed an %s, which is marked @revoked: no login was tried", at, shown)
			}
		case mine:
			pinned = true
			matches = matches || same
		case same:
			elsewhere = true
		}
	}
	if matches {
		return nil
	}
	kind := "rsa"
	switch t := key.Type(); {
	case t == ssh.KeyAlgoED25519:
		kind = "ed25519"
	case strings.HasPrefix(t, "ecdsa-"):
		kind = "ecdsa"
	}
	scan := "ssh-keyscan -t " + kind
	if h.port != defaultPort {
		scan += " -p " + strconv.Itoa(h.port)
	}
	why := "no host key is given for it"
	switch {
	case elsewhere:
		why = "that key is given, but for another host name or port"
	case pinned:
		why = "that is not the key given for it: the server has a new key, or another machine answers in its place"
	}
	return errors.New("the server at " + at + " showed an " + shown + ", and " + why + ". No login was tried. " +
		"Check the fingerprint with whoever runs the server; if it is right, put the line that `" + scan + " " + h.host +
		"` prints into " + h.pinTo)
}
