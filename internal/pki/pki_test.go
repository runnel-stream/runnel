package pki

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"runnel.stream/runnel/internal/names"
)

const (
	caValidity   = 8760 * time.Hour
	leafValidity = 720 * time.Hour
	propagation  = time.Hour
)

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// clock is a fake clock that only moves when the test moves it.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

// options returns Options with the defaults spelled out, the test's clock
// and a deterministic random source.
func options(c *clock) Options {
	return Options{
		CAValidity:   caValidity,
		LeafValidity: leafValidity,
		Propagation:  propagation,
		DNSNames:     CoordinatorDNSNames(),
		Now:          c.now,
		Rand:         rand.NewChaCha8([32]byte{1}),
	}
}

func step(t *testing.T, s State, o Options) (State, bool) {
	t.Helper()
	next, changed, err := Step(s, o)
	if err != nil {
		t.Fatalf("Step: %v", err)
	}
	return next, changed
}

func parse(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("certificate does not decode")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return cert
}

func verify(leaf *x509.Certificate, bundle []byte, name string, now time.Time) error {
	pool, err := Pool(bundle)
	if err != nil {
		return err
	}
	_, err = leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: name, CurrentTime: now})
	return err
}

func TestStepFresh(t *testing.T) {
	c := &clock{start}
	s, changed := step(t, State{}, options(c))
	if !changed {
		t.Fatal("changed = false for an empty state")
	}
	if s.Current == nil || s.Leaf == nil {
		t.Fatalf("Current = %v, Leaf = %v; want both set", s.Current, s.Leaf)
	}
	if s.Next != nil || len(s.Retired) != 0 {
		t.Fatalf("Next = %v, Retired = %d; want neither", s.Next, len(s.Retired))
	}
	leaf := parse(t, s.Leaf.CertPEM)
	if err := verify(leaf, s.Bundle(), names.CoordinatorServerName, c.t); err != nil {
		t.Fatalf("leaf does not verify for %s: %v", names.CoordinatorServerName, err)
	}
	if err := verify(leaf, s.Bundle(), "other.example", c.t); err == nil {
		t.Fatal("leaf verifies for other.example")
	}
	if want := start.Add(-Backdate); !leaf.NotBefore.Equal(want) {
		t.Fatalf("leaf NotBefore = %v, want %v", leaf.NotBefore, want)
	}
	if ca := parse(t, s.Current.CertPEM); !ca.NotBefore.Equal(start.Add(-Backdate)) {
		t.Fatalf("CA NotBefore = %v, want %v", ca.NotBefore, start.Add(-Backdate))
	}
}

func TestStepIdempotent(t *testing.T) {
	c := &clock{start}
	o := options(c)
	s, _ := step(t, State{}, o)
	again, changed := step(t, s, o)
	if changed {
		t.Fatal("changed = true on a second Step at the same time")
	}
	if !reflect.DeepEqual(again, s) {
		t.Fatal("second Step changed the state")
	}
}

func TestRotationKeepsTrust(t *testing.T) {
	c := &clock{start}
	o := options(c)
	type published struct {
		at     time.Time
		bundle []byte
	}
	var bundles []published
	var s State
	var first []byte
	for end := start.Add(3 * caValidity); !c.t.After(end); c.t = c.t.Add(time.Hour) {
		s, _ = step(t, s, o)
		if first == nil {
			first = s.Current.CertPEM
		}
		bundles = append(bundles, published{c.t, s.Bundle()})
		// Keep the bundles of the last Propagation: a client may still hold
		// any of them.
		for c.t.Sub(bundles[0].at) > propagation {
			bundles = bundles[1:]
		}
		leaf := parse(t, s.Leaf.CertPEM)
		for i, b := range bundles {
			if i > 0 && bytes.Equal(b.bundle, bundles[i-1].bundle) {
				continue // the same leaf, bundle and time: verified already
			}
			if err := verify(leaf, b.bundle, names.CoordinatorServerName, c.t); err != nil {
				t.Fatalf("at %v the leaf does not verify against the bundle published at %v: %v",
					c.t.Sub(start), b.at.Sub(start), err)
			}
		}
		if len(s.Retired) > 2 {
			t.Fatalf("at %v len(Retired) = %d, want at most 2", c.t.Sub(start), len(s.Retired))
		}
	}
	if bytes.Equal(s.Current.CertPEM, first) {
		t.Fatal("after three years Current is still the first CA")
	}
	if len(s.Retired) > 2 {
		t.Fatalf("len(Retired) = %d, want at most 2", len(s.Retired))
	}
}

func TestNextDoesNotSignEarly(t *testing.T) {
	c := &clock{start}
	o := options(c)
	s, _ := step(t, State{}, o)
	c.t = start.Add(caValidity / 2)
	s, _ = step(t, s, o)
	if s.Next == nil {
		t.Fatal("no Next past the CA's half life")
	}
	current := parse(t, s.Current.CertPEM)
	next := parse(t, s.Next.CertPEM)
	if err := parse(t, s.Leaf.CertPEM).CheckSignatureFrom(current); err != nil {
		t.Fatalf("just after Next appears the leaf is not signed by Current: %v", err)
	}

	c.t = c.t.Add(propagation - time.Minute)
	s, _ = step(t, s, o)
	if s.Next == nil || !bytes.Equal(parse(t, s.Current.CertPEM).Raw, current.Raw) {
		t.Fatal("Next became Current before Propagation passed")
	}
	if err := parse(t, s.Leaf.CertPEM).CheckSignatureFrom(current); err != nil {
		t.Fatalf("before Propagation passed the leaf is not signed by Current: %v", err)
	}

	c.t = c.t.Add(time.Minute)
	s, _ = step(t, s, o)
	if s.Next != nil || !bytes.Equal(parse(t, s.Current.CertPEM).Raw, next.Raw) {
		t.Fatal("Next did not become Current once Propagation passed")
	}
	if len(s.Retired) != 1 || !bytes.Equal(parse(t, s.Retired[0]).Raw, current.Raw) {
		t.Fatal("the old Current did not join Retired")
	}
	if err := parse(t, s.Leaf.CertPEM).CheckSignatureFrom(next); err != nil {
		t.Fatalf("after promotion the leaf is not signed by the new Current: %v", err)
	}
}

func TestLeafRenewedAtHalfLife(t *testing.T) {
	c := &clock{start}
	o := options(c)
	s, _ := step(t, State{}, o)
	leaf := s.Leaf

	c.t = start.Add(leafValidity/2 - time.Hour)
	s, changed := step(t, s, o)
	if changed || s.Leaf != leaf {
		t.Fatal("leaf renewed before its half life")
	}

	c.t = start.Add(leafValidity / 2)
	s, changed = step(t, s, o)
	if !changed || bytes.Equal(s.Leaf.CertPEM, leaf.CertPEM) {
		t.Fatal("leaf not renewed at its half life")
	}
	renewed := parse(t, s.Leaf.CertPEM)
	if want := c.t.Add(-Backdate); !renewed.NotBefore.Equal(want) {
		t.Fatalf("renewed leaf NotBefore = %v, want %v", renewed.NotBefore, want)
	}
	if err := verify(renewed, s.Bundle(), names.CoordinatorServerName, c.t); err != nil {
		t.Fatalf("renewed leaf does not verify: %v", err)
	}
}

func TestLeafReissuedOnNewNames(t *testing.T) {
	c := &clock{start}
	o := options(c)
	s, _ := step(t, State{}, o)
	leaf := s.Leaf

	o.DNSNames = append([]string{"elsewhere.example"}, CoordinatorDNSNames()...)
	s, changed := step(t, s, o)
	if !changed || bytes.Equal(s.Leaf.CertPEM, leaf.CertPEM) {
		t.Fatal("leaf not reissued for new names")
	}
	if err := verify(parse(t, s.Leaf.CertPEM), s.Bundle(), "elsewhere.example", c.t); err != nil {
		t.Fatalf("reissued leaf does not verify for its new name: %v", err)
	}
	if _, changed := step(t, s, o); changed {
		t.Fatal("changed = true with the same names")
	}
}

func TestCorruptStateIsAnError(t *testing.T) {
	c := &clock{start}
	o := options(c)
	good, _ := step(t, State{}, o)
	c.t = start.Add(caValidity / 2)
	withNext, _ := step(t, good, o)
	garbage := []byte("not a PEM block")
	otherKey, _ := step(t, State{}, o)

	tests := []struct {
		name    string
		corrupt func(s State) State
	}{
		{"current key", func(s State) State {
			s.Current = &KeyPair{CertPEM: s.Current.CertPEM, KeyPEM: garbage}
			return s
		}},
		{"current certificate", func(s State) State {
			s.Current = &KeyPair{CertPEM: garbage, KeyPEM: s.Current.KeyPEM}
			return s
		}},
		{"current key of another CA", func(s State) State {
			s.Current = &KeyPair{CertPEM: s.Current.CertPEM, KeyPEM: otherKey.Current.KeyPEM}
			return s
		}},
		{"next key", func(s State) State {
			s.Next = &KeyPair{CertPEM: s.Next.CertPEM, KeyPEM: garbage}
			return s
		}},
		{"retired certificate", func(s State) State {
			s.Retired = [][]byte{garbage}
			return s
		}},
		{"leaf key", func(s State) State {
			s.Leaf = &KeyPair{CertPEM: s.Leaf.CertPEM, KeyPEM: garbage}
			return s
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bad := tt.corrupt(withNext)
			got, changed, err := Step(bad, o)
			if err == nil {
				t.Fatal("Step accepted a corrupt state")
			}
			if changed || !reflect.DeepEqual(got, bad) {
				t.Fatal("Step changed a state it could not read")
			}
		})
	}
}

func TestPoolRejectsGarbage(t *testing.T) {
	block := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("garbage")})
	for name, bundle := range map[string][]byte{
		"empty":            nil,
		"not PEM":          []byte("not a PEM block"),
		"bad certificate":  block,
		"wrong block type": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("x")}),
	} {
		if _, err := Pool(bundle); err == nil {
			t.Errorf("%s: Pool accepted it", name)
		}
	}
}

// The broker has a serving certificate of its own, with its own key: each
// leaf verifies for its own Service only. It is renewed at half its life
// and after a rotation, as the coordinator's, and reissued when its names
// change; without BrokerDNSNames none is issued.
func TestBrokerLeaf(t *testing.T) {
	c := &clock{start}
	o := options(c)
	s, _ := step(t, State{}, o)
	if s.BrokerLeaf != nil {
		t.Fatal("broker leaf issued without BrokerDNSNames")
	}
	o.BrokerDNSNames = BrokerDNSNames()
	s, changed := step(t, s, o)
	if !changed || s.BrokerLeaf == nil {
		t.Fatalf("changed = %v, BrokerLeaf = %v", changed, s.BrokerLeaf)
	}
	if bytes.Equal(s.BrokerLeaf.KeyPEM, s.Leaf.KeyPEM) {
		t.Fatal("the broker shares the coordinator's key")
	}
	broker, coord := parse(t, s.BrokerLeaf.CertPEM), parse(t, s.Leaf.CertPEM)
	brokerName := names.BrokerName + "." + names.SystemNamespace + ".svc"
	for _, n := range BrokerDNSNames() {
		if err := verify(broker, s.Bundle(), n, c.t); err != nil {
			t.Fatalf("broker leaf does not verify for %s: %v", n, err)
		}
		if err := verify(coord, s.Bundle(), n, c.t); err == nil {
			t.Fatalf("coordinator leaf verifies for %s", n)
		}
	}
	if err := verify(broker, s.Bundle(), names.CoordinatorServerName, c.t); err == nil {
		t.Fatal("broker leaf verifies for the coordinator")
	}
	if !slices.Equal(BrokerDNSNames(), []string{"runnel-broker", "runnel-broker.runnel-system", brokerName, brokerName + ".cluster.local"}) {
		t.Fatalf("BrokerDNSNames() = %q", BrokerDNSNames())
	}
	if _, changed := step(t, s, o); changed {
		t.Fatal("changed on a second Step")
	}

	// Renewed at half its life.
	first := s.BrokerLeaf
	c.t = start.Add(leafValidity / 2)
	s, _ = step(t, s, o)
	if bytes.Equal(s.BrokerLeaf.CertPEM, first.CertPEM) {
		t.Fatal("broker leaf not renewed at half its life")
	}
	if err := verify(parse(t, s.BrokerLeaf.CertPEM), s.Bundle(), brokerName, c.t); err != nil {
		t.Fatalf("renewed broker leaf: %v", err)
	}
	// Reissued after a rotation: signed by the new Current.
	for range 40 {
		c.t = c.t.Add(caValidity / 20)
		s, _ = step(t, s, o)
		if err := verify(parse(t, s.BrokerLeaf.CertPEM), s.Bundle(), brokerName, c.t); err != nil {
			t.Fatalf("at %v the broker leaf does not verify: %v", c.t, err)
		}
	}
	// Reissued on new names.
	o.BrokerDNSNames = []string{"broker.elsewhere.example"}
	s, _ = step(t, s, o)
	if err := verify(parse(t, s.BrokerLeaf.CertPEM), s.Bundle(), "broker.elsewhere.example", c.t); err != nil {
		t.Fatalf("reissued broker leaf: %v", err)
	}
	// A broker leaf that does not parse is an error, as any other pair.
	bad := s
	bad.BrokerLeaf = &KeyPair{CertPEM: []byte("garbage"), KeyPEM: s.BrokerLeaf.KeyPEM}
	if _, _, err := Step(bad, o); err == nil {
		t.Fatal("no error for a broker leaf that does not parse")
	}
}
