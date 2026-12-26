// Package pki is Runnel's certificate authority. It is pure logic: Step takes
// the stored state and the time and returns the next state, and the caller
// (the operator) stores it. Nothing here touches Kubernetes or the network.
//
// The CA rotates without breaking trust: a new CA is created at the current
// one's half life and published in the bundle for Propagation before it
// signs anything, and a CA that stopped signing stays in the bundle until it
// expires, so that every serving certificate in use verifies against every
// bundle a client may hold.
package pki

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"time"

	"runnel.stream/runnel/internal/names"
)

// Backdate is how far before its issue every certificate becomes valid, so
// that a peer whose clock runs a little behind still accepts it.
const Backdate = 5 * time.Minute

// Defaults of Options.
const (
	defaultCAValidity   = 8760 * time.Hour
	defaultLeafValidity = 720 * time.Hour
	defaultPropagation  = time.Hour
)

const (
	certBlock = "CERTIFICATE"
	keyBlock  = "PRIVATE KEY"
)

// KeyPair is a certificate and its private key, both PEM.
type KeyPair struct{ CertPEM, KeyPEM []byte }

// State is everything the certificate authority stores between steps.
type State struct {
	Current *KeyPair // the CA that signs
	Next    *KeyPair // a newer CA, published and not signing yet
	Retired [][]byte // certificates (PEM) of earlier CAs that have not expired
	Leaf    *KeyPair // the coordinator's serving certificate
	// BrokerLeaf is the credential broker's serving certificate, its own
	// key: neither server can present the other's names.
	BrokerLeaf *KeyPair
}

// Options configure Step. The zero value of a field selects its default.
type Options struct {
	// CAValidity is how long a CA certificate is valid; LeafValidity how
	// long the serving certificate is; Propagation how long a new CA is
	// published before it signs. Zero: 8760h, 720h, 1h.
	CAValidity, LeafValidity, Propagation time.Duration
	DNSNames                              []string // of the leaf
	// BrokerDNSNames are the names of BrokerLeaf; empty: no broker leaf is
	// issued (and one in the state is kept as it is).
	BrokerDNSNames []string
	Now            func() time.Time // nil: time.Now
	Rand           io.Reader        // nil: crypto/rand
}

func (o Options) withDefaults() Options {
	if o.CAValidity == 0 {
		o.CAValidity = defaultCAValidity
	}
	if o.LeafValidity == 0 {
		o.LeafValidity = defaultLeafValidity
	}
	if o.Propagation == 0 {
		o.Propagation = defaultPropagation
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Rand == nil {
		o.Rand = rand.Reader
	}
	return o
}

// CoordinatorDNSNames are the names of the coordinator's Service, the DNS
// names of its serving certificate.
func CoordinatorDNSNames() []string {
	short := names.CoordinatorName + "." + names.SystemNamespace
	return []string{
		names.CoordinatorName,
		short,
		short + ".svc",
		short + ".svc.cluster.local",
	}
}

// BrokerDNSNames are the names of the credential broker's Service.
func BrokerDNSNames() []string {
	short := names.BrokerName + "." + names.SystemNamespace
	return []string{
		names.BrokerName,
		short,
		short + ".svc",
		short + ".svc.cluster.local",
	}
}

// pair is a parsed KeyPair, with the KeyPair it came from.
type pair struct {
	kp   *KeyPair
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// retiredCert is a parsed certificate of Retired, with its PEM.
type retiredCert struct {
	pem  []byte
	cert *x509.Certificate
}

// Step advances the certificate authority to the time o.Now and returns the
// state to store, and whether it differs from s. Its rules, applied in this
// order and each at most once:
//
//   - no Current: a CA is created;
//   - Current past half its life and no Next: a Next CA is created;
//   - Propagation has passed since Next became valid (Backdate included):
//     Current's certificate joins Retired and Next becomes Current;
//   - expired certificates leave Retired;
//   - the leaf is issued again when it is missing, past half its life, not
//     signed by Current, or its DNS names differ from o.DNSNames;
//   - with o.BrokerDNSNames, the broker's leaf likewise, against them.
//
// Every certificate it issues becomes valid Backdate before now. A state
// that does not parse is an error, and s is returned unchanged with it: Step
// never replaces what it cannot read.
func Step(s State, o Options) (next State, changed bool, err error) {
	o = o.withDefaults()
	now := o.Now()

	cur, err := parsePair(s.Current, "current CA")
	if err != nil {
		return s, false, err
	}
	nxt, err := parsePair(s.Next, "next CA")
	if err != nil {
		return s, false, err
	}
	leaf, err := parsePair(s.Leaf, "leaf")
	if err != nil {
		return s, false, err
	}
	brokerLeaf, err := parsePair(s.BrokerLeaf, "broker leaf")
	if err != nil {
		return s, false, err
	}
	retired := make([]retiredCert, 0, len(s.Retired)+1)
	for i, p := range s.Retired {
		c, err := parseCert(p)
		if err != nil {
			return s, false, fmt.Errorf("pki: retired CA %d: %w", i, err)
		}
		retired = append(retired, retiredCert{p, c})
	}

	n := s
	if cur == nil {
		if cur, err = newCA(now, o); err != nil {
			return s, false, err
		}
		n.Current, changed = cur.kp, true
	}
	if nxt == nil && pastHalfLife(cur.cert, now) {
		if nxt, err = newCA(now, o); err != nil {
			return s, false, err
		}
		n.Next, changed = nxt.kp, true
	}
	retiredChanged := false
	if nxt != nil && !now.Before(nxt.cert.NotBefore.Add(Backdate+o.Propagation)) {
		retired = slices.Insert(retired, 0, retiredCert{cur.kp.CertPEM, cur.cert})
		cur, nxt = nxt, nil
		n.Current, n.Next = cur.kp, nil
		changed, retiredChanged = true, true
	}
	if kept := slices.DeleteFunc(retired, func(r retiredCert) bool { return now.After(r.cert.NotAfter) }); len(kept) != len(retired) || retiredChanged {
		n.Retired = nil
		for _, r := range kept {
			n.Retired = append(n.Retired, r.pem)
		}
		changed = true
	}
	if stale(leaf, cur, now, o.DNSNames) {
		if leaf, err = newLeaf(cur, now, o, names.CoordinatorServerName, o.DNSNames); err != nil {
			return s, false, err
		}
		n.Leaf, changed = leaf.kp, true
	}
	if len(o.BrokerDNSNames) > 0 && stale(brokerLeaf, cur, now, o.BrokerDNSNames) {
		if brokerLeaf, err = newLeaf(cur, now, o, o.BrokerDNSNames[0], o.BrokerDNSNames); err != nil {
			return s, false, err
		}
		n.BrokerLeaf, changed = brokerLeaf.kp, true
	}
	if !changed {
		return s, false, nil
	}
	return n, true, nil
}

// Bundle is the PEM of every CA certificate a client must trust, newest
// first: Next, Current, then Retired.
func (s State) Bundle() []byte {
	var b bytes.Buffer
	for _, kp := range []*KeyPair{s.Next, s.Current} {
		if kp != nil {
			b.Write(kp.CertPEM)
		}
	}
	for _, p := range s.Retired {
		b.Write(p)
	}
	return b.Bytes()
}

// Pool returns a certificate pool of the certificates in bundle, as Bundle
// writes it. It fails when no certificate in bundle parses.
func Pool(bundle []byte) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(bundle) {
		return nil, errors.New("pki: no certificate in the bundle")
	}
	return pool, nil
}

// stale reports whether leaf must be issued again: missing, past half its
// life, not signed by cur, or naming other DNS names than dnsNames.
func stale(leaf, cur *pair, now time.Time, dnsNames []string) bool {
	return leaf == nil || pastHalfLife(leaf.cert, now) || !issuedBy(leaf.cert, cur.cert) ||
		!sameNames(leaf.cert.DNSNames, dnsNames)
}

func pastHalfLife(c *x509.Certificate, now time.Time) bool {
	return !now.Before(c.NotBefore.Add(c.NotAfter.Sub(c.NotBefore) / 2))
}

// issuedBy reports whether c names ca as its issuer, by subject and by key
// identifier (a hash of ca's public key). It does not check the signature:
// Step reads only certificates it wrote, from a store that holds the CA key
// too, and a signature check on every step costs more than all the rest.
func issuedBy(c, ca *x509.Certificate) bool {
	return bytes.Equal(c.RawIssuer, ca.RawSubject) &&
		len(ca.SubjectKeyId) > 0 && bytes.Equal(c.AuthorityKeyId, ca.SubjectKeyId)
}

func sameNames(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

func parsePair(kp *KeyPair, what string) (*pair, error) {
	if kp == nil {
		return nil, nil
	}
	cert, err := parseCert(kp.CertPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: %s: %w", what, err)
	}
	block, _ := pem.Decode(kp.KeyPEM)
	if block == nil || block.Type != keyBlock {
		return nil, fmt.Errorf("pki: %s: no %s block", what, keyBlock)
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("pki: %s: %w", what, err)
	}
	key, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("pki: %s: key is %T, not ECDSA", what, k)
	}
	if !key.PublicKey.Equal(cert.PublicKey) {
		return nil, fmt.Errorf("pki: %s: key does not match the certificate", what)
	}
	return &pair{kp, cert, key}, nil
}

func parseCert(p []byte) (*x509.Certificate, error) {
	block, _ := pem.Decode(p)
	if block == nil || block.Type != certBlock {
		return nil, fmt.Errorf("no %s block", certBlock)
	}
	return x509.ParseCertificate(block.Bytes)
}

func newCA(now time.Time, o Options) (*pair, error) {
	serial, err := newSerial(o.Rand)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: names.Product + " CA " + serial.Text(16)},
		NotBefore:             now.Add(-Backdate),
		NotAfter:              now.Add(o.CAValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	return issue(tmpl, nil, o.Rand)
}

func newLeaf(ca *pair, now time.Time, o Options, commonName string, dnsNames []string) (*pair, error) {
	serial, err := newSerial(o.Rand)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: commonName},
		DNSNames:     slices.Clone(dnsNames),
		NotBefore:    now.Add(-Backdate),
		NotAfter:     now.Add(o.LeafValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	return issue(tmpl, ca, o.Rand)
}

// issue creates a key and a certificate from tmpl, signed by parent, or
// self-signed when parent is nil.
func issue(tmpl *x509.Certificate, parent *pair, r io.Reader) (*pair, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), r)
	if err != nil {
		return nil, fmt.Errorf("pki: generate key: %w", err)
	}
	parentCert, signer := tmpl, key
	if parent != nil {
		parentCert, signer = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(r, tmpl, parentCert, &key.PublicKey, signer)
	if err != nil {
		return nil, fmt.Errorf("pki: create certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("pki: parse created certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("pki: marshal key: %w", err)
	}
	kp := &KeyPair{
		CertPEM: pem.EncodeToMemory(&pem.Block{Type: certBlock, Bytes: der}),
		KeyPEM:  pem.EncodeToMemory(&pem.Block{Type: keyBlock, Bytes: keyDER}),
	}
	return &pair{kp, cert, key}, nil
}

// newSerial returns a random 128-bit serial number.
func newSerial(r io.Reader) (*big.Int, error) {
	serial, err := rand.Int(r, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, fmt.Errorf("pki: serial number: %w", err)
	}
	return serial, nil
}
