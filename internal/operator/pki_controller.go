package operator

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
)

const (
	// DefaultPKIInterval is how often the certificate authority makes a
	// pass when PKI.Interval is zero.
	DefaultPKIInterval = 10 * time.Minute
	// pkiRetryMin is the first wait after a failed pass; each further
	// failure doubles it, up to the interval.
	pkiRetryMin = time.Second
)

// PKI is the operator's certificate authority in Kubernetes: it keeps the
// state of package pki in Secrets of the system namespace (names.CASecret
// with the CAs and their keys, names.CoordinatorTLSSecret with the
// coordinator's serving certificate and, when Options.BrokerDNSNames are
// set, names.BrokerTLSSecret with the broker's) and publishes the CA bundle in the
// ConfigMap names.CABundleConfigMap, in the system namespace and in every
// enrolled namespace. The certificate logic is package pki's.
//
// It runs on the leader only. Client must not cache: the operator has no
// cluster-wide rights to watch Secrets or ConfigMaps.
type PKI struct {
	Client    client.Client // reads and writes without a cache
	Namespace string        // names.SystemNamespace
	Projects  *Projects     // nil: no project namespace gets the bundle by a pass
	Options   pki.Options
	Interval  time.Duration // zero: DefaultPKIInterval

	mu     sync.Mutex
	bundle []byte // of the state stored in the Secrets; nil before the first pass
}

// NeedLeaderElection makes PKI run on the leader only: two writers of the
// same Secrets would only conflict.
func (p *PKI) NeedLeaderElection() bool { return true }

// Start makes a pass at once and then every Interval until ctx ends; a
// failed pass is reported and retried sooner, with backoff. It returns nil
// when ctx ends.
func (p *PKI) Start(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("pki")
	interval := p.Interval
	if interval <= 0 {
		interval = DefaultPKIInterval
	}
	retry := min(pkiRetryMin, interval)
	for {
		wait := interval
		if err := p.pass(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if _, quiet := err.(*secretConflictError); quiet {
				logger.V(1).Info("certificate authority pass ended on a write conflict; the next pass reads again", "error", err.Error())
			} else {
				logger.Error(err, "certificate authority pass failed")
			}
			wait, retry = retry, min(2*retry, interval)
		} else {
			retry = min(pkiRetryMin, interval)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
	}
}

// Bundle returns the CA bundle (PEM) of the stored state, nil before the
// first pass that read or wrote it.
func (p *PKI) Bundle() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bundle
}

func (p *PKI) setBundle(b []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bundle = b
}

// EnsureBundle writes the current bundle to the ConfigMap of namespace
// unless it holds it already. Before the first pass there is no bundle and
// it fails.
func (p *PKI) EnsureBundle(ctx context.Context, namespace string) error {
	b := p.Bundle()
	if b == nil {
		return errors.New("no CA bundle yet: the certificate authority has not made its first pass")
	}
	err := p.writeBundle(ctx, namespace, b)
	if p.Projects != nil {
		p.Projects.Refused(namespace, err)
	}
	return err
}

// pass is one round: read the state, step it, publish the bundle, store
// the state. When the state changed, every ConfigMap is written before the
// Secrets, so that a new CA is published before anything relies on it; a
// failure in the system namespace stops the pass before the Secrets. A
// project namespace that fails is reported and does not stop the others.
// A Secret that does not parse is reported and never overwritten.
func (p *PKI) pass(ctx context.Context) error {
	caSecret, err := p.readSecret(ctx, names.CASecret)
	if err != nil {
		return err
	}
	tlsSecret, err := p.readSecret(ctx, names.CoordinatorTLSSecret)
	if err != nil {
		return err
	}
	if tlsSecret != nil && tlsSecret.Type != corev1.SecretTypeTLS {
		return fmt.Errorf("pki: Secret %s/%s has type %q, not %q; it is left as it is",
			p.Namespace, names.CoordinatorTLSSecret, tlsSecret.Type, corev1.SecretTypeTLS)
	}
	var brokerSecret *corev1.Secret
	if len(p.Options.BrokerDNSNames) > 0 {
		if brokerSecret, err = p.readSecret(ctx, names.BrokerTLSSecret); err != nil {
			return err
		}
		if brokerSecret != nil && brokerSecret.Type != corev1.SecretTypeTLS {
			return fmt.Errorf("pki: Secret %s/%s has type %q, not %q; it is left as it is",
				p.Namespace, names.BrokerTLSSecret, brokerSecret.Type, corev1.SecretTypeTLS)
		}
	}
	state, err := stateOf(caSecret, tlsSecret)
	if err != nil {
		return fmt.Errorf("pki: Secret %s/%s: %w; it is left as it is", p.Namespace, names.CASecret, err)
	}
	if brokerSecret != nil {
		state.BrokerLeaf = keyPair(brokerSecret.Data, names.TLSCertKey, names.TLSKeyKey)
	}
	next, changed, err := pki.Step(state, p.Options)
	if err != nil {
		return fmt.Errorf("pki: Secrets %s/%s and %s/%s do not hold a valid state, they are left as they are: %w",
			p.Namespace, names.CASecret, p.Namespace, names.CoordinatorTLSSecret, err)
	}
	bundle := next.Bundle()
	if !changed {
		p.setBundle(bundle)
	}

	if err := p.writeBundle(ctx, p.Namespace, bundle); err != nil {
		return err
	}
	var projectErrs []error
	if p.Projects != nil {
		for _, ns := range p.Projects.Ready() {
			if ns == p.Namespace {
				continue
			}
			err := p.writeBundle(ctx, ns, bundle)
			if p.Projects.Refused(ns, err) {
				continue // no longer enrolled: nothing to publish there
			}
			if err != nil {
				projectErrs = append(projectErrs, err)
			}
		}
	}

	if changed {
		err := p.writeSecret(ctx, caSecret, names.CASecret, corev1.SecretTypeOpaque, caData(next))
		if err == nil {
			leaf := map[string][]byte{names.TLSCertKey: next.Leaf.CertPEM, names.TLSKeyKey: next.Leaf.KeyPEM}
			err = p.writeSecret(ctx, tlsSecret, names.CoordinatorTLSSecret, corev1.SecretTypeTLS, leaf)
		}
		if err == nil && next.BrokerLeaf != nil && len(p.Options.BrokerDNSNames) > 0 {
			leaf := map[string][]byte{names.TLSCertKey: next.BrokerLeaf.CertPEM, names.TLSKeyKey: next.BrokerLeaf.KeyPEM}
			err = p.writeSecret(ctx, brokerSecret, names.BrokerTLSSecret, corev1.SecretTypeTLS, leaf)
		}
		if err != nil {
			if isWriteConflict(err) {
				err = &secretConflictError{err}
			}
			// A conflict is quiet only on its own: failures of project
			// namespaces are always reported.
			if len(projectErrs) == 0 {
				return err
			}
			return errors.Join(append(projectErrs, err)...)
		}
		p.setBundle(bundle)
	}
	return errors.Join(projectErrs...)
}

// secretConflictError is a Secret write that lost to another writer. A
// pass that fails with it alone ends cleanly: the next pass reads again.
type secretConflictError struct{ err error }

func (e *secretConflictError) Error() string { return e.err.Error() }
func (e *secretConflictError) Unwrap() error { return e.err }

// readSecret reads Secret name of the system namespace; nil when it does
// not exist.
func (p *PKI) readSecret(ctx context.Context, name string) (*corev1.Secret, error) {
	var s corev1.Secret
	err := p.Client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: name}, &s)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("pki: reading Secret %s/%s: %w", p.Namespace, name, err)
	}
	return &s, nil
}

// writeSecret stores data in Secret name: it creates it when existing is
// nil, else updates existing as read, under its resourceVersion.
func (p *PKI) writeSecret(ctx context.Context, existing *corev1.Secret, name string, typ corev1.SecretType, data map[string][]byte) error {
	var err error
	if existing == nil {
		err = p.Client.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: p.Namespace},
			Type:       typ,
			Data:       data,
		})
	} else {
		s := existing.DeepCopy()
		s.Data = data
		err = p.Client.Update(ctx, s)
	}
	if err != nil {
		return fmt.Errorf("pki: writing Secret %s/%s: %w", p.Namespace, name, err)
	}
	return nil
}

// writeBundle makes the ConfigMap of namespace hold bundle, writing it
// only when its content differs.
func (p *PKI) writeBundle(ctx context.Context, namespace string, bundle []byte) error {
	var cm corev1.ConfigMap
	err := p.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: names.CABundleConfigMap}, &cm)
	switch {
	case apierrors.IsNotFound(err):
		err = p.Client.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: names.CABundleConfigMap, Namespace: namespace},
			Data:       map[string]string{names.CABundleKey: string(bundle)},
		})
	case err != nil:
	case cm.Data[names.CABundleKey] == string(bundle):
		return nil
	default:
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data[names.CABundleKey] = string(bundle)
		err = p.Client.Update(ctx, &cm)
	}
	if err != nil {
		return fmt.Errorf("pki: writing ConfigMap %s/%s: %w", namespace, names.CABundleConfigMap, err)
	}
	return nil
}

// stateOf reads the pki state from the two Secrets, either nil when absent.
func stateOf(ca, leaf *corev1.Secret) (pki.State, error) {
	var s pki.State
	if leaf != nil {
		s.Leaf = keyPair(leaf.Data, names.TLSCertKey, names.TLSKeyKey)
	}
	if ca == nil {
		return s, nil
	}
	s.Current = keyPair(ca.Data, names.CACurrentCertKey, names.CACurrentKeyKey)
	s.Next = keyPair(ca.Data, names.CANextCertKey, names.CANextKeyKey)
	retired, err := splitPEM(ca.Data[names.CARetiredKey])
	if err != nil {
		return s, fmt.Errorf("key %s: %w", names.CARetiredKey, err)
	}
	s.Retired = retired
	return s, nil
}

// keyPair is the pair stored under certKey and keyKey; nil when neither is
// there. One without the other is a pair that does not parse.
func keyPair(data map[string][]byte, certKey, keyKey string) *pki.KeyPair {
	c, k := data[certKey], data[keyKey]
	if len(c) == 0 && len(k) == 0 {
		return nil
	}
	return &pki.KeyPair{CertPEM: c, KeyPEM: k}
}

// splitPEM splits concatenated PEM into its blocks, each encoded on its
// own. Anything else than PEM blocks and white space is an error.
func splitPEM(b []byte) ([][]byte, error) {
	var out [][]byte
	for {
		b = bytes.TrimSpace(b)
		if len(b) == 0 {
			return out, nil
		}
		// pem.Decode skips whatever precedes a block; that is not PEM.
		if !bytes.HasPrefix(b, []byte("-----BEGIN ")) {
			return nil, errors.New("data that is not PEM")
		}
		block, rest := pem.Decode(b)
		if block == nil {
			return nil, errors.New("data that is not PEM")
		}
		out = append(out, pem.EncodeToMemory(block))
		b = rest
	}
}

// caData is the content of names.CASecret for s.
func caData(s pki.State) map[string][]byte {
	d := map[string][]byte{
		names.CACurrentCertKey: s.Current.CertPEM,
		names.CACurrentKeyKey:  s.Current.KeyPEM,
	}
	if s.Next != nil {
		d[names.CANextCertKey] = s.Next.CertPEM
		d[names.CANextKeyKey] = s.Next.KeyPEM
	}
	if len(s.Retired) > 0 {
		d[names.CARetiredKey] = bytes.Join(s.Retired, nil)
	}
	return d
}

// isWriteConflict reports whether err is a write that lost to another
// writer: the object changed, or appeared, since it was read.
func isWriteConflict(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
}
