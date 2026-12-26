package operator

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pki"
	"runnel.stream/runnel/internal/shim"
)

const testCAValidity = 8760 * time.Hour

// pkiClock is a fake clock that moves only when the test moves it.
type pkiClock struct {
	mu sync.Mutex
	t  time.Time
}

func newPKIClock() *pkiClock { return &pkiClock{t: time.Now().Truncate(time.Second)} }

func (c *pkiClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *pkiClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// newTestPKI returns a PKI that keeps its state in a namespace of its own,
// standing in for the system namespace, on the API server of c, with the
// clock clk.
func newTestPKI(t *testing.T, c client.Client, projects *Projects, clk *pkiClock) *PKI {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "system-"}}
	require.NoError(t, c.Create(context.Background(), ns))
	return &PKI{Client: c, Namespace: ns.Name, Projects: projects, Options: testPKIOptions(clk)}
}

func testPKIOptions(clk *pkiClock) pki.Options {
	return pki.Options{
		CAValidity:   testCAValidity,
		LeafValidity: 720 * time.Hour,
		Propagation:  time.Hour,
		DNSNames:     pki.CoordinatorDNSNames(),
		Now:          clk.now,
	}
}

func getSecret(t *testing.T, c client.Client, ns, name string) *corev1.Secret {
	t.Helper()
	var s corev1.Secret
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &s))
	return &s
}

func getBundle(t *testing.T, c client.Client, ns string) *corev1.ConfigMap {
	t.Helper()
	var cm corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: names.CABundleConfigMap}, &cm))
	return &cm
}

// certs parses every certificate of a PEM bundle.
func certs(t *testing.T, bundle []byte) []*x509.Certificate {
	t.Helper()
	var out []*x509.Certificate
	for {
		var block *pem.Block
		block, bundle = pem.Decode(bundle)
		if block == nil {
			break
		}
		require.Equal(t, "CERTIFICATE", block.Type)
		c, err := x509.ParseCertificate(block.Bytes)
		require.NoError(t, err)
		out = append(out, c)
	}
	return out
}

// verifyLeaf checks that the certificate in certPEM verifies against
// bundle under the coordinator's server name at now.
func verifyLeaf(t *testing.T, certPEM, bundle []byte, now time.Time) {
	t.Helper()
	leaf := certs(t, certPEM)
	require.Len(t, leaf, 1)
	pool, err := pki.Pool(bundle)
	require.NoError(t, err)
	_, err = leaf[0].Verify(x509.VerifyOptions{Roots: pool, DNSName: names.CoordinatorServerName, CurrentTime: now})
	require.NoError(t, err)
}

func TestFirstPassCreatesEverything(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	projects := startProjects(t, e.ns)
	waitState(t, projects, e.ns, ProjectReady)
	clk := newPKIClock()
	p := newTestPKI(t, server.Client, projects, clk)
	require.Nil(t, p.Bundle(), "no bundle before the first pass")

	require.NoError(t, p.pass(e.ctx))

	ca := getSecret(t, server.Client, p.Namespace, names.CASecret)
	require.NotEmpty(t, ca.Data[names.CACurrentCertKey])
	require.Contains(t, string(ca.Data[names.CACurrentKeyKey]), "PRIVATE KEY")
	require.NotContains(t, ca.Data, names.CANextCertKey)
	tlsSecret := getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret)
	require.Equal(t, corev1.SecretTypeTLS, tlsSecret.Type)
	require.Contains(t, string(tlsSecret.Data[names.TLSKeyKey]), "PRIVATE KEY")

	system := getBundle(t, server.Client, p.Namespace)
	project := getBundle(t, server.Client, e.ns)
	bundle := system.Data[names.CABundleKey]
	require.NotEmpty(t, bundle)
	require.Equal(t, bundle, project.Data[names.CABundleKey])
	require.NotContains(t, bundle, "PRIVATE KEY", "the bundle holds certificates only")
	require.Len(t, certs(t, []byte(bundle)), 1)
	require.Equal(t, []byte(bundle), p.Bundle())
	verifyLeaf(t, tlsSecret.Data[names.TLSCertKey], []byte(bundle), clk.now())
}

func TestPassIsIdempotent(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	projects := startProjects(t, e.ns)
	waitState(t, projects, e.ns, ProjectReady)
	p := newTestPKI(t, server.Client, projects, newPKIClock())
	require.NoError(t, p.pass(e.ctx))

	versions := func() []string {
		return []string{
			getSecret(t, server.Client, p.Namespace, names.CASecret).ResourceVersion,
			getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret).ResourceVersion,
			getBundle(t, server.Client, p.Namespace).ResourceVersion,
			getBundle(t, server.Client, e.ns).ResourceVersion,
		}
	}
	before := versions()
	bundle := p.Bundle()
	require.NoError(t, p.pass(e.ctx))
	require.Equal(t, before, versions())
	require.Equal(t, bundle, p.Bundle())
}

func TestRotationPublishesBeforeSigning(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	projects := startProjects(t, e.ns)
	waitState(t, projects, e.ns, ProjectReady)
	clk := newPKIClock()
	p := newTestPKI(t, server.Client, projects, clk)
	require.NoError(t, p.pass(e.ctx))
	first := getSecret(t, server.Client, p.Namespace, names.CASecret).Data[names.CACurrentCertKey]
	leaf := getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret).Data[names.TLSCertKey]

	clk.advance(testCAValidity/2 + time.Minute)
	require.NoError(t, p.pass(e.ctx))

	ca := getSecret(t, server.Client, p.Namespace, names.CASecret)
	require.Equal(t, first, ca.Data[names.CACurrentCertKey], "the first CA still signs")
	require.NotEmpty(t, ca.Data[names.CANextCertKey])
	for _, ns := range []string{p.Namespace, e.ns} {
		bundle := []byte(getBundle(t, server.Client, ns).Data[names.CABundleKey])
		require.Len(t, certs(t, bundle), 2, "namespace %s", ns)
		require.Contains(t, string(bundle), string(ca.Data[names.CANextCertKey]), "namespace %s", ns)
	}
	current := getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret).Data[names.TLSCertKey]
	// The leaf, past its own half life, is issued again, by the first CA.
	require.NotEqual(t, leaf, current)
	verifyLeaf(t, current, first, clk.now())
	require.Len(t, certs(t, p.Bundle()), 2)
}

func TestPromotionSwitchesTheLeaf(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	projects := startProjects(t, e.ns)
	waitState(t, projects, e.ns, ProjectReady)
	clk := newPKIClock()
	p := newTestPKI(t, server.Client, projects, clk)
	require.NoError(t, p.pass(e.ctx))
	first := getSecret(t, server.Client, p.Namespace, names.CASecret).Data[names.CACurrentCertKey]

	// Past half life: two CAs published, the leaf signed by the first.
	clk.advance(testCAValidity/2 + time.Minute)
	require.NoError(t, p.pass(e.ctx))
	second := getSecret(t, server.Client, p.Namespace, names.CASecret).Data[names.CANextCertKey]
	require.NotEmpty(t, second)
	before := map[string][]byte{}
	for _, ns := range []string{p.Namespace, e.ns} {
		before[ns] = []byte(getBundle(t, server.Client, ns).Data[names.CABundleKey])
		require.Len(t, certs(t, before[ns]), 2, ns)
	}
	verifyLeaf(t, getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret).Data[names.TLSCertKey], first, clk.now())

	// Past the propagation delay: the new CA signs.
	clk.advance(time.Hour + pki.Backdate + time.Minute)
	require.NoError(t, p.pass(e.ctx))
	ca := getSecret(t, server.Client, p.Namespace, names.CASecret)
	require.Equal(t, second, ca.Data[names.CACurrentCertKey])
	require.NotContains(t, ca.Data, names.CANextCertKey)
	require.Equal(t, first, ca.Data[names.CARetiredKey])
	leaf := getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret).Data[names.TLSCertKey]
	verifyLeaf(t, leaf, second, clk.now())
	pool, err := pki.Pool(first)
	require.NoError(t, err)
	_, err = certs(t, leaf)[0].Verify(x509.VerifyOptions{Roots: pool, DNSName: names.CoordinatorServerName, CurrentTime: clk.now()})
	require.Error(t, err, "the new leaf is not signed by the first CA")
	for _, ns := range []string{p.Namespace, e.ns} {
		bundle := getBundle(t, server.Client, ns).Data[names.CABundleKey]
		require.Contains(t, bundle, string(first), "%s: the old CA stays in the bundle", ns)
		require.Contains(t, bundle, string(second), ns)
		// A client that holds the bundle published before the switch
		// trusts the new leaf.
		verifyLeaf(t, leaf, before[ns], clk.now())
	}
}

func TestCorruptSecretIsNotOverwritten(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	p := newTestPKI(t, server.Client, nil, newPKIClock())
	const keyMaterial = "do-not-print-this-key-material"
	corrupt := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: names.CASecret, Namespace: p.Namespace},
		Data: map[string][]byte{
			names.CACurrentCertKey: []byte("not a certificate"),
			names.CACurrentKeyKey:  []byte(keyMaterial),
		},
	}
	require.NoError(t, server.Client.Create(e.ctx, corrupt))

	err := p.pass(e.ctx)
	require.Error(t, err)
	require.NotContains(t, err.Error(), keyMaterial)

	got := getSecret(t, server.Client, p.Namespace, names.CASecret)
	require.Equal(t, corrupt.ResourceVersion, got.ResourceVersion)
	require.Equal(t, corrupt.Data, got.Data)
	for _, obj := range []client.Object{&corev1.Secret{}, &corev1.ConfigMap{}} {
		name := names.CoordinatorTLSSecret
		if _, ok := obj.(*corev1.ConfigMap); ok {
			name = names.CABundleConfigMap
		}
		err := server.Client.Get(e.ctx, types.NamespacedName{Namespace: p.Namespace, Name: name}, obj)
		require.True(t, apierrors.IsNotFound(err), "%T %s: %v", obj, name, err)
	}
	require.Nil(t, p.Bundle())
}

func TestNewlyEnrolledNamespaceGetsBundle(t *testing.T) {
	t.Parallel()
	ns := unlabelledNamespace(t, server.Client)
	projects := startProjects(t, ns)
	p := newTestPKI(t, server.Client, projects, newPKIClock())
	p.Interval = 50 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	require.Eventually(t, func() bool { return p.Bundle() != nil }, waitTimeout, waitTick)
	var cm corev1.ConfigMap
	key := types.NamespacedName{Namespace: ns, Name: names.CABundleConfigMap}
	require.True(t, apierrors.IsNotFound(server.Client.Get(ctx, key, &cm)), "not enrolled: no bundle")

	setLabel(t, server.Client, ns, true)
	waitState(t, projects, ns, ProjectReady)
	require.Eventually(t, func() bool { return server.Client.Get(ctx, key, &cm) == nil }, waitTimeout, waitTick)
	require.Equal(t, string(p.Bundle()), cm.Data[names.CABundleKey])
}

func TestRunWaitsForBundle(t *testing.T) {
	t.Parallel()
	p := newTestPKI(t, server.Client, nil, newPKIClock())
	e := startOperator(t, func(c *Config) { c.PKI = p })
	e.createPipeline(inlineSpec())
	run := e.createRun(runName, "")

	got := e.waitRun(runName, "Pending for the bundle", func(r *v1alpha1.Run) bool {
		return r.Status.Phase == v1alpha1.RunPending && strings.Contains(r.Status.Message, "CA bundle")
	})
	require.Empty(t, got.Status.Resolved)
	require.Empty(t, e.pods(run))

	require.NoError(t, p.pass(e.ctx))
	e.waitPhase(runName, v1alpha1.RunRunning)
	pods := e.waitPods(run, 2)
	bundle := getBundle(t, server.Client, e.ns)
	require.Equal(t, string(p.Bundle()), bundle.Data[names.CABundleKey])
	for _, pod := range pods {
		c := pod.Spec.Containers[0]
		m := mountAt(c, names.CADir)
		require.NotNil(t, m, pod.Name)
		v := volume(&pod, m.Name)
		require.NotNil(t, v)
		require.NotNil(t, v.ConfigMap)
		require.Equal(t, names.CABundleConfigMap, v.ConfigMap.Name)
		require.Contains(t, c.Env, corev1.EnvVar{Name: shim.EnvCAFile, Value: names.CAFile})
	}
}

// verifyFor checks that the certificate in certPEM verifies against bundle
// for name at now, and returns the error.
func verifyFor(t *testing.T, certPEM, bundle []byte, name string, now time.Time) error {
	t.Helper()
	leaf := certs(t, certPEM)
	require.Len(t, leaf, 1)
	pool, err := pki.Pool(bundle)
	require.NoError(t, err)
	_, err = leaf[0].Verify(x509.VerifyOptions{Roots: pool, DNSName: name, CurrentTime: now})
	return err
}

// With BrokerDNSNames the CA keeps the broker's serving certificate in a
// Secret of its own, with its own key: each leaf verifies for its own
// Service only. An installation that had no broker Secret gets one at the
// next pass; the pass after is idempotent; when a new CA starts signing,
// the broker's leaf is issued again by it, as the coordinator's; a broker
// Secret of another type is left as it is.
func TestBrokerLeafSecret(t *testing.T) {
	t.Parallel()
	e, _ := newTestEnv(t)
	projects := startProjects(t, e.ns)
	waitState(t, projects, e.ns, ProjectReady)
	clk := newPKIClock()
	p := newTestPKI(t, server.Client, projects, clk)
	// Before the broker: no broker Secret.
	require.NoError(t, p.pass(e.ctx))
	var none corev1.Secret
	require.True(t, apierrors.IsNotFound(server.Client.Get(e.ctx, types.NamespacedName{Namespace: p.Namespace, Name: names.BrokerTLSSecret}, &none)))
	coordBefore := getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret).Data[names.TLSCertKey]

	p.Options.BrokerDNSNames = pki.BrokerDNSNames()
	require.NoError(t, p.pass(e.ctx))
	broker := getSecret(t, server.Client, p.Namespace, names.BrokerTLSSecret)
	coord := getSecret(t, server.Client, p.Namespace, names.CoordinatorTLSSecret)
	require.Equal(t, corev1.SecretTypeTLS, broker.Type)
	require.Equal(t, coordBefore, coord.Data[names.TLSCertKey], "the coordinator's leaf is kept")
	require.NotEqual(t, coord.Data[names.TLSKeyKey], broker.Data[names.TLSKeyKey], "a key of its own")
	bundle := p.Bundle()
	brokerName := names.BrokerName + "." + names.SystemNamespace + ".svc"
	require.NoError(t, verifyFor(t, broker.Data[names.TLSCertKey], bundle, brokerName, clk.now()))
	require.Error(t, verifyFor(t, broker.Data[names.TLSCertKey], bundle, names.CoordinatorServerName, clk.now()))
	require.Error(t, verifyFor(t, coord.Data[names.TLSCertKey], bundle, brokerName, clk.now()))

	rv := broker.ResourceVersion
	require.NoError(t, p.pass(e.ctx))
	require.Equal(t, rv, getSecret(t, server.Client, p.Namespace, names.BrokerTLSSecret).ResourceVersion)

	// A new CA, then its promotion: the broker's leaf follows.
	clk.advance(testCAValidity/2 + time.Minute)
	require.NoError(t, p.pass(e.ctx))
	clk.advance(time.Hour + pki.Backdate + time.Minute)
	require.NoError(t, p.pass(e.ctx))
	ca := getSecret(t, server.Client, p.Namespace, names.CASecret)
	leaf := getSecret(t, server.Client, p.Namespace, names.BrokerTLSSecret).Data[names.TLSCertKey]
	require.NoError(t, verifyFor(t, leaf, ca.Data[names.CACurrentCertKey], brokerName, clk.now()))

	// Another type: left as it is, and the pass fails.
	q := newTestPKI(t, server.Client, projects, clk)
	q.Options.BrokerDNSNames = pki.BrokerDNSNames()
	require.NoError(t, server.Client.Create(e.ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: q.Namespace, Name: names.BrokerTLSSecret},
		Data: map[string][]byte{"x": []byte("y")}}))
	err := q.pass(e.ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), names.BrokerTLSSecret)
	require.Equal(t, []byte("y"), getSecret(t, server.Client, q.Namespace, names.BrokerTLSSecret).Data["x"])
}
