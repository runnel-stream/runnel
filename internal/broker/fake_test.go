//go:build brokerfake

package broker

import (
	"context"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/api/v1alpha1"
)

// fakeTokenRE is the form of a fake token as the compatibility matrix
// (test/compat) reads it: fake.<serial>.<expiry, Unix seconds>.
var fakeTokenRE = regexp.MustCompile(`^fake\.([A-Za-z0-9]+)\.(\d+)$`)

func parseFake(t *testing.T, tok string) (serial string, expiry time.Time) {
	t.Helper()
	m := fakeTokenRE.FindStringSubmatch(tok)
	require.NotNil(t, m, "token %q", tok)
	sec, err := strconv.ParseInt(m[2], 10, 64)
	require.NoError(t, err)
	return m[1], time.Unix(sec, 0)
}

// Every source type mints from the fake: aws keys and gcp tokens expire
// ttl after now, carry a serial no other mint has, and say both in the
// token; static values are the Secret's, as without the fake.
func TestFakeMinters(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	ms := FakeMinters(2*time.Minute, func() time.Time { return now })
	for _, src := range []string{sourceGCPKey, sourceGCPImpersonate, sourceAWSKeys, sourceAWSAssumeRole, sourceStatic} {
		require.Contains(t, ms, src)
	}
	ctx := context.Background()
	seen := map[string]bool{}

	awsCred := &v1alpha1.Credential{Spec: v1alpha1.CredentialSpec{Kind: kindAWS, Source: v1alpha1.CredentialSource{Type: sourceAWSKeys}}}
	for range 3 {
		m, err := ms[sourceAWSKeys].Mint(ctx, awsCred, map[string][]byte{"x": []byte("y")}, MintRequest{Kind: kindAWS})
		require.NoError(t, err)
		require.Equal(t, now.Add(2*time.Minute), m.Expiry)
		serial, exp := parseFake(t, m.SessionToken)
		require.Equal(t, m.Expiry.Unix(), exp.Unix())
		require.False(t, seen[serial], "serial %s twice", serial)
		seen[serial] = true
		require.Len(t, m.AccessKeyID, 20)
		require.Regexp(t, `^ASIA[A-Z0-9]{16}$`, m.AccessKeyID)
		require.NotEmpty(t, m.SecretAccessKey)
	}

	gcpCred := &v1alpha1.Credential{Spec: v1alpha1.CredentialSpec{Kind: kindGCP,
		Source: v1alpha1.CredentialSource{Type: sourceGCPImpersonate, ServiceAccount: "sa@p.iam.gserviceaccount.com"}}}
	now = now.Add(time.Minute)
	m, err := ms[sourceGCPImpersonate].Mint(ctx, gcpCred, nil, MintRequest{Kind: kindGCP, Scopes: []string{"s"}})
	require.NoError(t, err)
	require.Equal(t, now.Add(2*time.Minute), m.Expiry)
	serial, exp := parseFake(t, m.Token)
	require.Equal(t, m.Expiry.Unix(), exp.Unix())
	require.False(t, seen[serial])
	require.Equal(t, "sa@p.iam.gserviceaccount.com", m.ServiceAccountEmail)
	require.NotEmpty(t, m.ProjectID)

	// A gcp-key source has no service account in its spec: a fake one.
	m, err = ms[sourceGCPKey].Mint(ctx, &v1alpha1.Credential{Spec: v1alpha1.CredentialSpec{Kind: kindGCP,
		Source: v1alpha1.CredentialSource{Type: sourceGCPKey}}}, map[string][]byte{"key.json": []byte("{}")}, MintRequest{Kind: kindGCP})
	require.NoError(t, err)
	require.NotEmpty(t, m.ServiceAccountEmail)

	st, err := ms[sourceStatic].Mint(ctx, &v1alpha1.Credential{}, map[string][]byte{"k": []byte("v")}, MintRequest{Kind: kindStatic})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"k": "v"}, st.Values)
	require.True(t, st.Expiry.IsZero())

	// Two fakes (two broker replicas) never hand out the same serial.
	other := FakeMinters(2*time.Minute, func() time.Time { return now })
	m, err = other[sourceAWSKeys].Mint(ctx, awsCred, nil, MintRequest{Kind: kindAWS})
	require.NoError(t, err)
	serial, _ = parseFake(t, m.SessionToken)
	require.False(t, seen[serial], "serial %s of another fake", serial)
}
