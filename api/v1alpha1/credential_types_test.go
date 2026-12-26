package v1alpha1_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

// TestCredentialValidation: a Credential is cluster-scoped and named by a
// DNS label; its source type belongs to its kind, and defaultFor names only
// projects it is granted to. A Pipeline node names at most one credential
// per known kind and declares needs in the descriptor's shape.
func TestCredentialValidation(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	cred := func(name string, spec v1.CredentialSpec) *v1.Credential {
		return &v1.Credential{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
	}

	gcp := cred("gcp-prod", v1.CredentialSpec{
		Kind:       "gcp",
		Source:     v1.CredentialSource{Type: "gcp-key"},
		Projects:   []string{"cinelabs", "other"},
		DefaultFor: []string{"cinelabs"},
		SecretName: "gcp-prod",
	})
	require.NoError(t, c.Create(ctx, gcp))
	var got v1.Credential
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(gcp), &got))
	require.Empty(t, got.Namespace)
	require.Equal(t, []string{"cinelabs"}, got.Spec.DefaultFor)

	// The status is a subresource.
	now := metav1.Now()
	got.Status = v1.CredentialStatus{LastMint: &now, LastFailure: "sts: denied", LastFailureTime: &now}
	require.NoError(t, c.Status().Update(ctx, &got))

	require.NoError(t, c.Create(ctx, cred("aws-role", v1.CredentialSpec{
		Kind: "aws",
		Source: v1.CredentialSource{Type: "aws-assume-role", RoleARN: "arn:aws:iam::123456789012:role/reader",
			ExternalID: "ext", Region: "eu-west-1"},
		Projects:   []string{"cinelabs"},
		SecretName: "aws-role",
	})))
	require.NoError(t, c.Create(ctx, cred("gcp-imp", v1.CredentialSpec{
		Kind:   "gcp",
		Source: v1.CredentialSource{Type: "gcp-impersonate", ServiceAccount: "reader@p.iam.gserviceaccount.com"},
	})), "impersonation may use the broker's own identity: no Secret")
	require.NoError(t, c.Create(ctx, cred("api-key", v1.CredentialSpec{
		Kind: "static", Source: v1.CredentialSource{Type: "static"}, SecretName: "api-key",
	})))

	refused := func(c2 *v1.Credential, want string) {
		t.Helper()
		err := c.Create(ctx, c2)
		require.Error(t, err, c2.Name)
		require.Contains(t, err.Error(), want, c2.Name)
	}
	refused(cred("mismatch", v1.CredentialSpec{Kind: "gcp", Source: v1.CredentialSource{Type: "aws-keys"}, SecretName: "s"}),
		"source.type must match kind")
	refused(cred("mismatch2", v1.CredentialSpec{Kind: "static", Source: v1.CredentialSource{Type: "gcp-key"}, SecretName: "s"}),
		"source.type must match kind")
	refused(cred("nodefault", v1.CredentialSpec{Kind: "gcp", Source: v1.CredentialSource{Type: "gcp-key"}, SecretName: "s",
		Projects: []string{"a"}, DefaultFor: []string{"x"}}), "defaultFor")
	refused(cred("noprojects", v1.CredentialSpec{Kind: "gcp", Source: v1.CredentialSource{Type: "gcp-key"}, SecretName: "s",
		DefaultFor: []string{"x"}}), "defaultFor")
	refused(cred("badkind", v1.CredentialSpec{Kind: "azure", Source: v1.CredentialSource{Type: "static"}, SecretName: "s"}), "kind")
	refused(cred("norole", v1.CredentialSpec{Kind: "aws", Source: v1.CredentialSource{Type: "aws-assume-role"}, SecretName: "s"}),
		"roleARN")
	refused(cred("nosa", v1.CredentialSpec{Kind: "gcp", Source: v1.CredentialSource{Type: "gcp-impersonate"}}), "serviceAccount")
	refused(cred("nosecret", v1.CredentialSpec{Kind: "aws", Source: v1.CredentialSource{Type: "aws-keys"}}), "secretName")
	refused(cred("a.b", v1.CredentialSpec{Kind: "static", Source: v1.CredentialSource{Type: "static"}, SecretName: "s"}), "DNS label")

	// Granting the default to a project needs the grant too, on update.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(gcp), &got))
	got.Spec.Projects = []string{"other"}
	err := c.Update(ctx, &got)
	require.Error(t, err)
	require.Contains(t, err.Error(), "defaultFor")

	pl := func(name string, node v1.Node) *v1.Pipeline {
		node.ID = "n"
		node.Image = "x:1"
		return &v1.Pipeline{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       v1.PipelineSpec{Nodes: []v1.Node{node}},
		}
	}
	require.NoError(t, c.Create(ctx, pl("creds", v1.Node{
		Credentials: map[string]v1.CredentialName{"gcp": "gcp-prod", "aws": "aws-role"},
		Needs: []v1.NodeNeed{
			{Kind: "aws", Permissions: &v1.AWSPermissions{Actions: []string{"s3:GetObject"}, Resources: []string{"arn:aws:s3:::b/*"}}},
			{Kind: "gcp", Name: "BigQuery", Scopes: []string{"https://www.googleapis.com/auth/bigquery"}},
			{Kind: "static", Optional: true},
		},
	})))
	var gotPl v1.Pipeline
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "creds"}, &gotPl))
	require.Equal(t, v1.CredentialName("gcp-prod"), gotPl.Spec.Nodes[0].Credentials["gcp"])
	require.Len(t, gotPl.Spec.Nodes[0].Needs, 3)
	require.Equal(t, []string{"s3:GetObject"}, gotPl.Spec.Nodes[0].Needs[0].Permissions.Actions)

	// An empty name (no Credential, not even the default) is kept.
	require.NoError(t, c.Create(ctx, pl("none", v1.Node{Credentials: map[string]v1.CredentialName{"gcp": ""}})))
	var none v1.Pipeline
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "none"}, &none))
	require.Equal(t, map[string]v1.CredentialName{"gcp": ""}, none.Spec.Nodes[0].Credentials)

	refusedPl := func(name string, node v1.Node, want string) {
		t.Helper()
		err := c.Create(ctx, pl(name, node))
		require.Error(t, err, name)
		require.Contains(t, err.Error(), want, name)
	}
	refusedPl("badkey", v1.Node{Credentials: map[string]v1.CredentialName{"azure": "x"}}, "credentials")
	refusedPl("badname", v1.Node{Credentials: map[string]v1.CredentialName{"gcp": "Not_A_Label"}}, "credentials")
	for i, bad := range []v1.CredentialName{" ", "\n", "gcp-prod\n", " gcp-prod", "-"} {
		refusedPl(fmt.Sprintf("badname%d", i), v1.Node{Credentials: map[string]v1.CredentialName{"gcp": bad}}, "credentials")
	}
	refusedPl("badneed", v1.Node{Needs: []v1.NodeNeed{{Kind: "azure"}}}, "kind")
	refusedPl("scopes", v1.Node{Needs: []v1.NodeNeed{{Kind: "aws", Scopes: []string{"x"}}}}, "scopes")
	refusedPl("perms", v1.Node{Needs: []v1.NodeNeed{{Kind: "gcp", Permissions: &v1.AWSPermissions{Actions: []string{"x"}}}}},
		"permissions")
	refusedPl("dupneed", v1.Node{Needs: []v1.NodeNeed{{Kind: "gcp"}, {Kind: "gcp"}}}, "Duplicate")
}
