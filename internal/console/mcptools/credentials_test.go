package mcptools

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

func TestListCredentialsTool(t *testing.T) {
	e := start(t)
	ctx := t.Context()
	require.NoError(t, e.c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: names.CredentialsNamespace}}))
	require.NoError(t, e.c.Create(ctx, &v1alpha1.Credential{ObjectMeta: metav1.ObjectMeta{Name: "aws-prod"},
		Spec: v1alpha1.CredentialSpec{Kind: "aws", Source: v1alpha1.CredentialSource{Type: "aws-keys"},
			Projects: []string{"cinelabs"}, DefaultFor: []string{"cinelabs"}, SecretName: "cred-aws-prod"}}))
	require.NoError(t, e.c.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: names.CredentialsNamespace, Name: "cred-aws-prod"},
		StringData: map[string]string{"accessKeyId": "AKIAEXAMPLE", "secretAccessKey": "topsecretvalue"}}))
	cs := e.session()

	res := call(t, cs, "list_credentials", map[string]any{})
	require.NotContains(t, text(t, res), "topsecretvalue")
	require.NotContains(t, text(t, res), "AKIAEXAMPLE")
	out := decodeOK[map[string]any](t, res)
	require.Equal(t, false, out["truncated"])
	list := out["credentials"].([]any)
	require.Len(t, list, 1)
	c := list[0].(map[string]any)
	require.Equal(t, "aws-prod", c["name"])
	require.Equal(t, "aws", c["kind"])
	require.Equal(t, []any{"cinelabs"}, c["projects"])
	require.Equal(t, []any{"cinelabs"}, c["defaultFor"])
	require.Contains(t, c, "status")
	require.Equal(t, "plain keys: sessions cannot be narrowed to the node's permissions", c["warning"])
}

// No tool takes material: no input schema, however deep, has a property
// for values, material or a secret; and no tool writes or deletes a
// Credential.
func TestNoToolTakesMaterial(t *testing.T) {
	e := start(t)
	res, err := e.session().ListTools(t.Context(), nil)
	require.NoError(t, err)
	var walk func(tool, at string, v any)
	walk = func(tool, at string, v any) {
		switch v := v.(type) {
		case map[string]any:
			if props, ok := v["properties"].(map[string]any); ok {
				for p := range props {
					lp := strings.ToLower(p)
					for _, bad := range []string{"material", "values", "secret", "password", "key.json", "accesskey"} {
						require.NotContains(t, lp, bad, "tool %s: property %s%s", tool, at, p)
					}
				}
			}
			for k, sub := range v {
				walk(tool, at+k+".", sub)
			}
		case []any:
			for _, sub := range v {
				walk(tool, at, sub)
			}
		}
	}
	for _, tl := range res.Tools {
		b, err := json.Marshal(tl.InputSchema)
		require.NoError(t, err)
		var s any
		require.NoError(t, json.Unmarshal(b, &s))
		walk(tl.Name, "", s)
		n := strings.ToLower(tl.Name)
		require.False(t, strings.Contains(n, "credential") && n != "list_credentials", "tool %s", tl.Name)
	}
}

func TestApplyPipelineNamesCredentials(t *testing.T) {
	e := start(t)
	res, err := e.session().ListTools(t.Context(), nil)
	require.NoError(t, err)
	for _, tl := range res.Tools {
		if tl.Name == "apply_pipeline" {
			for _, part := range []string{"needs", "credentials", "list_credentials", `"credentials":{"aws":`, "permissions", "scopes"} {
				require.Contains(t, tl.Description, part)
			}
			return
		}
	}
	t.Fatal("no apply_pipeline")
}
