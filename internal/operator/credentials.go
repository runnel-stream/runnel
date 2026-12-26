package operator

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

// DefaultBrokerAddr is the broker's address as node pods reach it, the
// default of the operator's --broker-addr.
const DefaultBrokerAddr = "https://" + names.BrokerName + "." + names.SystemNamespace + ".svc:8443"

// DefaultPlaintextBrokerAddr is the default of --broker-addr with
// --tls=false, where the broker runs with --plaintext: node pods get no CA
// bundle to verify it with.
const DefaultPlaintextBrokerAddr = "http://" + names.BrokerName + "." + names.SystemNamespace + ".svc:8443"

// sourceAWSAssumeRole is the Credential source whose sessions are narrowed
// to the need's permissions: resolveCredentials never gives it to a need
// without them.
const sourceAWSAssumeRole = "aws-assume-role"

// namespaceProject is the project ns is an environment of: its
// LabelOwnerProject, which only the console sets. Empty: none, and then
// no credential is granted and none is a default.
func namespaceProject(ns *corev1.Namespace) string {
	return ns.Labels[names.LabelOwnerProject]
}

// resolveCredentials is node's choice of Credential for each kind it needs
// (pipeline.NodeNeeds), in the order of its needs: the one node.credentials names
// for the kind, else the one whose defaultFor lists project, else none for
// an optional need. Every choice must be of the need's kind and granted to
// project; an aws need on an aws-assume-role Credential must list
// permissions: an optional one without them is skipped when the Credential
// is only the project's default. A kind named with an empty name refuses the
// default: an optional need of it gets none, a required one fails, and no
// Credential is looked up; for a kind the node does not need it says
// nothing. The Pipeline's verdict and the Run's start
// both call it, so their messages match. The error is a *stepError:
// permanent is the verdict, transient a read to retry.
func resolveCredentials(ctx context.Context, c client.Reader, project string, node v1alpha1.Node, desc *pipeline.Descriptor) ([]v1alpha1.ResolvedCredential, error) {
	needs := pipeline.NodeNeeds(node, desc)
	for _, kind := range slices.Sorted(maps.Keys(node.Credentials)) {
		if node.Credentials[kind] == "" {
			continue
		}
		if !slices.ContainsFunc(needs, func(n pipeline.Need) bool { return n.Kind == kind }) {
			return nil, failed("node %q: names a %s credential but does not need one", node.ID, kind)
		}
	}
	if len(needs) == 0 {
		return nil, nil
	}
	var all *v1alpha1.CredentialList // listed once, for the first default looked up
	var out []v1alpha1.ResolvedCredential
	for _, need := range needs {
		name, named := node.Credentials[need.Kind]
		if named && name == "" {
			if need.Optional {
				continue
			}
			return nil, noCredential(node.ID, need.Kind, project)
		}
		var cred *v1alpha1.Credential
		if named {
			var got v1alpha1.Credential
			err := c.Get(ctx, types.NamespacedName{Name: string(name)}, &got)
			switch {
			case apierrors.IsNotFound(err):
				return nil, failed("node %q: credential %q does not exist", node.ID, name)
			case err != nil:
				return nil, waiting(err, "waiting to read credential %q of node %q", name, node.ID)
			}
			if got.Spec.Kind != need.Kind {
				return nil, failed("node %q: credential %q is a %s credential, not %s", node.ID, name, got.Spec.Kind, need.Kind)
			}
			if project == "" || !slices.Contains(got.Spec.Projects, project) {
				return nil, failed("node %q: credential %q is not granted to project %q", node.ID, name, project)
			}
			cred = &got
		} else {
			if all == nil {
				all = &v1alpha1.CredentialList{}
				if err := c.List(ctx, all); err != nil {
					return nil, waiting(err, "waiting to list credentials")
				}
			}
			defaults := projectDefaults(all.Items, need.Kind, project)
			switch {
			case len(defaults) > 1:
				return nil, failed("node %q: credentials %s are %s the default %s credential for project %q: name one",
					node.ID, quotedList(defaults), bothOrAll(len(defaults)), need.Kind, project)
			case len(defaults) == 0 && need.Optional:
				continue
			case len(defaults) == 0:
				return nil, noCredential(node.ID, need.Kind, project)
			}
			cred = defaults[0]
		}
		if need.Kind == pipeline.NeedAWS && cred.Spec.Source.Type == sourceAWSAssumeRole &&
			(need.Permissions == nil || len(need.Permissions.Actions) == 0) {
			if need.Optional && !named {
				continue
			}
			return nil, failed("node %q: aws credential %q assumes a role: list the permissions the node needs", node.ID, cred.Name)
		}
		rc := v1alpha1.ResolvedCredential{Kind: need.Kind, Credential: cred.Name, Optional: need.Optional,
			Scopes: slices.Clone(need.Scopes)}
		if p := need.Permissions; p != nil {
			rc.Permissions = &v1alpha1.AWSPermissions{Actions: slices.Clone(p.Actions), Resources: slices.Clone(p.Resources)}
		}
		out = append(out, rc)
	}
	return out, nil
}

// noCredential fails a required need that gets no Credential.
func noCredential(node, kind, project string) *stepError {
	return failed("node %q: needs a %s credential: name one or set a default for project %q", node, kind, project)
}

// projectDefaults are the Credentials of kind that are a default of
// project (and granted to it), by name.
func projectDefaults(items []v1alpha1.Credential, kind, project string) []*v1alpha1.Credential {
	if project == "" {
		return nil
	}
	var out []*v1alpha1.Credential
	for i := range items {
		s := items[i].Spec
		if s.Kind == kind && slices.Contains(s.DefaultFor, project) && slices.Contains(s.Projects, project) {
			out = append(out, &items[i])
		}
	}
	slices.SortFunc(out, func(a, b *v1alpha1.Credential) int { return strings.Compare(a.Name, b.Name) })
	return out
}

// quotedList is "a" and "b", or "a", "b" and "c", of the names of creds.
func quotedList(creds []*v1alpha1.Credential) string {
	q := make([]string, len(creds))
	for i, c := range creds {
		q[i] = strconv.Quote(c.Name)
	}
	return strings.Join(q[:len(q)-1], ", ") + " and " + q[len(q)-1]
}

func bothOrAll(n int) string {
	if n == 2 {
		return "both"
	}
	return "all"
}

// hasCredentialNeeds reports whether a node of spec may need a credential:
// one with inline needs or credentials, or a rill node (its descriptor's
// needs).
func hasCredentialNeeds(spec v1alpha1.PipelineSpec) bool {
	return slices.ContainsFunc(spec.Nodes, func(n v1alpha1.Node) bool {
		return n.Rill != "" || len(n.Needs) > 0 || len(n.Credentials) > 0
	})
}

// credentialRef is one entry of the shim's EnvCredentials: a kind and the
// name of the Credential frozen for it, never a value.
type credentialRef struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// credentialsEnv is the JSON of EnvCredentials for creds.
func credentialsEnv(creds []v1alpha1.ResolvedCredential) string {
	refs := make([]credentialRef, len(creds))
	for i, c := range creds {
		refs[i] = credentialRef{Kind: c.Kind, Name: c.Credential}
	}
	b, err := json.Marshal(refs)
	if err != nil {
		panic(fmt.Sprintf("operator: credentials env: %v", err)) // strings only: cannot fail
	}
	return string(b)
}
