// Package credential is what the console's API (internal/console/api) and
// `runnel credential` (internal/credcli) share to manage Credentials: the
// Secret a Credential's long-lived material is written to, the keys each
// source takes, the write itself, and the live Runs that keep a
// Credential from being deleted.
//
// The material is written and never read: whoever writes it holds create,
// update and delete on Secrets in names.CredentialsNamespace, and no get
// or list (deploy/base/credentials-namespace.yaml). A write is a create
// and, when the Secret exists, an unconditional replace of it. No error
// here quotes a value: they name keys only.
package credential

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// Source types (spec.source.type).
const (
	SourceGCPKey         = "gcp-key"
	SourceGCPImpersonate = "gcp-impersonate"
	SourceAWSKeys        = "aws-keys"
	SourceAWSAssumeRole  = "aws-assume-role"
	SourceStatic         = "static"
)

// Material keys of the sources, as the broker reads them.
const (
	KeyGCP             = "key.json"
	KeyAccessKeyID     = "accessKeyId"
	KeySecretAccessKey = "secretAccessKey"
)

// MaxStaticBytes bounds the values of a static credential, together: they
// are copied into every pod of a node that uses it.
const MaxStaticBytes = 512 << 10

// AWSKeysWarning is shown with an aws-keys Credential: the broker turns
// plain keys into unscoped session tokens.
const AWSKeysWarning = "plain keys: sessions cannot be narrowed to the node's permissions"

// maxRunsNamed is how many Runs an InUseError names.
const maxRunsNamed = 10

// SecretName is the Secret, in names.CredentialsNamespace, that holds the
// material of the Credential name.
func SecretName(name string) string { return names.CredentialSecretPrefix + name }

// NeedsMaterial reports whether a Credential of sourceType needs material
// (and so a spec.secretName) before the broker can mint from it;
// gcp-impersonate may use the broker's own identity instead.
func NeedsMaterial(sourceType string) bool { return sourceType != SourceGCPImpersonate }

// Warning is what the console shows with c, or "".
func Warning(c *v1alpha1.Credential) string {
	if c.Spec.Source.Type == SourceAWSKeys {
		return AWSKeysWarning
	}
	return ""
}

// keyList is keys sorted, quoted and joined, for a message.
func keyList(keys []string) string {
	keys = slices.Clone(keys)
	slices.Sort(keys)
	q := make([]string, len(keys))
	for i, k := range keys {
		q[i] = fmt.Sprintf("%q", k)
	}
	return strings.Join(q, ", ")
}

// exactly checks that values has the keys want, each non-empty, and no
// other.
func exactly(sourceType string, values map[string][]byte, want ...string) error {
	var extra []string
	for k := range values {
		if !slices.Contains(want, k) {
			extra = append(extra, k)
		}
	}
	if len(extra) > 0 {
		return fmt.Errorf("source %s takes the keys %s only, not %s", sourceType, keyList(want), keyList(extra))
	}
	for _, k := range want {
		if len(values[k]) == 0 {
			return fmt.Errorf("source %s needs the keys %s: %q is missing or empty", sourceType, keyList(want), k)
		}
	}
	return nil
}

// serviceAccountKey checks that b is a Google service-account key file.
// Its error never quotes it.
func serviceAccountKey(b []byte) error {
	var k struct {
		Type        string `json:"type"`
		ClientEmail string `json:"client_email"`
	}
	if json.Unmarshal(b, &k) != nil || k.Type != "service_account" || k.ClientEmail == "" {
		return errors.New(KeyGCP + " is not a service-account key file (a JSON object with type service_account and client_email, as Google Cloud downloads it)")
	}
	return nil
}

// CheckMaterial checks values as the material of a Credential of
// sourceType: gcp-key exactly key.json, a service-account key file;
// gcp-impersonate key.json or nothing (the broker's own identity);
// aws-keys and aws-assume-role exactly accessKeyId and secretAccessKey;
// static one or more keys, each a valid Secret key, MaxStaticBytes in all.
// The error names keys, never values.
func CheckMaterial(sourceType string, values map[string][]byte) error {
	switch sourceType {
	case SourceGCPKey:
		if err := exactly(sourceType, values, KeyGCP); err != nil {
			return err
		}
		return serviceAccountKey(values[KeyGCP])
	case SourceGCPImpersonate:
		if len(values) == 0 {
			return nil
		}
		if err := exactly(sourceType, values, KeyGCP); err != nil {
			return fmt.Errorf("%w (or none, to use the broker's own identity)", err)
		}
		return serviceAccountKey(values[KeyGCP])
	case SourceAWSKeys, SourceAWSAssumeRole:
		return exactly(sourceType, values, KeyAccessKeyID, KeySecretAccessKey)
	case SourceStatic:
		if len(values) == 0 {
			return errors.New("source static needs at least one key")
		}
		total := 0
		for _, k := range slices.Sorted(maps.Keys(values)) {
			if errs := validation.IsConfigMapKey(k); len(errs) > 0 {
				return fmt.Errorf("key %q is not a valid Secret key: %s", k, strings.Join(errs, "; "))
			}
			total += len(values[k])
		}
		if total > MaxStaticBytes {
			return fmt.Errorf("the values of a static credential are %d bytes in all, over the limit of %d (512 KiB)", total, MaxStaticBytes)
		}
		return nil
	}
	return fmt.Errorf("unknown source type %q", sourceType)
}

// NewSecret is the Secret holding values as the material of cred. It is
// owned by cred (controller, without blockOwnerDeletion, which would need
// a right on Credentials' finalizers), so the garbage collector removes it
// on any delete of cred, and the broker mints only from material whose
// owner is the Credential it reads (not a leftover of an earlier one of
// the same name).
func NewSecret(cred *v1alpha1.Credential, values map[string][]byte) *corev1.Secret {
	t := true
	f := false
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: names.CredentialsNamespace, Name: SecretName(cred.Name),
			Labels: map[string]string{names.LabelCredential: cred.Name, names.LabelPartOf: names.Product},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Credential",
				Name: cred.Name, UID: cred.UID, Controller: &t, BlockOwnerDeletion: &f}}},
		Type: corev1.SecretTypeOpaque,
		Data: values,
	}
}

// WriteSecret creates s or, when it exists, replaces it whole, without
// reading it: an update with no resourceVersion.
func WriteSecret(ctx context.Context, c client.Writer, s *corev1.Secret) error {
	err := c.Create(ctx, s.DeepCopy())
	if apierrors.IsAlreadyExists(err) {
		err = c.Update(ctx, s.DeepCopy())
	}
	return err
}

// DeleteSecret deletes the material of the Credential name; a missing one
// is no error.
func DeleteSecret(ctx context.Context, c client.Writer, name string) error {
	err := c.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: names.CredentialsNamespace, Name: SecretName(name)}})
	return client.IgnoreNotFound(err)
}

// InUseError says live Runs froze the Credential: it is not deleted.
type InUseError struct {
	Credential string
	Runs       []string // namespace/name, sorted
}

// Named are the first of Runs an answer names.
func (e *InUseError) Named() []string { return e.Runs[:min(len(e.Runs), maxRunsNamed)] }

func (e *InUseError) Error() string {
	named := e.Named()
	more := ""
	if n := len(e.Runs) - len(named); n > 0 {
		more = fmt.Sprintf(" and %d more", n)
	}
	return fmt.Sprintf("credential %s is in use by live Runs (%s%s): wait for them to end or stop them, then delete it",
		e.Credential, strings.Join(named, ", "), more)
}

// LiveUsers are the Runs, as namespace/name sorted, that have not ended
// and whose node froze the Credential name.
func LiveUsers(ctx context.Context, r client.Reader, name string) ([]string, error) {
	var runs v1alpha1.RunList
	if err := r.List(ctx, &runs); err != nil {
		return nil, err
	}
	var out []string
	for _, run := range runs.Items {
		if run.Status.Phase.Terminal() {
			continue
		}
		if slices.ContainsFunc(run.Status.Resolved, func(n v1alpha1.ResolvedNode) bool {
			return slices.ContainsFunc(n.Credentials, func(c v1alpha1.ResolvedCredential) bool { return c.Credential == name })
		}) {
			out = append(out, run.Namespace+"/"+run.Name)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Delete deletes the Credential cred and its material, unless a live Run
// froze it (an *InUseError). The material goes first, so a failure leaves
// the Credential to delete again rather than material without one; the
// Credential's delete holds its UID as the precondition.
func Delete(ctx context.Context, c client.Client, r client.Reader, cred *v1alpha1.Credential) error {
	users, err := LiveUsers(ctx, r, cred.Name)
	if err != nil {
		return err
	}
	if len(users) > 0 {
		return &InUseError{Credential: cred.Name, Runs: users}
	}
	if err := DeleteSecret(ctx, c, cred.Name); err != nil {
		return fmt.Errorf("delete the material of credential %s (Secret %s/%s); the credential is kept, delete it again: %w",
			cred.Name, names.CredentialsNamespace, SecretName(cred.Name), err)
	}
	return c.Delete(ctx, cred, client.Preconditions{UID: &cred.UID})
}
