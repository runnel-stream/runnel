package v1alpha1_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/test/envtest"
)

// newNotifier is a Notifier posting JSON to the URL in the Secret "hook".
func newNotifier(name string) *v1.Notifier {
	return &v1.Notifier{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1.NotifierSpec{
			Format:    v1.NotifierFormatJSON,
			SecretRef: v1.NotifierSecretRef{Name: "hook"},
		},
	}
}

// rawNotifier is a Notifier with spec as given, sent without the typed
// client's zero values.
func rawNotifier(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": v1.GroupVersion.String(), "kind": "Notifier",
		"metadata": map[string]any{"name": name, "namespace": ns},
		"spec":     spec,
	}}
}

// TestNotifierDefaults: a Notifier with only format and secretRef.name
// reads back with every default of the spec filled in.
func TestNotifierDefaults(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	require.NoError(t, c.Create(ctx, rawNotifier("defaults", map[string]any{
		"format": "json", "secretRef": map[string]any{"name": "hook"},
	})))

	var got v1.Notifier
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: ns, Name: "defaults"}, &got))
	require.Equal(t, []v1.NotifierEvent{v1.NotifierEventFailed}, got.Spec.Events)
	require.Equal(t, "url", got.Spec.SecretRef.URLKey)
	require.Empty(t, got.Spec.SecretRef.SigningKey)
	require.Empty(t, got.Spec.Pipelines)
	require.False(t, got.Spec.Suspend)
	require.Equal(t, v1.NotifierFormatJSON, got.Spec.Format)
}

// TestNotifierRequired: format is slack or json and required, the Secret
// is named, events is one or both of failed and succeeded.
func TestNotifierRequired(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	requireRefused(t, c.Create(ctx, rawNotifier("no-format", map[string]any{
		"secretRef": map[string]any{"name": "hook"},
	})), "spec.format", "no format")

	email := newNotifier("email")
	email.Spec.Format = "email"
	requireRefused(t, c.Create(ctx, email), "spec.format", "format email")

	noSecret := newNotifier("no-secret")
	noSecret.Spec.SecretRef.Name = ""
	requireRefused(t, c.Create(ctx, noSecret), "spec.secretRef.name", "empty secretRef.name")

	requireRefused(t, c.Create(ctx, rawNotifier("no-events", map[string]any{
		"format": "json", "secretRef": map[string]any{"name": "hook"}, "events": []any{},
	})), "spec.events", "events []")

	cancelled := newNotifier("cancelled")
	cancelled.Spec.Events = []v1.NotifierEvent{"cancelled"}
	requireRefused(t, c.Create(ctx, cancelled), "spec.events", "events [cancelled]")

	both := newNotifier("both")
	both.Spec.Events = []v1.NotifierEvent{v1.NotifierEventFailed, v1.NotifierEventSucceeded}
	both.Spec.Pipelines = []string{"ingest", "report"}
	require.NoError(t, c.Create(ctx, both))
}

// TestNotifierSigningKeyJSONOnly: a signing key signs JSON bodies; Slack
// has no use for one.
func TestNotifierSigningKeyJSONOnly(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	slack := newNotifier("slack-signed")
	slack.Spec.Format = v1.NotifierFormatSlack
	slack.Spec.SecretRef.SigningKey = "key"
	requireRefused(t, c.Create(ctx, slack), "secretRef.signingKey is for format json only", "slack with signingKey")

	plain := newNotifier("slack-plain")
	plain.Spec.Format = v1.NotifierFormatSlack
	require.NoError(t, c.Create(ctx, plain))

	signed := newNotifier("json-signed")
	signed.Spec.SecretRef.SigningKey = "key"
	require.NoError(t, c.Create(ctx, signed))
}

// TestNotifierNameBounded: a Notifier's name is a DNS label of at most 63
// characters, as a Schedule's.
func TestNotifierNameBounded(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	require.NoError(t, c.Create(ctx, newNotifier(strings.Repeat("n", 63))))
	requireRefused(t, c.Create(ctx, newNotifier(strings.Repeat("n", 64))), "DNS label", "64 characters")
	requireRefused(t, c.Create(ctx, newNotifier("a.b")), "DNS label", "a.b")
}

// TestRunNotificationsStatus: a Run's status keeps the Notifiers that
// serve it, at most 32, each in one of the four states.
func TestRunNotificationsStatus(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	run := newRun("notified")
	require.NoError(t, c.Create(ctx, run))
	next := metav1.Now()
	run.Status.Phase = v1.RunFailed
	run.Status.Notifications = []v1.RunNotification{
		{Notifier: "ops", NotifierUID: types.UID("u-1"), Event: "failed", State: v1.NotificationPending,
			Tries: 1, NextTryTime: &next, HTTPStatus: 503, Message: "hooks.example.com answered 503"},
		{Notifier: "team", NotifierUID: types.UID("u-2"), Event: "failed", State: v1.NotificationDelivered, HTTPStatus: 204},
	}
	require.NoError(t, c.Status().Update(ctx, run))

	var got v1.Run
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(run), &got))
	require.Len(t, got.Status.Notifications, 2)
	byName := map[string]v1.RunNotification{}
	for _, n := range got.Status.Notifications {
		byName[n.Notifier] = n
	}
	require.Equal(t, v1.NotificationPending, byName["ops"].State)
	require.Equal(t, int32(1), byName["ops"].Tries)
	require.NotNil(t, byName["ops"].NextTryTime)
	require.Equal(t, types.UID("u-1"), byName["ops"].NotifierUID)
	require.Equal(t, int32(503), byName["ops"].HTTPStatus)
	require.Equal(t, v1.NotificationDelivered, byName["team"].State)

	many := got.DeepCopy()
	many.Status.Notifications = nil
	for i := range 33 {
		many.Status.Notifications = append(many.Status.Notifications, v1.RunNotification{
			Notifier: fmt.Sprintf("n%d", i), NotifierUID: types.UID(fmt.Sprintf("u%d", i)), Event: "failed", State: v1.NotificationPending})
	}
	requireRefused(t, c.Status().Update(ctx, many), "status.notifications", "33 notifications")

	sent := got.DeepCopy()
	sent.Status.Notifications[0].State = "Sent"
	requireRefused(t, c.Status().Update(ctx, sent), "status.notifications", "state Sent")
}

// TestNotifierTestBounded: a test result's token is at most 64 characters
// and its message at most 256.
func TestNotifierTestBounded(t *testing.T) {
	_, c := envtest.Start(t)
	ctx := context.Background()

	n := newNotifier("tested")
	require.NoError(t, c.Create(ctx, n))
	n.Status.LastTest = &v1.NotifierTest{Token: strings.Repeat("t", 64), Time: metav1.Now(), Message: strings.Repeat("m", 256)}
	require.NoError(t, c.Status().Update(ctx, n))

	long := n.DeepCopy()
	long.Status.LastTest.Token = strings.Repeat("t", 65)
	requireRefused(t, c.Status().Update(ctx, long), "status.lastTest.token", "65-character token")

	long = n.DeepCopy()
	long.Status.LastTest.Message = strings.Repeat("m", 257)
	requireRefused(t, c.Status().Update(ctx, long), "status.lastTest.message", "257-character message")
}
