// Package kube connects the coordinator to Kubernetes: it identifies node
// pods by their service-account tokens and reads run topologies from Run
// objects.
package kube

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/names"
)

// Kubernetes' own names: the user-info extras a bound service-account token
// carries, and the user-name prefix of service accounts.
const (
	extraPodName = "authentication.kubernetes.io/pod-name"
	extraPodUID  = "authentication.kubernetes.io/pod-uid"
	saPrefix     = "system:serviceaccount:"
)

// runKind is the kind of a Run object.
var runKind = reflect.TypeFor[v1.Run]().Name()

// notAuthenticated is a token the TokenReview did not authenticate, for
// whatever reason the review gives.
type notAuthenticated struct{ reason string }

func (e *notAuthenticated) Error() string { return "kube: token not authenticated: " + e.reason }

// review runs a TokenReview of token for audience and returns the user it
// authenticates. A failed API call wraps coord.ErrUnavailable; a token the
// review does not authenticate (including an error the review reports) is
// a *notAuthenticated; any other refusal is a plain error.
func review(ctx context.Context, c client.Client, audience, token string) (authenticationv1.UserInfo, error) {
	if token == "" {
		return authenticationv1.UserInfo{}, errors.New("kube: empty token")
	}
	tr := &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{
		Token:     token,
		Audiences: []string{audience},
	}}
	if err := c.Create(ctx, tr); err != nil {
		return authenticationv1.UserInfo{}, fmt.Errorf("kube: token review: %v: %w", err, coord.ErrUnavailable)
	}
	if !tr.Status.Authenticated {
		msg := tr.Status.Error
		if msg == "" {
			msg = "not authenticated"
		}
		return authenticationv1.UserInfo{}, &notAuthenticated{reason: msg}
	}
	if !slices.Contains(tr.Status.Audiences, audience) {
		return authenticationv1.UserInfo{}, fmt.Errorf("kube: token refused: not valid for audience %q", audience)
	}
	return tr.Status.User, nil
}

// NewAuthenticator identifies node pods by their projected service-account
// tokens, which must be valid for audience and bound to a pod.
func NewAuthenticator(c client.Client, audience string) coord.Authenticator {
	return &podAuth{c: c, audience: audience}
}

type podAuth struct {
	c        client.Client
	audience string
}

// Authenticate identifies the pod token is bound to. A token the review does
// not authenticate is temporary (it wraps coord.ErrUnavailable): a token can
// stop authenticating for a while, for example a projected token that
// expired during a control-plane outage, which the kubelet replaces within a
// minute, and a shim that took that as fatal would fail its run for good
// (R30). A pod that never authenticates is ended by the shim's connect
// deadline. What is refused after a successful review (not bound to a pod,
// another UID, wrong labels or owner, a controller that is not a Run of the
// pod's namespace, a bad attempt) is a plain refusal.
func (a *podAuth) Authenticate(ctx context.Context, token string) (coord.Identity, error) {
	user, err := review(ctx, a.c, a.audience, token)
	var na *notAuthenticated
	if errors.As(err, &na) {
		return coord.Identity{}, fmt.Errorf("%w: %w", err, coord.ErrUnavailable)
	}
	if err != nil {
		return coord.Identity{}, err
	}
	namespace, _, ok := splitServiceAccount(user.Username)
	if !ok {
		return coord.Identity{}, fmt.Errorf("kube: token refused: %q is not a service account", user.Username)
	}
	podName, podUID := single(user.Extra[extraPodName]), single(user.Extra[extraPodUID])
	if podName == "" || podUID == "" {
		return coord.Identity{}, errors.New("kube: token refused: not bound to a pod")
	}

	// The API server has just vouched for the pod, so a pod that cannot be
	// found is a reader lagging behind (or a pod deleted this instant), not
	// a forgery: it is retried, never refused.
	var pod corev1.Pod
	if err := a.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: podName}, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return coord.Identity{}, fmt.Errorf("kube: pod %s/%s not found after its token was accepted: %w", namespace, podName, coord.ErrUnavailable)
		}
		return coord.Identity{}, fmt.Errorf("kube: get pod %s/%s: %v: %w", namespace, podName, err, coord.ErrUnavailable)
	}
	id, owner, err := podIdentity(&pod, podUID)
	if err != nil {
		return coord.Identity{}, err
	}
	// The controller must be a Run of the pod's own namespace, where owner
	// references point: a pod in one namespace that names a run of another
	// is refused here, not left to a topology lookup that would answer
	// "unavailable" and have it retried. The operator creates node pods
	// only for a Run it has read, so a Run that cannot be found is gone (or
	// never was), not lagging behind.
	var run v1.Run
	if err := a.c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: owner.Name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			return coord.Identity{}, fmt.Errorf("kube: pod %s/%s: controlled by run %s, which does not exist in its namespace", namespace, podName, owner.Name)
		}
		return coord.Identity{}, fmt.Errorf("kube: get run %s/%s: %v: %w", namespace, owner.Name, err, coord.ErrUnavailable)
	}
	if run.UID != owner.UID {
		return coord.Identity{}, fmt.Errorf("kube: pod %s/%s: controlled by run %s with UID %s, the run of that name has UID %s", namespace, podName, owner.Name, owner.UID, run.UID)
	}
	// This read is the only one of the Run at every HELLO (the topology
	// is read from a cache, and only when the run is first loaded). The
	// operator stores the terminal phase before it releases the run at the
	// coordinator, so a pod that says HELLO after the release is refused
	// here, whatever the coordinator's cache shows.
	id.RunEnded = run.Status.Phase.Terminal()
	return id, nil
}

// podIdentity checks pod against the UID its token is bound to and reads its
// identity, with the controller reference it checked (never nil without an
// error). The namespace is the pod's own, never a label. The replica slot is
// -1 for a pod without the replica label.
func podIdentity(pod *corev1.Pod, wantUID string) (coord.Identity, *metav1.OwnerReference, error) {
	refuse := func(format string, args ...any) (coord.Identity, *metav1.OwnerReference, error) {
		return coord.Identity{}, nil, fmt.Errorf("kube: pod %s/%s: %s", pod.Namespace, pod.Name, fmt.Sprintf(format, args...))
	}
	if string(pod.UID) != wantUID {
		return refuse("UID %s, token is bound to %s", pod.UID, wantUID)
	}
	runUID, node, attemptLabel := pod.Labels[names.LabelRunUID], pod.Labels[names.LabelNode], pod.Labels[names.LabelAttempt]
	if runUID == "" || node == "" {
		return refuse("labels %s and %s are required", names.LabelRunUID, names.LabelNode)
	}
	attempt, err := strconv.Atoi(attemptLabel)
	if err != nil || attempt < 1 {
		return refuse("label %s=%q is not an attempt number", names.LabelAttempt, attemptLabel)
	}
	slot := -1
	if label, ok := pod.Labels[names.LabelReplica]; ok {
		if slot, ok = replicaSlot(label); !ok {
			return refuse("label %s=%q is not a replica slot", names.LabelReplica, label)
		}
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil || !isRun(owner) {
		return refuse("not controlled by a %s", runKind)
	}
	if string(owner.UID) != runUID {
		return refuse("controlled by run %s, labelled with run %s", owner.UID, runUID)
	}
	return coord.Identity{Namespace: pod.Namespace, RunUID: runUID, Node: node, Attempt: attempt, Slot: slot}, owner, nil
}

// PodIdentity is the identity the coordinator reads from pod once its token
// is bound to pod's UID: the checks of Authenticate on the pod's labels and
// controller, without the token review and the lookup of the Run. The
// operator's tests use it to prove that the pods it builds pass.
func PodIdentity(pod *corev1.Pod) (coord.Identity, error) {
	id, _, err := podIdentity(pod, string(pod.UID))
	return id, err
}

// maxSlot bounds the replica label a pod may carry; whether a slot fits its
// node's maxReplicas is the coordinator's check.
const maxSlot = 1_000_000

// replicaSlot reads a replica label: a decimal number from 0 to maxSlot in
// canonical form (no sign, no leading zero, no space).
func replicaSlot(label string) (int, bool) {
	if label == "" || len(label) > len(strconv.Itoa(maxSlot)) || (label[0] == '0' && len(label) > 1) {
		return 0, false
	}
	n := 0
	for _, c := range []byte(label) {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, n <= maxSlot
}

func isRun(ref *metav1.OwnerReference) bool {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	return err == nil && gv.Group == names.APIGroup && ref.Kind == runKind
}

// NewCallerCheck authorises coordinator API callers: the token must be valid for
// audience and belong to exactly user (system:serviceaccount:<ns>:<name>).
// Any refusal, a token the review does not authenticate included, is plain
// (401): the operator retries its calls whatever the answer.
func NewCallerCheck(c client.Client, audience, user string) func(ctx context.Context, token string) error {
	return func(ctx context.Context, token string) error {
		got, err := review(ctx, c, audience, token)
		if err != nil {
			return err
		}
		if got.Username != user {
			return fmt.Errorf("kube: caller %q is not allowed", got.Username)
		}
		return nil
	}
}

// NewCallerIdentity identifies coordinator API callers: the user
// (system:serviceaccount:<ns>:<name> for a service account) of a token
// valid for audience. A token the review does not authenticate is a plain
// error; a review that fails wraps coord.ErrUnavailable. Which user may
// call what is the caller's decision (the history routes).
func NewCallerIdentity(c client.Client, audience string) func(ctx context.Context, token string) (string, error) {
	return func(ctx context.Context, token string) (string, error) {
		got, err := review(ctx, c, audience, token)
		if err != nil {
			return "", err
		}
		return got.Username, nil
	}
}

// splitServiceAccount splits system:serviceaccount:<ns>:<name>.
func splitServiceAccount(user string) (namespace, name string, ok bool) {
	rest, ok := strings.CutPrefix(user, saPrefix)
	if !ok {
		return "", "", false
	}
	namespace, name, ok = strings.Cut(rest, ":")
	if !ok || namespace == "" || name == "" || strings.Contains(name, ":") {
		return "", "", false
	}
	return namespace, name, true
}

// single returns the only value of an extra, or "" when there is not
// exactly one.
func single(values authenticationv1.ExtraValue) string {
	if len(values) != 1 {
		return ""
	}
	return values[0]
}
