package broker

import (
	"context"
	"fmt"
	"slices"
	"strings"

	authv1 "k8s.io/api/authentication/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/internal/names"
)

// The extra claims a TokenReview returns for a token bound to a pod.
const (
	extraPodName = "authentication.kubernetes.io/pod-name"
	extraPodUID  = "authentication.kubernetes.io/pod-uid"
)

// saUserPrefix starts the username of a ServiceAccount token:
// system:serviceaccount:<namespace>:<name>.
const saUserPrefix = "system:serviceaccount:"

// TokenReviewer checks a bearer token with the API server, for the
// audience names.BrokerAudience.
type TokenReviewer interface {
	Review(ctx context.Context, token string) (authv1.TokenReviewStatus, error)
}

// NewTokenReviewer is a TokenReviewer that creates TokenReviews with c.
func NewTokenReviewer(c client.Client) TokenReviewer { return clientReviewer{c} }

type clientReviewer struct{ c client.Client }

func (r clientReviewer) Review(ctx context.Context, token string) (authv1.TokenReviewStatus, error) {
	tr := &authv1.TokenReview{Spec: authv1.TokenReviewSpec{Token: token, Audiences: []string{names.BrokerAudience}}}
	if err := r.c.Create(ctx, tr); err != nil {
		return authv1.TokenReviewStatus{}, err
	}
	return tr.Status, nil
}

// podIdentity is the pod a token is bound to.
type podIdentity struct {
	Namespace, Name, UID string
}

// errUnauthenticated is a token the broker does not accept; its text is
// for the audit line, the caller gets only that it was not accepted.
type errUnauthenticated struct{ reason string }

func (e errUnauthenticated) Error() string { return e.reason }

// authenticate is the pod token is bound to: an error errUnauthenticated
// when the token is not one of a pod for the broker's audience, another
// when the review could not be made.
func authenticate(ctx context.Context, r TokenReviewer, token string) (podIdentity, error) {
	if token == "" {
		return podIdentity{}, errUnauthenticated{"no bearer token"}
	}
	st, err := r.Review(ctx, token)
	if err != nil {
		return podIdentity{}, fmt.Errorf("reviewing the token: %w", err)
	}
	if !st.Authenticated {
		return podIdentity{}, errUnauthenticated{"token not authenticated"}
	}
	// An empty status.audiences means the API server checked the token
	// against its own audience, not the broker's.
	if !slices.Contains(st.Audiences, names.BrokerAudience) {
		return podIdentity{}, errUnauthenticated{"token is not for audience " + names.BrokerAudience}
	}
	ns, _, ok := strings.Cut(strings.TrimPrefix(st.User.Username, saUserPrefix), ":")
	if !strings.HasPrefix(st.User.Username, saUserPrefix) || !ok || ns == "" {
		return podIdentity{}, errUnauthenticated{"token is not of a service account"}
	}
	name, uid := single(st.User.Extra[extraPodName]), single(st.User.Extra[extraPodUID])
	if name == "" || uid == "" {
		return podIdentity{}, errUnauthenticated{"token is not bound to a pod"}
	}
	return podIdentity{Namespace: ns, Name: name, UID: uid}, nil
}

// single is the one value of v, or "" when it has none or several.
func single(v authv1.ExtraValue) string {
	if len(v) != 1 {
		return ""
	}
	return v[0]
}

// bearer is the token of an Authorization: Bearer header, or "".
func bearer(h string) string {
	const prefix = "bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(h[len(prefix):])
}
