// Package broker is the credential broker's HTTP service: a node pod
// presents its projected service-account token (audience
// names.BrokerAudience) and asks for a short-lived credential of one kind;
// the broker authenticates the pod the token is bound to, authorises the
// mint from that pod's Run (never from the ServiceAccount, which pods
// share and authors choose), mints from the Credential's source and
// audits every attempt.
package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/metric"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/pipeline"
)

const (
	kindGCP    = pipeline.NeedGCP
	kindAWS    = pipeline.NeedAWS
	kindStatic = pipeline.NeedStatic
)

// maxBodyBytes caps a mint request's body, which is only {"kind": ...}.
const maxBodyBytes = 4 << 10

// maxSessionName is the most bytes of a MintRequest's SessionName (an AWS
// role session name allows 64).
const maxSessionName = 64

// statusWriteEvery is the least time between two writes of a Credential's
// lastMint, and between two writes of the same lastFailure, by one broker
// replica; a replica also skips the write while the stored value is
// younger, so that many replicas and many pods minting at once write about
// once a minute per credential.
const statusWriteEvery = time.Minute

// runKind is the kind of a node pod's controller.
const runKind = "Run"

// Minter mints a short-lived credential from cred's source, with the
// long-lived material secret (nil for a source without a Secret). Its
// error is told to the caller and stored in the Credential's status after
// every value of secret is redacted from it.
type Minter interface {
	Mint(ctx context.Context, cred *v1alpha1.Credential, secret map[string][]byte, req MintRequest) (*Minted, error)
}

// MintRequest is what a mint is for: the need's kind, scopes (gcp) and
// permissions (aws), and a session name <run>-<node> of at most 64 bytes.
type MintRequest struct {
	Kind        string
	Scopes      []string
	Permissions *v1alpha1.AWSPermissions
	SessionName string
}

// Minted is a short-lived credential: aws keys and session token, a gcp
// access token with its service account and project, or a static
// credential's values. Expiry is zero for static values, which do not
// expire.
type Minted struct {
	AccessKeyID         string            `json:"accessKeyId,omitzero"`
	SecretAccessKey     string            `json:"secretAccessKey,omitzero"`
	SessionToken        string            `json:"sessionToken,omitzero"`
	Token               string            `json:"token,omitzero"`
	ServiceAccountEmail string            `json:"serviceAccountEmail,omitzero"`
	ProjectID           string            `json:"projectId,omitzero"`
	Values              map[string]string `json:"values,omitempty"`
	Expiry              time.Time         `json:"expiry,omitzero"`
}

// Config configures New.
type Config struct {
	// Client reads Pods, Runs, Namespaces, Credentials and Secrets and
	// writes Credential status. It must read from the API server, not a
	// cache: a pod's uid, a Run's phase and a grant are checked as they
	// are now, and Secrets are never cached.
	Client client.Client
	// Minters by source type (spec.source.type).
	Minters  map[string]Minter
	Reviewer TokenReviewer
	Log      *slog.Logger     // nil: discarded
	Now      func() time.Time // nil: time.Now
	// MeterProvider holds runnel_broker_mints; nil: not measured.
	MeterProvider metric.MeterProvider
	// Mints sends every mint's audit to the run history; nil: the audit
	// line only. Its Run must be running.
	Mints *MintSender
}

type broker struct {
	cfg   Config
	audit *auditor

	mu        sync.Mutex
	lastMint  map[string]time.Time  // credential → when this replica last wrote or saw its lastMint
	lastFails map[string]failMarker // credential → the lastFailure this replica last wrote
}

type failMarker struct {
	msg string
	at  time.Time
}

// New is the broker's handler: POST /v1/mint and GET /healthz.
func New(cfg Config) http.Handler {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	audit, err := newAuditor(cfg.Log, cfg.MeterProvider)
	if err != nil {
		cfg.Log.Error("broker metrics not registered", "error", err)
		audit, _ = newAuditor(cfg.Log, nil)
	}
	audit.sender, audit.now = cfg.Mints, cfg.Now
	b := &broker{cfg: cfg, audit: audit, lastMint: map[string]time.Time{}, lastFails: map[string]failMarker{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/mint", b.serveMint)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "ok\n")
	})
	return mux
}

// refusal is a mint the broker answers with code and msg; outcome is
// names.BrokerOutcomeRefused or BrokerOutcomeError, and reason, when not
// empty, is the audit line's reason where it differs from msg.
type refusal struct {
	code    int
	outcome string
	msg     string
	reason  string
}

func (r *refusal) Error() string { return r.msg }

func refuse(code int, format string, a ...any) *refusal {
	return &refusal{code: code, outcome: names.BrokerOutcomeRefused, msg: fmt.Sprintf(format, a...)}
}

// failure is an error of the broker or its source: 503 for one that may
// pass, 500 for one of the broker's configuration.
func failure(code int, format string, a ...any) *refusal {
	return &refusal{code: code, outcome: names.BrokerOutcomeError, msg: fmt.Sprintf(format, a...)}
}

func (b *broker) serveMint(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var at attempt
	minted, err := b.mint(ctx, r, &at)
	if err != nil {
		var rf *refusal
		if !errors.As(err, &rf) {
			rf = failure(http.StatusInternalServerError, "internal error")
		}
		reason := rf.reason
		if reason == "" {
			reason = rf.msg
		}
		b.audit.record(ctx, at, rf.outcome, reason, rf.code)
		if rf.code == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", "Bearer")
		}
		writeJSON(w, rf.code, map[string]string{"error": rf.msg})
		return
	}
	at.Expires = minted.Expiry
	b.audit.record(ctx, at, names.BrokerOutcomeOK, "", http.StatusOK)
	writeJSON(w, http.StatusOK, minted)
}

// mint authenticates and authorises r and mints; it fills at as it learns
// who asks for what. Its error is a *refusal.
func (b *broker) mint(ctx context.Context, r *http.Request, at *attempt) (*Minted, error) {
	kind, err := readBody(r)
	if err != nil {
		return nil, err
	}
	at.Kind = kind

	id, err := authenticate(ctx, b.cfg.Reviewer, bearer(r.Header.Get("Authorization")))
	var unauth errUnauthenticated
	switch {
	case errors.As(err, &unauth):
		return nil, &refusal{code: http.StatusUnauthorized, outcome: names.BrokerOutcomeRefused,
			msg: "token not accepted", reason: unauth.reason}
	case err != nil:
		return nil, b.readFailed(ctx, err, "the token could not be checked; try again")
	}

	pod, run, err := b.podAndRun(ctx, id, at)
	if err != nil {
		return nil, err
	}
	nodeID := pod.Labels[names.LabelNode]
	at.Node = nodeID
	if run.Status.Phase.Terminal() {
		return nil, refuse(http.StatusForbidden, "run %s has ended", run.Name)
	}
	i := slices.IndexFunc(run.Status.Resolved, func(n v1alpha1.ResolvedNode) bool { return n.ID == nodeID })
	if nodeID == "" || i < 0 {
		return nil, refuse(http.StatusForbidden, "node %q is not in run %s", nodeID, run.Name)
	}
	node := run.Status.Resolved[i]
	j := slices.IndexFunc(node.Credentials, func(c v1alpha1.ResolvedCredential) bool { return c.Kind == kind })
	if j < 0 {
		return nil, refuse(http.StatusForbidden, "node %q has no %s credential", nodeID, kind)
	}
	choice := node.Credentials[j]
	at.Credential = choice.Credential

	cred, err := b.grantedCredential(ctx, choice, kind, run.Namespace)
	if err != nil {
		return nil, err
	}
	minter := b.cfg.Minters[cred.Spec.Source.Type]
	if minter == nil {
		return nil, failure(http.StatusInternalServerError, "credential %q: the broker has no source %s", cred.Name, cred.Spec.Source.Type)
	}

	var secret map[string][]byte
	if name := cred.Spec.SecretName; name != "" {
		var s corev1.Secret
		err := b.cfg.Client.Get(ctx, types.NamespacedName{Namespace: names.CredentialsNamespace, Name: name}, &s)
		switch {
		case apierrors.IsNotFound(err):
			msg := fmt.Sprintf("the material of credential %q is missing: set it in the console", cred.Name)
			b.noteFailure(ctx, cred, msg)
			return nil, failure(http.StatusServiceUnavailable, "%s", msg)
		case err != nil:
			return nil, b.readFailed(ctx, err, fmt.Sprintf("credential %q could not be read; try again", cred.Name))
		}
		// Material is minted from only when this Credential owns it: a
		// Secret left by an earlier Credential of the same name (before
		// the garbage collector removes it) or made by hand is not its.
		if !slices.ContainsFunc(s.OwnerReferences, func(o metav1.OwnerReference) bool { return o.UID == cred.UID }) {
			msg := fmt.Sprintf("credential %q: material was not written for this credential", cred.Name)
			b.noteFailure(ctx, cred, msg+": set it in the console")
			return nil, refuse(http.StatusForbidden, "%s", msg)
		}
		secret = s.Data
	}

	minted, err := minter.Mint(ctx, cred, secret, MintRequest{
		Kind:        kind,
		Scopes:      slices.Clone(choice.Scopes),
		Permissions: choice.Permissions.DeepCopy(),
		SessionName: sessionName(run.Name, nodeID),
	})
	if err == nil && minted == nil {
		err = errors.New("the source returned nothing")
	}
	if err != nil {
		// A permanent failure of the source (bad material, access
		// denied) is a 403 with its reason; any other may pass: 503.
		code := http.StatusServiceUnavailable
		var se *SourceError
		if errors.As(err, &se) {
			if se.Permanent {
				code = http.StatusForbidden
			}
			// The minter's own words and the status the source answered;
			// never the cause's text, which may echo the source's body.
			attrs := []any{"credential", cred.Name, "error", redact(se.Msg, secret)}
			if se.Code != 0 {
				attrs = append(attrs, "status", se.Code)
			}
			b.cfg.Log.WarnContext(ctx, "broker: source failed", attrs...)
		}
		msg := fmt.Sprintf("credential %q: %s", cred.Name, redact(err.Error(), secret))
		b.noteFailure(ctx, cred, msg)
		return nil, failure(code, "%s", msg)
	}
	b.noteMint(ctx, cred)
	return minted, nil
}

// readBody is the kind of a mint request's body {"kind": ...}: at most
// maxBodyBytes, no other field, one known kind.
func readBody(r *http.Request) (string, error) {
	dec := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes+1))
	dec.DisallowUnknownFields()
	var body struct {
		Kind string `json:"kind"`
	}
	bad := func(msg string) error { return refuse(http.StatusBadRequest, "%s", msg) }
	if err := dec.Decode(&body); err != nil {
		if dec.InputOffset() > maxBodyBytes {
			return "", bad(fmt.Sprintf("the body is more than %d bytes", maxBodyBytes))
		}
		return "", bad(`the body must be {"kind": "gcp|aws|static"}`)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return "", bad(`the body must be {"kind": "gcp|aws|static"} alone`)
	}
	if !knownKind(body.Kind) {
		return "", bad(fmt.Sprintf("kind must be %s, %s or %s", kindGCP, kindAWS, kindStatic))
	}
	return body.Kind, nil
}

// podAndRun are the pod id names, which must still have id's uid, and the
// Run that controls it, which must be the Run its labels name.
func (b *broker) podAndRun(ctx context.Context, id podIdentity, at *attempt) (*corev1.Pod, *v1alpha1.Run, error) {
	var pod corev1.Pod
	err := b.cfg.Client.Get(ctx, types.NamespacedName{Namespace: id.Namespace, Name: id.Name}, &pod)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil, &refusal{code: http.StatusUnauthorized, outcome: names.BrokerOutcomeRefused,
			msg: "token not accepted", reason: fmt.Sprintf("pod %s/%s does not exist", id.Namespace, id.Name)}
	case err != nil:
		return nil, nil, b.readFailed(ctx, err, "the pod could not be read; try again")
	}
	if string(pod.UID) != id.UID {
		// The token of a deleted pod, presented after a new pod of the
		// same name was made.
		return nil, nil, &refusal{code: http.StatusUnauthorized, outcome: names.BrokerOutcomeRefused,
			msg: "token not accepted", reason: fmt.Sprintf("pod %s/%s is not the pod of the token", id.Namespace, id.Name)}
	}
	at.Node = pod.Labels[names.LabelNode]
	// A pod that has ended, or is going, has no more work to do: its token
	// lives on (until it expires) but mints nothing more.
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed || pod.DeletionTimestamp != nil {
		return nil, nil, refuse(http.StatusForbidden, "pod %s has ended", pod.Name)
	}

	ref := metav1.GetControllerOf(&pod)
	if ref == nil || ref.Kind != runKind || !strings.HasPrefix(ref.APIVersion, v1alpha1.GroupVersion.Group+"/") {
		return nil, nil, refuse(http.StatusForbidden, "pod %s is not a node pod of a run", pod.Name)
	}
	at.Run = pod.Namespace + "/" + ref.Name
	var run v1alpha1.Run
	err = b.cfg.Client.Get(ctx, types.NamespacedName{Namespace: pod.Namespace, Name: ref.Name}, &run)
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil, refuse(http.StatusForbidden, "pod %s is not a node pod of run %s", pod.Name, ref.Name)
	case err != nil:
		return nil, nil, b.readFailed(ctx, err, "the run could not be read; try again")
	}
	// The controller is this Run (not an earlier one of the same name),
	// and the pod's labels name it.
	if run.UID != ref.UID || pod.Labels[names.LabelRun] != names.RunLabel(run.Name) || pod.Labels[names.LabelRunUID] != string(run.UID) {
		return nil, nil, refuse(http.StatusForbidden, "pod %s is not a node pod of run %s", pod.Name, run.Name)
	}
	return &pod, &run, nil
}

// grantedCredential is the Credential choice names, which must be of kind
// and granted, now, to the project of namespace, an enrolled environment.
func (b *broker) grantedCredential(ctx context.Context, choice v1alpha1.ResolvedCredential, kind, namespace string) (*v1alpha1.Credential, error) {
	var cred v1alpha1.Credential
	err := b.cfg.Client.Get(ctx, types.NamespacedName{Name: choice.Credential}, &cred)
	switch {
	case apierrors.IsNotFound(err):
		return nil, refuse(http.StatusForbidden, "credential %q does not exist", choice.Credential)
	case err != nil:
		return nil, b.readFailed(ctx, err, fmt.Sprintf("credential %q could not be read; try again", choice.Credential))
	}
	if cred.Spec.Kind != kind {
		return nil, refuse(http.StatusForbidden, "credential %q is a %s credential, not %s", cred.Name, cred.Spec.Kind, kind)
	}
	var ns corev1.Namespace
	if err := b.cfg.Client.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, refuse(http.StatusForbidden, "namespace %s does not exist", namespace)
		}
		return nil, b.readFailed(ctx, err, fmt.Sprintf("namespace %s could not be read; try again", namespace))
	}
	// Only an enrolled environment namespace gets credentials, as only one
	// gets Runs from the operator (projects.go enrolled).
	if ns.Labels[names.LabelEnvironment] != names.EnvironmentEnabled {
		return nil, refuse(http.StatusForbidden, "namespace %s is not an enrolled environment", namespace)
	}
	// The project is the namespace's LabelOwnerProject, as the operator
	// reads it (namespaceProject): only the console sets it.
	project := ns.Labels[names.LabelOwnerProject]
	if project == "" || !slices.Contains(cred.Spec.Projects, project) {
		return nil, refuse(http.StatusForbidden, "credential %q is not granted to project %q", cred.Name, project)
	}
	return &cred, nil
}

// readFailed logs why a TokenReview or a read of the API server failed,
// at Warn (never the token: errors of the review and of reads do not carry
// it), and is the 503 the caller gets, msg without the cause.
func (b *broker) readFailed(ctx context.Context, err error, msg string) *refusal {
	b.cfg.Log.WarnContext(ctx, "broker: "+msg, "error", err.Error())
	return failure(http.StatusServiceUnavailable, "%s", msg)
}

// noteMint writes cred's lastMint, at most once per statusWriteEvery.
func (b *broker) noteMint(ctx context.Context, cred *v1alpha1.Credential) {
	now := b.cfg.Now()
	b.mu.Lock()
	if last, ok := b.lastMint[cred.Name]; ok && now.Sub(last) < statusWriteEvery {
		b.mu.Unlock()
		return
	}
	if lm := cred.Status.LastMint; lm != nil && now.Sub(lm.Time) < statusWriteEvery {
		b.lastMint[cred.Name] = lm.Time // another replica wrote it
		b.mu.Unlock()
		return
	}
	b.lastMint[cred.Name] = now
	b.mu.Unlock()
	c := cred.DeepCopy()
	c.Status.LastMint = &metav1.Time{Time: now}
	b.writeStatus(ctx, c)
}

// noteFailure writes cred's lastFailure msg (never secret material),
// unless the same msg was written less than statusWriteEvery ago.
func (b *broker) noteFailure(ctx context.Context, cred *v1alpha1.Credential, msg string) {
	now := b.cfg.Now()
	b.mu.Lock()
	if m, ok := b.lastFails[cred.Name]; ok && m.msg == msg && now.Sub(m.at) < statusWriteEvery {
		b.mu.Unlock()
		return
	}
	st := cred.Status
	if st.LastFailure == msg && st.LastFailureTime != nil && now.Sub(st.LastFailureTime.Time) < statusWriteEvery {
		b.lastFails[cred.Name] = failMarker{msg: msg, at: st.LastFailureTime.Time}
		b.mu.Unlock()
		return
	}
	b.lastFails[cred.Name] = failMarker{msg: msg, at: now}
	b.mu.Unlock()
	c := cred.DeepCopy()
	c.Status.LastFailure = msg
	c.Status.LastFailureTime = &metav1.Time{Time: now}
	b.writeStatus(ctx, c)
}

// writeStatus updates c's status; a conflict means another writer was
// just there, and is let be.
func (b *broker) writeStatus(ctx context.Context, c *v1alpha1.Credential) {
	if err := b.cfg.Client.Status().Update(ctx, c); err != nil && !apierrors.IsConflict(err) {
		b.cfg.Log.WarnContext(ctx, "credential status not written", "credential", c.Name, "error", err.Error())
	}
}

// sessionName is <run>-<node> as an AWS role session name: characters
// outside [\w+=,.@-] become '_', and a name longer than maxSessionName
// bytes is cut and ends in a hash of the whole, to stay unique.
func sessionName(run, node string) string {
	whole := run + "-" + node
	s := strings.Map(func(r rune) rune {
		if r < utf8.RuneSelf && (r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("_+=,.@-", r)) {
			return r
		}
		return '_'
	}, whole)
	if len(s) > maxSessionName {
		sum := sha256.Sum256([]byte(whole))
		suffix := "-" + hex.EncodeToString(sum[:4])
		s = s[:maxSessionName-len(suffix)] + suffix
	}
	return s
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
