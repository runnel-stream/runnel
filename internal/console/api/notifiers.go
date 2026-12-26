package api

// Notifiers: the checks of a Notifier written to the Bundle, its place in
// the environment view, and the test delivery. A Notifier's webhook URL
// and signing key live only in a Secret set in the console: the Bundle
// never holds them, and nothing here reads a Secret. A test delivery is
// sent by the operator, not the console (which cannot read Secrets): the
// console marks the Notifier with the test-delivery annotation and waits
// for the operator's answer in status.lastTest.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/names"
)

// notifierTestWait is how long POST .../notifiers/{name}/test waits for
// the operator's answer before it answers 202, pending.
var notifierTestWait = 15 * time.Second

// notifierSpecFields and notifierSecretRefFields are the fields a
// Notifier's spec and spec.secretRef may hold (api/v1alpha1 NotifierSpec).
var (
	notifierSpecFields      = []string{"events", "pipelines", "format", "secretRef", "suspend"}
	notifierSecretRefFields = []string{"name", "urlKey", "signingKey"}
)

// maxNotifierPipelines is the CRD's limit on spec.pipelines.
const maxNotifierPipelines = 100

// fieldName is an unknown field's name that a refusal may quote; any other
// is not quoted, so a pasted URL used as a key is never echoed.
var fieldName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]{0,63}$`)

// errEvents refuses spec.events outside the CRD's rules.
var errEvents = errors.New("spec.events must name failed, succeeded or both, each once")

// checkNotifierObject checks a Notifier of the Bundle, strictly, since the
// Bundle stores raw objects and an agent may paste a webhook URL into one.
// The cheap shape checks of the spec come first, so a malformed spec never
// reaches the recursive scan. It refuses, in this order: a spec field, or a
// spec.secretRef field, that NotifierSpec does not have; spec.events,
// spec.pipelines (each a Pipeline name, so a URL without its scheme is
// refused there too), spec.secretRef.urlKey and signingKey outside the
// CRD's limits; any string, anywhere in the object (keys included),
// containing "://", or nesting deeper than names.MaxScanDepth
// (names.URLRefusal: the message names the field, never the string); a
// signingKey with format slack; the test-delivery annotation, which only
// the console's send test sets; and a spec.secretRef.name that is missing
// or not a DNS-1123 subdomain. No message quotes a refused value. It
// returns the one Secret reference, for checkSecretRefs against the
// Bundle's record of the Secrets set in the console. format and suspend
// are left to the API server.
func checkNotifierObject(obj map[string]any) ([]secretRef, error) {
	spec, ok := obj["spec"].(map[string]any)
	if !ok {
		return nil, errors.New("spec must be an object with a format and a secretRef")
	}
	if err := knownFields("spec", spec, notifierSpecFields); err != nil {
		return nil, err
	}
	ref, _ := spec["secretRef"].(map[string]any)
	if err := knownFields("spec.secretRef", ref, notifierSecretRefFields); err != nil {
		return nil, err
	}
	if err := checkNotifierEvents(spec); err != nil {
		return nil, err
	}
	if err := checkNotifierPipelines(spec); err != nil {
		return nil, err
	}
	for _, k := range []string{"urlKey", "signingKey"} {
		v, present := ref[k]
		if !present {
			continue
		}
		key, _ := v.(string)
		if errs := validation.IsConfigMapKey(key); !isString(v) || len(errs) > 0 {
			why := "it must be a string"
			if isString(v) {
				why = strings.Join(errs, "; ")
			}
			return nil, fmt.Errorf("spec.secretRef.%s is not a valid Secret key: %s", k, why)
		}
	}
	if why := names.URLRefusal(obj); why != "" {
		return nil, errors.New(why)
	}
	if _, signed := ref["signingKey"]; signed && spec["format"] == string(v1alpha1.NotifierFormatSlack) {
		return nil, errors.New("secretRef.signingKey is for format json only")
	}
	md, _ := obj["metadata"].(map[string]any)
	ann, _ := md["annotations"].(map[string]any)
	if _, ok := ann[names.AnnotationTestDelivery]; ok {
		return nil, fmt.Errorf("%s is set by the console's send test, not in the Bundle", names.AnnotationTestDelivery)
	}
	name, ok := ref["name"].(string)
	if !ok || name == "" {
		return nil, errors.New("spec.secretRef.name is required: the name of a Secret set in the console")
	}
	if errs := validation.IsDNS1123Subdomain(name); len(errs) > 0 {
		return nil, fmt.Errorf("spec.secretRef.name is not a valid Secret name: %s", strings.Join(errs, "; "))
	}
	return []secretRef{{field: "spec.secretRef.name", name: name}}, nil
}

func isString(v any) bool { _, ok := v.(string); return ok }

// checkNotifierEvents: spec.events, when present, holds 1 or 2 of failed
// and succeeded, each once (the CRD's enum, MinItems, MaxItems and set).
func checkNotifierEvents(spec map[string]any) error {
	v, present := spec["events"]
	if !present {
		return nil
	}
	list, ok := v.([]any)
	if !ok || len(list) < 1 || len(list) > 2 {
		return errEvents
	}
	seen := map[string]bool{}
	for _, e := range list {
		s, _ := e.(string)
		if (s != string(v1alpha1.NotifierEventFailed) && s != string(v1alpha1.NotifierEventSucceeded)) || seen[s] {
			return errEvents
		}
		seen[s] = true
	}
	return nil
}

// checkNotifierPipelines: spec.pipelines, when present, is a list of at
// most maxNotifierPipelines Pipeline names (DNS subdomains, as a Pipeline
// name of the Bundle path). A refusal names the item, never its value.
func checkNotifierPipelines(spec map[string]any) error {
	v, present := spec["pipelines"]
	if !present {
		return nil
	}
	list, ok := v.([]any)
	if !ok {
		return errors.New("spec.pipelines must be a list of Pipeline names")
	}
	if len(list) > maxNotifierPipelines {
		return fmt.Errorf("spec.pipelines may name at most %d Pipelines", maxNotifierPipelines)
	}
	for i, p := range list {
		if s, ok := p.(string); !ok || !isSubdomain(s) {
			return fmt.Errorf("spec.pipelines[%d] is not a valid Pipeline name", i)
		}
	}
	return nil
}

// knownFields refuses a field of m (at path) not in known; m nil passes.
// Fields are reported in sorted order, so the answer is stable; a field
// whose name is not a plain word is not quoted.
func knownFields(path string, m map[string]any, known []string) error {
	var unknown []string
	for k := range m {
		if !slices.Contains(known, k) {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	slices.Sort(unknown)
	at := path
	if k := unknown[0]; fieldName.MatchString(k) {
		at = path + "." + k
	}
	return fmt.Errorf("%s: unknown field (a Notifier's %s holds only %s)", at, path, strings.Join(known, ", "))
}

// notifierTestResult is the answer of a test delivery: what the operator
// recorded in status.lastTest, and nothing else (never the URL).
type notifierTestResult struct {
	Delivered  bool   `json:"delivered"`
	HTTPStatus int32  `json:"httpStatus"`
	Message    string `json:"message"`
	Time       string `json:"time"` // RFC 3339
}

// newTestToken is a test delivery's token: <unix ms>-<8 hex>, within the 64
// characters of [A-Za-z0-9-] the operator accepts.
func newTestToken(now time.Time) (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d-%s", now.UnixMilli(), hex.EncodeToString(b[:])), nil
}

// maxTestWaits is how many test deliveries wait for the operator at once,
// in all; one more is answered 429.
const maxTestWaits = 4

// testFlight keeps the Notifiers a test delivery is waiting on, so that
// one Notifier has one caller at a time.
type testFlight struct {
	mu   sync.Mutex
	keys map[client.ObjectKey]bool
}

// take marks key busy; false when it already is.
func (f *testFlight) take(key client.ObjectKey) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.keys[key] {
		return false
	}
	if f.keys == nil {
		f.keys = map[client.ObjectKey]bool{}
	}
	f.keys[key] = true
	return true
}

func (f *testFlight) release(key client.ObjectKey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.keys, key)
}

// testNotifier answers POST /api/envs/{project}/{env}/notifiers/{name}/test.
// The Notifier is looked up only in the namespace of the path's
// environment, and only one the Bundle made (labelled names.LabelBundle)
// is marked: any other is 404. One Notifier has one caller at a time (409
// for a second), and at most testWaits callers wait in all (429). It sets
// the Notifier's test-delivery annotation to a new token, by a JSON merge
// patch of that one annotation (all the console may change of a
// Notifier), then reads the Notifier every pollInterval until the
// operator records that token in status.lastTest: 200 with the outcome;
// 409 when the annotation meanwhile holds another token (another caller's,
// whose answer this one would never get); 202 {"pending":true} when no
// answer came within the wait (the mark stays; the operator serves it
// later). The operator sends at most one test per 5 s per Notifier, so an
// ask soon after another may answer 202.
func (a *api) testNotifier(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	s, ok := a.resolve(w, r, true)
	if !ok {
		return
	}
	notFound := func() { writeError(w, http.StatusNotFound, "no Notifier %q", name) }
	if !isLabel(name) {
		notFound()
		return
	}
	ctx := r.Context()
	key := client.ObjectKey{Namespace: s.Namespace, Name: name}
	var n v1alpha1.Notifier
	if err := a.Reader.Get(ctx, key, &n); err != nil {
		if apierrors.IsNotFound(err) {
			notFound()
			return
		}
		writeAPIError(w, err)
		return
	}
	if n.Labels[names.LabelBundle] != names.BundleName {
		notFound() // made by hand, not through the Bundle: not poked
		return
	}
	if !a.testing.take(key) {
		writeError(w, http.StatusConflict, "a test delivery is already in progress for Notifier %s; wait for its answer", name)
		return
	}
	defer a.testing.release(key)
	select {
	case a.testWaitSlots <- struct{}{}:
		defer func() { <-a.testWaitSlots }()
	default:
		writeError(w, http.StatusTooManyRequests, "too many test deliveries at once; try again shortly")
		return
	}
	token, err := newTestToken(a.Now())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "make a token: %v", err)
		return
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"annotations": map[string]string{names.AnnotationTestDelivery: token}}})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}
	target := &v1alpha1.Notifier{ObjectMeta: metav1.ObjectMeta{Namespace: s.Namespace, Name: name}}
	if err := a.Client.Patch(ctx, target, client.RawPatch(types.MergePatchType, patch)); err != nil {
		if apierrors.IsNotFound(err) {
			notFound()
			return
		}
		writeAPIError(w, err)
		return
	}
	res, outcome := a.awaitTest(ctx, key, token)
	switch outcome {
	case testGone:
		notFound()
	case testSuperseded:
		writeError(w, http.StatusConflict,
			"superseded by another test delivery: Notifier %s was asked for a newer test meanwhile; its answer shows in the Notifier's last delivery", name)
	case testPending:
		writeJSON(w, http.StatusAccepted, map[string]bool{"pending": true})
	default:
		writeJSON(w, http.StatusOK, res)
	}
}

// testOutcome is how awaitTest ended.
type testOutcome int

const (
	testAnswered   testOutcome = iota // status.lastTest answers the token
	testPending                       // the wait ran out, or the request ended
	testGone                          // the Notifier is gone
	testSuperseded                    // the annotation holds another token
)

// awaitTest reads the Notifier key every pollInterval, up to the test
// wait, until its status.lastTest answers token (a lastTest of another
// token is never taken for it). A read that fails otherwise is tried again
// at the next tick.
func (a *api) awaitTest(ctx context.Context, key client.ObjectKey, token string) (*notifierTestResult, testOutcome) {
	ctx, cancel := context.WithTimeout(ctx, a.notifierWait)
	defer cancel()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, testPending
		case <-tick.C:
		}
		var n v1alpha1.Notifier
		err := a.Reader.Get(ctx, key, &n)
		switch {
		case apierrors.IsNotFound(err):
			return nil, testGone
		case err != nil:
			continue
		}
		if t := n.Status.LastTest; t != nil && t.Token == token {
			return &notifierTestResult{Delivered: t.Delivered, HTTPStatus: t.HTTPStatus,
				Message: t.Message, Time: timestamp(&t.Time)}, testAnswered
		}
		if mark := n.Annotations[names.AnnotationTestDelivery]; mark != "" && mark != token {
			return nil, testSuperseded
		}
	}
}

// notifierDelivery is a Notifier's last delivery in the environment view.
type notifierDelivery struct {
	Time       string `json:"time"` // RFC 3339
	Run        string `json:"run"`  // "" for a test
	Event      string `json:"event"`
	Delivered  bool   `json:"delivered"`
	HTTPStatus int32  `json:"httpStatus"`
	Message    string `json:"message"`
}

// notifierView is a Notifier of the environment view: its spec as the API
// server holds it (defaults filled) and the operator's status. It names
// the Secret and its keys, never anything read from the Secret.
type notifierView struct {
	Name         string            `json:"name"`
	Events       []string          `json:"events"`
	Pipelines    []string          `json:"pipelines"` // [] for all
	Format       string            `json:"format"`
	Secret       string            `json:"secret"`
	URLKey       string            `json:"urlKey"`
	SigningKey   string            `json:"signingKey,omitempty"`
	Suspend      bool              `json:"suspend"`
	Ready        bool              `json:"ready"`
	Message      string            `json:"message"`
	LastDelivery *notifierDelivery `json:"lastDelivery,omitempty"`
	Delivered    int64             `json:"delivered"`
	Failed       int64             `json:"failed"`
}

// notifierViews are the views of items, sorted by name; never nil.
func notifierViews(items []v1alpha1.Notifier) []notifierView {
	items = slices.Clone(items)
	slices.SortFunc(items, func(x, y v1alpha1.Notifier) int { return strings.Compare(x.Name, y.Name) })
	out := make([]notifierView, 0, len(items))
	for i := range items {
		n := &items[i]
		nv := notifierView{Name: n.Name, Events: []string{}, Pipelines: []string{}, Format: string(n.Spec.Format),
			Secret: n.Spec.SecretRef.Name, URLKey: n.Spec.SecretRef.URLKey, SigningKey: n.Spec.SecretRef.SigningKey,
			Suspend: n.Spec.Suspend, Delivered: n.Status.Delivered, Failed: n.Status.Failed}
		for _, e := range n.Spec.Events {
			nv.Events = append(nv.Events, string(e))
		}
		if len(nv.Events) == 0 { // the CRD's default
			nv.Events = append(nv.Events, string(v1alpha1.NotifierEventFailed))
		}
		nv.Pipelines = append(nv.Pipelines, n.Spec.Pipelines...)
		if nv.URLKey == "" {
			nv.URLKey = "url"
		}
		if c := meta.FindStatusCondition(n.Status.Conditions, v1alpha1.ConditionReady); c != nil {
			nv.Ready, nv.Message = c.Status == metav1.ConditionTrue, c.Message
		}
		if d := n.Status.LastDelivery; d != nil {
			nv.LastDelivery = &notifierDelivery{Time: timestamp(&d.Time), Run: d.Run, Event: d.Event,
				Delivered: d.Delivered, HTTPStatus: d.HTTPStatus, Message: d.Message}
		}
		out = append(out, nv)
	}
	return out
}
