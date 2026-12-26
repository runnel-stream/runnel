package kube

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/time/rate"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "runnel.stream/runnel/api/v1alpha1"
	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/internal/readapi"
)

// The caps of an Access's caches: the answers for
// authenticated callers (allowed or forbidden), and, apart, the
// unauthenticated tokens, which anyone can mint at will and so must never
// push a caller's answer out. maxFreshReviews caps the reviews (cache
// misses) under way at once.
const (
	maxAccessEntries          = 4096
	maxUnauthenticatedEntries = 1024
	maxFreshReviews           = 16
)

// reviewTimeoutDefault bounds a fresh review. The review is shared by every
// caller on its key, so it runs apart from the first caller's request: it
// outlives that caller, and only this bound ends it.
const reviewTimeoutDefault = 10 * time.Second

// The client-side request limit of the Access's client (see
// ReadAccessConfig): reviews of callers of the read and queue APIs, at
// most two per uncached request.
const (
	ReadAccessQPS   = 20
	ReadAccessBurst = 40
)

// ReadAccessConfig returns a copy of cfg with a rate limiter of its own, of
// ReadAccessQPS and ReadAccessBurst, for the client of the Access
// (NewAccess): the read and queue APIs are open to every pod of every project
// namespace, and their reviews must never queue behind, or in front of, the
// TokenReviews that authenticate HELLOs, which use the clients made from
// cfg.
func ReadAccessConfig(cfg *rest.Config) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.QPS, c.Burst = ReadAccessQPS, ReadAccessBurst
	c.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(ReadAccessQPS, ReadAccessBurst)
	return c
}

// NewStreamAuthorizer is NewAccess(c, audience, ttl, now).Streams(): an
// Access of its own, for a caller that authorises readers alone.
func NewStreamAuthorizer(c client.Client, audience string, ttl time.Duration, now func() time.Time) readapi.Authorizer {
	return NewAccess(c, audience, ttl, now).Streams()
}

// NewAccess returns the access reviewer of the coordinator's HTTP APIs:
// the read API (Streams) and the queue API (Queues). A caller's token must
// be valid for audience (TokenReview) and its user allowed the verb on the
// object (SubjectAccessReview, with the user, UID, groups and extra the
// review returned). Outcomes are cached for ttl on the clock now, under
// the SHA-256 of the token with the namespace, the object's name and the
// question asked (verb, resource, subresource), at most 4096 of them; an
// unauthenticated token is cached apart, at most 1024 of them, so that a
// flood of made-up tokens never evicts a caller's answer; an unavailable
// review is not cached. The token itself is neither kept nor logged.
//
// A cache hit costs nothing shared. A miss needs a fresh review: callers
// missing on the same key share one; at most 16 run at once, and each
// request to the API server takes a token of the Access's own rate limiter
// (ReadAccessQPS, ReadAccessBurst). Both authorizers share the cache, the
// 16 and the limiter. With no room in either, the caller gets its API's
// ErrBusy at once: nothing waits in a queue. A shared review is bounded by
// 10 s and does not end with the request that started it; one that times
// out is unavailable and not cached.
func NewAccess(c client.Client, audience string, ttl time.Duration, now func() time.Time) *Access {
	return &Access{c: c, audience: audience, ttl: ttl, now: now,
		cache: map[accessKey]accessEntry{}, unauth: map[accessKey]accessEntry{},
		inflight:      map[accessKey]*flight{},
		reviewTimeout: reviewTimeoutDefault,
		fresh:         make(chan struct{}, maxFreshReviews),
		limit:         rate.NewLimiter(ReadAccessQPS, ReadAccessBurst)}
}

// Streams authorises readers of the read API: get on the subresource
// streams of the Run. It returns nil, readapi.ErrUnauthenticated,
// readapi.ErrForbidden, readapi.ErrBusy or an error wrapping
// coord.ErrUnavailable.
func (a *Access) Streams() readapi.Authorizer { return a.streams }

// WithConsole names the console's service account user
// (system:serviceaccount:<ns>:<name>), the one caller of History, and the
// one reader whose Streams request is allowed in a namespace that no
// longer exists, or is being deleted, when its access review refuses it
// (an environment removed: no RoleBinding is left to grant it, and its
// runs stay readable from history). Either is decided by the user the
// token authenticates as alone. It returns a, and must be called before
// a is used.
func (a *Access) WithConsole(user string) *Access {
	a.console = user
	return a
}

// History authorises readers of the read API's history routes: the
// console's service account (WithConsole) alone; nobody without one. It
// returns nil, readapi.ErrUnauthenticated, readapi.ErrForbidden,
// readapi.ErrBusy or an error wrapping coord.ErrUnavailable.
func (a *Access) History() readapi.HistoryAuthorizer { return a.history }

func (a *Access) history(ctx context.Context, token string) error {
	// Its own family of keys: verb and resource "history", which no
	// queue key (its verb gate) and no stream key (empty) has.
	key := accessKey{token: sha256.Sum256([]byte(token)), verb: "history", resource: "history"}
	return streamOutcomes.of(a.answer(ctx, key, func(ctx context.Context) error {
		if !a.limit.Allow() {
			return errBusy
		}
		user, err := review(ctx, a.c, a.audience, token)
		switch {
		case errors.Is(err, coord.ErrUnavailable):
			return err
		case err != nil:
			return errUnauthenticated
		case a.console == "" || user.Username != a.console:
			return errForbidden
		}
		return nil
	}))
}

// Queues authorises callers of the queue API: verb, one of create, get,
// update and delete, on the subresource items of the Queue. Any other verb
// is queueapi.ErrForbidden without a review. It returns nil,
// queueapi.ErrUnauthenticated, queueapi.ErrForbidden, queueapi.ErrBusy or
// an error wrapping coord.ErrUnavailable.
func (a *Access) Queues() queueapi.Authorizer { return a.queues }

// The internal outcomes of a review, mapped to the sentinels of the API
// asking (outcomes.of) only when returned: the cache and the shared
// reviews hold these.
var (
	errUnauthenticated = errors.New("kube: not authenticated")
	errForbidden       = errors.New("kube: forbidden")
	errBusy            = errors.New("kube: access review busy")
)

// outcomes are the sentinels of one API for the internal outcomes.
type outcomes struct{ unauthenticated, forbidden, busy error }

var (
	streamOutcomes = outcomes{readapi.ErrUnauthenticated, readapi.ErrForbidden, readapi.ErrBusy}
	queueOutcomes  = outcomes{queueapi.ErrUnauthenticated, queueapi.ErrForbidden, queueapi.ErrBusy}
)

func (o outcomes) of(err error) error {
	switch err {
	case errUnauthenticated:
		return o.unauthenticated
	case errForbidden:
		return o.forbidden
	case errBusy:
		return o.busy
	}
	return err // nil, or wrapping coord.ErrUnavailable
}

// queueVerbs are the verbs the queue API asks about.
var queueVerbs = map[string]bool{"create": true, "get": true, "update": true, "delete": true}

func (a *Access) streams(ctx context.Context, token, namespace, run string) error {
	// A stream key leaves verb, resource and subresource empty: it is
	// the one question with no verb of its own (get runs/streams), and
	// no queue key is empty there.
	key := accessKey{token: sha256.Sum256([]byte(token)), namespace: namespace, run: run}
	attrs := authorizationv1.ResourceAttributes{
		Namespace:   namespace,
		Verb:        "get",
		Group:       names.APIGroup,
		Resource:    names.RunResource,
		Subresource: names.StreamsSubresource,
		Name:        run,
	}
	return streamOutcomes.of(a.answer(ctx, key, func(ctx context.Context) error {
		return a.review(ctx, token, attrs, a.namespaceGone)
	}))
}

func (a *Access) queues(ctx context.Context, token, namespace, queue, verb string) error {
	// This gate is what keeps the two families of keys apart: a queue
	// question always has a non-empty verb, while a stream key keeps
	// verb, resource and subresource empty (an unchanged internal test
	// builds stream keys so). An authorizer added later must fill all
	// three.
	if !queueVerbs[verb] {
		return queueapi.ErrForbidden
	}
	key := accessKey{token: sha256.Sum256([]byte(token)), namespace: namespace, run: queue,
		verb: verb, resource: names.QueueResource, subresource: names.QueueItemsSubresource}
	attrs := authorizationv1.ResourceAttributes{
		Namespace:   namespace,
		Verb:        verb,
		Group:       names.APIGroup,
		Resource:    names.QueueResource,
		Subresource: names.QueueItemsSubresource,
		Name:        queue,
	}
	return queueOutcomes.of(a.answer(ctx, key, func(ctx context.Context) error {
		return a.review(ctx, token, attrs, nil)
	}))
}

// flight is a review under way, which callers on the same key wait for.
type flight struct {
	done chan struct{}
	err  error // set before done is closed
}

// accessKey is a question asked of an Access: may the bearer of token do
// verb on resource/subresource of the object named run (a Run or a Queue)
// in namespace. The read API's question, get runs/streams, leaves verb,
// resource and subresource empty (an unchanged internal test builds stream
// keys so); the queue authorizer's verb gate, which lets no empty verb
// through, keeps the two families apart. An authorizer added later must
// fill all three.
type accessKey struct {
	token                       [sha256.Size]byte
	namespace, run              string
	verb, resource, subresource string
}

type accessEntry struct {
	err     error // nil, errUnauthenticated or errForbidden
	expires time.Time
}

// Access is the access reviewer of NewAccess.
type Access struct {
	c        client.Client
	audience string
	ttl      time.Duration
	now      func() time.Time

	// fresh holds a token per fresh review under way; limit gates every
	// request of a review without waiting (the client's own limiter, of
	// the same rate, then rarely waits).
	fresh chan struct{}
	limit *rate.Limiter

	mu       sync.Mutex
	cache    map[accessKey]accessEntry // allowed and forbidden
	unauth   map[accessKey]accessEntry // unauthenticated
	inflight map[accessKey]*flight

	// reviewTimeout bounds a fresh review (reviewTimeoutDefault).
	reviewTimeout time.Duration

	// console is the console's service account user (WithConsole), ""
	// for none.
	console string
}

// answer answers key, from the cache or by fresh, a review of the
// question key asks. It returns nil, errUnauthenticated, errForbidden,
// errBusy or an error wrapping coord.ErrUnavailable.
func (a *Access) answer(ctx context.Context, key accessKey, fresh func(ctx context.Context) error) error {
	a.mu.Lock()
	e, ok := a.cache[key]
	if !ok {
		e, ok = a.unauth[key]
	}
	if ok && a.now().Before(e.expires) {
		a.mu.Unlock()
		return e.err
	}
	if f := a.inflight[key]; f != nil {
		a.mu.Unlock()
		select {
		case <-f.done:
			return f.err
		case <-ctx.Done():
			return fmt.Errorf("kube: access review: %v: %w", ctx.Err(), coord.ErrUnavailable)
		}
	}
	select {
	case a.fresh <- struct{}{}:
	default:
		a.mu.Unlock()
		return errBusy
	}
	f := &flight{done: make(chan struct{}), err: fmt.Errorf("kube: access review failed: %w", coord.ErrUnavailable)}
	a.inflight[key] = f
	a.mu.Unlock()
	defer func() { // also on a panic
		a.mu.Lock()
		delete(a.inflight, key)
		a.mu.Unlock()
		close(f.done)
		<-a.fresh
	}()

	// Not under ctx alone: the callers waiting on f must get the real
	// outcome when the first one goes away.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.reviewTimeout)
	defer cancel()
	err := fresh(rctx)
	f.err = err
	if errors.Is(err, coord.ErrUnavailable) || errors.Is(err, errBusy) {
		return err
	}
	a.store(key, err)
	return err
}

// store caches the outcome err of key, an unauthenticated one in the
// negative cache, any other in the main one.
func (a *Access) store(key accessKey, err error) {
	now := a.now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if errors.Is(err, errUnauthenticated) {
		delete(a.cache, key)
		put(a.unauth, maxUnauthenticatedEntries, key, accessEntry{err: err, expires: now.Add(a.ttl)}, now)
		return
	}
	delete(a.unauth, key)
	put(a.cache, maxAccessEntries, key, accessEntry{err: err, expires: now.Add(a.ttl)}, now)
}

// put stores e under key in m, making room when m holds limit entries:
// expired entries go first, then arbitrary ones.
func put(m map[accessKey]accessEntry, limit int, key accessKey, e accessEntry, now time.Time) {
	if _, ok := m[key]; !ok && len(m) >= limit {
		for k, old := range m {
			if !now.Before(old.expires) {
				delete(m, k)
			}
		}
		for k := range m {
			if len(m) < limit {
				break
			}
			delete(m, k)
		}
	}
	m[key] = e
}

// review asks the API server whether the bearer of token may do attrs.
// When the access review refuses and refused is not nil, refused decides
// for the authenticated user instead (nil allows). It returns nil,
// errUnauthenticated, errForbidden, errBusy or an error wrapping
// coord.ErrUnavailable.
func (a *Access) review(ctx context.Context, token string, attrs authorizationv1.ResourceAttributes,
	refused func(ctx context.Context, user string, attrs authorizationv1.ResourceAttributes) error) error {
	if !a.limit.Allow() {
		return errBusy
	}
	user, err := review(ctx, a.c, a.audience, token)
	switch {
	case errors.Is(err, coord.ErrUnavailable):
		return err
	case err != nil:
		return errUnauthenticated
	}
	var extra map[string]authorizationv1.ExtraValue
	if user.Extra != nil {
		extra = make(map[string]authorizationv1.ExtraValue, len(user.Extra))
	}
	for k, v := range user.Extra {
		extra[k] = authorizationv1.ExtraValue(v)
	}
	sar := &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{
		ResourceAttributes: &attrs,
		User:               user.Username,
		UID:                user.UID,
		Groups:             user.Groups,
		Extra:              extra,
	}}
	if !a.limit.Allow() {
		return errBusy
	}
	if err := a.c.Create(ctx, sar); err != nil {
		return fmt.Errorf("kube: access review: %v: %w", err, coord.ErrUnavailable)
	}
	if !sar.Status.Allowed {
		if refused != nil {
			return refused(ctx, user.Username, attrs)
		}
		return errForbidden
	}
	return nil
}

// namespaceGone is the stream question's decision when the access review
// refused: the console's service account (WithConsole) may read the
// streams of a namespace that does not exist, or is being deleted; anyone
// else, or any live namespace, is errForbidden. One read of the
// namespace, a request of the Access's limiter.
func (a *Access) namespaceGone(ctx context.Context, user string, attrs authorizationv1.ResourceAttributes) error {
	if a.console == "" || user != a.console {
		return errForbidden
	}
	if !a.limit.Allow() {
		return errBusy
	}
	var ns corev1.Namespace
	err := a.c.Get(ctx, client.ObjectKey{Name: attrs.Namespace}, &ns)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return fmt.Errorf("kube: get namespace %s: %v: %w", attrs.Namespace, err, coord.ErrUnavailable)
	case ns.DeletionTimestamp != nil:
		return nil
	}
	return errForbidden
}

// HistoryRecords finds the newest full run record of a run that may be
// gone from Kubernetes (history.Finder.Find): by UID, or the run named
// name in the namespace created last. Nil and no error when there is
// none; an error wrapping history.ErrBudget when the lookup spent its
// store calls.
type HistoryRecords interface {
	Find(ctx context.Context, namespace, nameOrUID string) (*history.Record, error)
}

// The history lookups of a RunLookup: how long an answer (found or not)
// is kept, how many are kept, and how many run at once in the process.
const (
	historyLookupTTL     = 30 * time.Second
	historyLookupEntries = 4096
	historyLookups       = 4
)

// NewRunLookup finds runs for the read API in r, which holds Runs trimmed
// by TrimRun and indexed by RunUIDIndex (see NewRunCache): Lookup finds a
// live Run by name, else by UID. LookupHistory finds a run gone from
// Kubernetes in hist (nil: none), which the read API asks only for the
// console's service account: namespace names are reused, and a reader the
// namespace's RoleBindings allow today must not read a former
// namespace's runs. logf logs a history lookup that spent its store calls.
func NewRunLookup(r client.Reader, hist HistoryRecords, logf func(string, ...any)) *RunLookup {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &RunLookup{r: r, hist: hist, logf: logf, now: time.Now,
		slots: make(chan struct{}, historyLookups), cache: map[[2]string]historyAnswer{}}
}

// RunLookup is the read API's readapi.Runs and readapi.HistoryRuns.
type RunLookup struct {
	r     client.Reader
	hist  HistoryRecords
	logf  func(string, ...any)
	now   func() time.Time
	slots chan struct{}

	mu    sync.Mutex
	cache map[[2]string]historyAnswer // by namespace and name or UID
}

// historyAnswer is a history lookup's answer: a topology, or none (found
// false), until expires.
type historyAnswer struct {
	rt      coord.RunTopology
	found   bool
	expires time.Time
}

// Lookup finds a live Run by name, else by UID. A run not resolved yet has
// no nodes. A failed read wraps coord.ErrUnavailable; no such Run is
// readapi.ErrNoRun.
func (l *RunLookup) Lookup(ctx context.Context, namespace, name string) (coord.RunTopology, error) {
	run, err := runByName(ctx, l.r, namespace, name)
	if err == nil && run == nil {
		run, err = runTopology{r: l.r}.find(ctx, namespace, name)
	}
	switch {
	case err != nil:
		return coord.RunTopology{}, err
	case run == nil:
		return coord.RunTopology{}, fmt.Errorf("kube: run %s/%s: %w", namespace, name, readapi.ErrNoRun)
	}
	return topologyOf(run)
}

// LookupHistory finds a run gone from Kubernetes by its newest full
// history record (HistoryRecords.Find: by UID, else the run of that name
// in the namespace created last), whose frozen resolved nodes and pipeline
// spec give the topology; such a run has ended. Answers, found or not, are
// kept for 30 s (at most 4096 of them); errors are not. At most 4 lookups
// run at once in the process: past them, and for a failed store call or a
// lookup that spent its store calls (logged), the error wraps
// coord.ErrUnavailable, never readapi.ErrNoRun.
func (l *RunLookup) LookupHistory(ctx context.Context, namespace, nameOrUID string) (coord.RunTopology, error) {
	notFound := fmt.Errorf("kube: run %s/%s: %w", namespace, nameOrUID, readapi.ErrNoRun)
	if l.hist == nil {
		return coord.RunTopology{}, notFound
	}
	key := [2]string{namespace, nameOrUID}
	l.mu.Lock()
	a, ok := l.cache[key]
	l.mu.Unlock()
	if ok && l.now().Before(a.expires) {
		if !a.found {
			return coord.RunTopology{}, notFound
		}
		return a.rt, nil
	}
	select {
	case l.slots <- struct{}{}:
		defer func() { <-l.slots }()
	default:
		return coord.RunTopology{}, fmt.Errorf("kube: run %s/%s: history lookups busy: %w", namespace, nameOrUID, coord.ErrUnavailable)
	}
	rec, err := l.hist.Find(ctx, namespace, nameOrUID)
	if errors.Is(err, history.ErrBudget) {
		l.logf("read api: history lookup of run %q in %q: %v", nameOrUID, namespace, err)
	}
	if err != nil {
		return coord.RunTopology{}, fmt.Errorf("kube: run %s/%s from history: %v: %w", namespace, nameOrUID, err, coord.ErrUnavailable)
	}
	a = historyAnswer{found: rec != nil, expires: l.now().Add(historyLookupTTL)}
	if rec != nil {
		if a.rt, err = topologyOfRecord(rec); err != nil {
			return coord.RunTopology{}, err
		}
	}
	l.mu.Lock()
	if _, ok := l.cache[key]; !ok && len(l.cache) >= historyLookupEntries {
		now := l.now()
		for k, old := range l.cache {
			if !now.Before(old.expires) {
				delete(l.cache, k)
			}
		}
		for k := range l.cache {
			if len(l.cache) < historyLookupEntries {
				break
			}
			delete(l.cache, k)
		}
	}
	l.cache[key] = a
	l.mu.Unlock()
	if !a.found {
		return coord.RunTopology{}, notFound
	}
	return a.rt, nil
}

// topologyOfRecord is the topology of a run gone from Kubernetes, from its
// full history record, as topologyOf maps a Run: its resolved nodes and
// the retention of its frozen pipeline spec. The record keeps no
// spec.maxRestarts, so a parallel node's MaxFailures is the CRD's default
// (the read API does not use it). It has ended.
func topologyOfRecord(rec *history.Record) (coord.RunTopology, error) {
	run := &v1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: rec.Name, Namespace: rec.Namespace, UID: types.UID(rec.UID)},
		Spec:       v1.RunSpec{PipelineRef: corev1.LocalObjectReference{Name: rec.Pipeline}},
		Status:     v1.RunStatus{Resolved: rec.Resolved, PipelineSpec: rec.PipelineSpec},
	}
	rt, err := topologyOf(run)
	if err != nil {
		return coord.RunTopology{}, err
	}
	rt.Ended = true
	return rt, nil
}

// NewRetentionRuns is the retention sweeps' coord.Runs over r, the
// coordinator's Run cache (NewRunCache: every namespace, indexed by
// RunUIDIndex, trimmed by TrimRun, which keeps status.phase and
// status.retention). It fails, wrapping coord.ErrUnavailable, until synced
// reports true, so a sweep that runs before the cache has synced decides
// nothing.
//
// What "a complete view" rests on: once synced, the cache holds every Run
// of every namespace the API server held at the list it started from,
// kept current by a watch; a Run of that UID not in it does not exist as
// of the cache's last event. A watch that lags behind the API server, even
// silently, can only show an older state of each Run: a Run that has
// ended as not ended yet, or a Run that was deleted as still present. Both
// make the sweeps wait (nothing is deleted for a Run that is not terminal;
// an adoption needs absence), never delete early. It can show a live Run as
// absent only for a Run created after its last event, or while the
// replica is cut off from the API server (the cache then freezes; synced
// never goes back to false). Such a run has no ended object unless a
// release was forged or mis-addressed for it (the operator releases a run
// only once its Run is terminal). Even then the fast sweep deletes the run
// of an absent Run only when this process found it absent and due on two
// passes at least a sweep interval (and at least a minute) apart, and an
// uncached read of the API server (ConfirmAbsent) then confirms that no
// Run of that UID exists; a cut-off replica's read fails, so it deletes
// nothing. The slow sweep adopts the directory of an absent Run only when
// it is absent on two passes at least --retention-adopt (a day) apart, and
// never one this process holds in memory; an adoption deletes nothing.
//
// ConfirmAbsent reads direct, a client of the API server without a cache
// (the one the authenticator uses): a paged list of the namespace's Runs
// matched by UID (a field selector cannot select a custom resource by
// UID), each page bounded by confirmTimeout. A replica cut off from the API
// server fails it and so deletes nothing of a run whose Run its frozen
// cache does not show. The coordinator may already list Runs in every
// namespace.
func NewRetentionRuns(r, direct client.Reader, synced func() bool) coord.Runs {
	return retentionRuns{t: runTopology{r: r}, direct: direct, synced: synced}
}

// confirmPage is how many Runs a page of ConfirmAbsent's list holds, and
// confirmTimeout bounds each page.
const (
	confirmPage    = 500
	confirmTimeout = 30 * time.Second
)

type retentionRuns struct {
	t      runTopology
	direct client.Reader
	synced func() bool
}

func (r retentionRuns) ConfirmAbsent(ctx context.Context, namespace, runUID string) (bool, error) {
	cont := ""
	for {
		var runs v1.RunList
		pctx, cancel := context.WithTimeout(ctx, confirmTimeout)
		err := r.direct.List(pctx, &runs, client.InNamespace(namespace), client.Limit(confirmPage), client.Continue(cont))
		cancel()
		if err != nil {
			return false, fmt.Errorf("kube: list runs in %s from the API server: %v: %w", namespace, err, coord.ErrUnavailable)
		}
		for i := range runs.Items {
			if string(runs.Items[i].UID) == runUID {
				return false, nil
			}
		}
		if cont = runs.Continue; cont == "" {
			return true, nil
		}
	}
}

func (r retentionRuns) ByUID(ctx context.Context, namespace, runUID string) (coord.RunInfo, error) {
	if !r.synced() {
		return coord.RunInfo{}, fmt.Errorf("kube: the Run cache has not synced: %w", coord.ErrUnavailable)
	}
	run, err := r.t.find(ctx, namespace, runUID)
	if err != nil || run == nil {
		return coord.RunInfo{}, err
	}
	info := coord.RunInfo{Exists: true, Terminal: run.Status.Phase.Terminal()}
	if ps := run.Status.PipelineSpec; ps != nil && ps.Retention != nil && ps.Retention.AfterEnd != nil {
		info.AfterEndSet = true
	}
	if rs := run.Status.Retention; rs != nil && rs.DeleteAfter != nil {
		info.DeleteAfter = rs.DeleteAfter.Time
	}
	return info, nil
}
