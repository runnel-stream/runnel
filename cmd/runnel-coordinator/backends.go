package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/internal/coord"
	"runnel.stream/runnel/internal/coordapi"
	"runnel.stream/runnel/internal/history"
	"runnel.stream/runnel/internal/kube"
	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/objstore"
	"runnel.stream/runnel/internal/queue"
	"runnel.stream/runnel/internal/queue/bucket"
	"runnel.stream/runnel/internal/queueapi"
	"runnel.stream/runnel/internal/readapi"
)

// boundStore is the store the coordinator works with: s with every call
// observed by m and bounded by twice perAttempt (objstore.Bounded). The
// bound wraps the observer, so that a call cut short is observed with its
// error; a listing is observed once per page and once more as a whole.
func boundStore(s objstore.Store, perAttempt time.Duration, m *coord.Metrics) objstore.Store {
	return objstore.Bounded(objstore.Observed(s, m), perAttempt)
}

// backends are where the coordinator gets identities and run topologies,
// and how its API authorises callers.
type backends struct {
	auth     coord.Authenticator
	topology coord.Topology
	authz    func(ctx context.Context, token string) error
	// identify names the user of an API token, for the history routes,
	// which brokerUser may call too; brokerUser is "" without --kube
	// (nobody posts mints).
	identify   coordapi.Identify
	brokerUser string
	// retention is what the retention sweeps ask about Runs.
	retention coord.Runs
	// runs and readAuthz back the read API; nil without --kube, which
	// does not serve it.
	runs      readapi.Runs
	readAuthz readapi.Authorizer
	// historyAuthz allows the console alone on the read API's history
	// routes; nil without --kube.
	historyAuthz readapi.HistoryAuthorizer
	// queues and queueAuthz back the queue API and the dispatch routes,
	// sweepQueues the queue sweeps; nil without --kube, which serves
	// neither and does not sweep.
	queues      queueapi.Queues
	queueAuthz  queueapi.Authorizer
	sweepQueues bucket.Queues
	// ready reports whether the API serves current answers.
	ready func() bool
	// members is the Lease membership with --kube, which run runs; nil
	// without.
	members *kube.LeaseMembers
	// failed receives an error when a background part has failed; nil
	// when nothing runs in the background.
	failed <-chan error
	// elect runs fn while this replica holds the history compactor's
	// Lease, until ctx ends; nil without --kube, where every replica
	// compacts.
	elect func(ctx context.Context, fn func(ctx context.Context)) error
}

// fileBackends reads identities and topologies from files and authorises
// API callers by the static token in c.apiTokenFile.
func fileBackends(c config) backends {
	return backends{
		auth:      coord.NewFileAuth(c.authFile),
		topology:  coord.NewFileTopology(c.topologyDir),
		retention: coord.NewFileRuns(c.topologyDir),
		authz:     tokenFileAuthz(c.apiTokenFile),
		identify:  tokenFileIdentity(c.apiTokenFile, c.operatorUser),
		ready:     func() bool { return true },
	}
}

// kubeBackends identifies node pods and API callers by TokenReview, reading
// pods straight from the API server, reads topologies from a cache of
// Runs, which runs until ctx ends, and keeps the membership by Leases. The
// read API finds a run gone from Kubernetes in the history of store. The
// API is ready once the cache has synced and the first renewal of the
// Lease has succeeded; a later failure of the API server does not make it
// unready: the replica keeps its view and its sessions.
func kubeBackends(ctx context.Context, c config, stderr io.Writer, store objstore.Store) (backends, error) {
	log.SetLogger(logr.FromSlogHandler(slog.NewTextHandler(stderr, nil)))
	cfg, err := kube.RESTConfig(c.kubeconfig, float32(c.kubeQPS), c.kubeBurst)
	if err != nil {
		return backends{}, err
	}
	scheme, err := kube.NewScheme()
	if err != nil {
		return backends{}, err
	}
	// A cached pod could lag behind the token naming it; the
	// authenticator and the caller check read the API server directly.
	direct, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return backends{}, fmt.Errorf("kube: client: %w", err)
	}
	runs, err := kube.NewRunCache(ctx, cfg, scheme)
	if err != nil {
		return backends{}, fmt.Errorf("kube: run cache: %w", err)
	}
	failed := make(chan error, 1)
	go func() {
		if err := runs.Start(ctx); err != nil {
			failed <- fmt.Errorf("kube: run cache: %w", err)
		}
	}()
	var synced atomic.Bool
	go func() { synced.Store(runs.WaitForCacheSync(ctx)) }()
	members, err := leaseMembers(cfg, scheme, c)
	if err != nil {
		return backends{}, err
	}
	access, err := newAccess(cfg, scheme)
	if err != nil {
		return backends{}, err
	}
	access.WithConsole(c.consoleUser)
	return backends{
		auth:      refusalLog{kube.NewAuthenticator(direct, names.TokenAudience), stderr},
		topology:  kube.NewTopology(runs),
		retention: kube.NewRetentionRuns(runs, direct, synced.Load),
		authz:     kube.NewCallerCheck(direct, names.TokenAudience, c.operatorUser),
		identify:  kube.NewCallerIdentity(direct, names.TokenAudience),
		// brokerUser is set with --kube alone.
		brokerUser: c.brokerUser,
		runs: kube.NewRunLookup(runs, history.NewFinder(store, c.prefix, c.historyLookBack), func(format string, a ...any) {
			fmt.Fprintf(stderr, names.Product+"-coordinator: "+format+"\n", a...)
		}),
		readAuthz:    access.Streams(),
		historyAuthz: access.History(),
		// The queue paths wait for the Queues alone; the run paths and
		// readiness never do.
		queues:      kube.NewQueueLookup(runs, runs.QueuesSynced),
		queueAuthz:  access.Queues(),
		sweepQueues: kube.NewSweepQueues(runs, direct, runs.QueuesSynced),
		// The view holds this replica from the first successful tick on.
		ready:   func() bool { return synced.Load() && len(members.View().Members()) > 0 },
		failed:  failed,
		members: members,
		elect:   compactorElection(cfg, c),
	}, nil
}

// compactorElection elects the replica that compacts history, by the
// Lease names.HistoryCompactorLease, over a client with a rate limiter of
// its own (kube.LeaseConfig).
func compactorElection(cfg *rest.Config, c config) func(ctx context.Context, fn func(ctx context.Context)) error {
	return func(ctx context.Context, fn func(ctx context.Context)) error {
		return kube.Elect(ctx, kube.LeaseConfig(cfg), kube.ElectOptions{
			Namespace: names.SystemNamespace,
			Name:      names.HistoryCompactorLease,
			Identity:  c.self.ID,
		}, fn)
	}
}

// leaseMembers is the Lease membership of this replica. It has a client
// and a rate limiter of its own (kube.LeaseConfig), never those of the
// clients made from cfg: a storm of HELLOs, each a TokenReview and a Pod
// read, must not delay the renewal of the Lease.
func leaseMembers(cfg *rest.Config, scheme *runtime.Scheme, c config) (*kube.LeaseMembers, error) {
	leases, err := client.New(kube.LeaseConfig(cfg), client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("kube: lease client: %w", err)
	}
	return kube.NewLeaseMembers(leases, kube.LeaseOptions{
		Namespace: names.SystemNamespace,
		PodName:   c.self.ID,
		PodUID:    c.podUID,
		Self:      c.self,
		Duration:  c.leaseDuration,
		Renew:     c.leaseRenew,
	}), nil
}

// newAccess is the one access reviewer of the read API (Streams) and the
// queue API (Queues). It has a client and a rate limiter of its own
// (kube.ReadAccessConfig), never those of the clients made from cfg:
// callers with made-up tokens, each a TokenReview, must not delay the
// authentication of HELLOs. Callers are reviewed for the coordinator's
// audience, like node pods; the access review is what tells them apart.
func newAccess(cfg *rest.Config, scheme *runtime.Scheme) (*kube.Access, error) {
	reviews, err := client.New(kube.ReadAccessConfig(cfg), client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("kube: read access client: %w", err)
	}
	return kube.NewAccess(reviews, names.TokenAudience, readAccessTTL, time.Now), nil
}

// readToken reads a token file; an empty one is an error.
func readToken(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return tok, nil
}

// tokenFileAuthz accepts the token in the file at path, compared in
// constant time. The file is read on every call, so a replaced token takes
// effect at once; an unreadable file makes the API unavailable.
func tokenFileAuthz(path string) func(context.Context, string) error {
	return func(_ context.Context, tok string) error {
		want, err := readToken(path)
		if err != nil {
			return fmt.Errorf("api token: %v: %w", err, coord.ErrUnavailable)
		}
		if subtle.ConstantTimeCompare([]byte(tok), []byte(want)) != 1 {
			return errors.New("api token: not accepted")
		}
		return nil
	}
}

// tokenFileIdentity is tokenFileAuthz naming the holder of the static
// token: the operator (user), the only caller without --kube.
func tokenFileIdentity(path, user string) coordapi.Identify {
	authz := tokenFileAuthz(path)
	return func(ctx context.Context, tok string) (string, error) {
		if err := authz(ctx, tok); err != nil {
			return "", err
		}
		return user, nil
	}
}

// coordinatorName names this replica in the keys of the history it
// writes: its pod's name with --kube, its member ID with --members-file,
// else the host's name.
func coordinatorName(c config) string {
	switch {
	case c.self.ID != "":
		return c.self.ID
	case c.memberID != "":
		return c.memberID
	}
	if h, err := os.Hostname(); err == nil && h != "" && !strings.ContainsAny(h, "/") {
		return h
	}
	return names.Product + "-coordinator"
}

// readAccessTTL is how long the read and queue APIs cache an access review.
const readAccessTTL = 10 * time.Second

// ownership is the coord.Ownership of a member view: a run is owned by the
// member its run key hashes to, reached at that member's shim address.
type ownership struct{ view member.View }

// An owner elsewhere without a shim address counts as a membership not
// known: never a REDIRECT to "".
func (o ownership) Owner(namespace, runUID string) (string, bool, bool) {
	m, self, ok := o.view.RunOwner(member.RunKey(namespace, runUID))
	if ok && !self && m.ShimAddr == "" {
		return "", false, false
	}
	return m.ShimAddr, self, ok
}

// ownsNamespace is coord.Config.OwnsNamespace of a member view: a
// namespace is swept by the member member.NamespaceKey hashes to; nobody
// sweeps while the membership is not known.
func ownsNamespace(view member.View) func(namespace string) bool {
	return func(namespace string) bool {
		_, self, ok := view.Owner(member.NamespaceKey(namespace))
		return ok && self
	}
}

// apiOwner is the coordapi.Owner of a member view: the owner's API address;
// an owner elsewhere without one counts as a membership not known.
func apiOwner(view member.View) coordapi.Owner {
	return func(namespace, runUID string) (string, bool, bool) {
		m, self, ok := view.RunOwner(member.RunKey(namespace, runUID))
		if ok && !self && m.APIAddr == "" {
			return "", false, false
		}
		return m.APIAddr, self, ok
	}
}

// queueRoutes is what the queue API and the dispatch routes are served
// from (apiHandler).
type queueRoutes struct {
	st     queue.Storage
	queues queueapi.Queues
	authz  queueapi.Authorizer
	opts   queueapi.Options
	rec    coordapi.QueueRecorder
	logf   func(string, ...any)
}

// apiHandler serves the coordinator API over b, redirecting requests for
// runs that owner places on another replica, an unauthenticated GET
// /readyz, which answers 503 until ready reports true, and, unless read is
// nil, the read API under names.ReadAPIPrefix, which any replica serves.
// Unless q is nil it also serves, on any replica, the queue API under
// names.QueueAPIPrefix (authorised per Queue by q.authz) and the dispatch
// routes under names.DispatchAPIPrefix, behind authz, the very check of
// the run routes: the dispatch handler has no authentication of its own,
// and exists here only inside coordapi.Authenticated. Paths under these
// prefixes go to their handlers as they came, before the mux could clean
// them: each refuses a name like ".." itself. Without them (q nil) those
// prefixes are unknown paths of the mux. Unless hist is nil it also
// serves, on any replica and never redirected, the history routes under
// coordapi.HistoryPrefix, which authorise their callers themselves.
// Unless progress is nil it also serves GET
// /v1/namespaces/{ns}/runs/{uid}/progress, which authorises its callers
// itself (coordapi.NewProgressHandler: the operator and the console) and
// redirects like the run routes; the run routes keep authz.
func apiHandler(b coordapi.Backend, authz func(context.Context, string) error, owner coordapi.Owner, ready func() bool, read http.Handler, q *queueRoutes, hist http.Handler, progress http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.Handle("/", coordapi.NewHandler(b, authz, owner))
	if progress != nil {
		// More specific than "/", so it wins for this path alone.
		mux.Handle("GET /v1/namespaces/{ns}/runs/{uid}/progress", progress)
	}
	routes := map[string]http.Handler{}
	if read != nil {
		routes[names.ReadAPIPrefix+"/"] = read
	}
	if hist != nil {
		routes[coordapi.HistoryPrefix] = hist
	}
	if q != nil {
		routes[names.QueueAPIPrefix+"/"] = queueapi.NewHandler(q.st, q.queues, q.authz, q.opts)
		routes[names.DispatchAPIPrefix+"/"] = coordapi.Authenticated(authz, coordapi.NewDispatchHandler(q.st, q.queues, q.rec, q.logf))
	}
	if len(routes) == 0 {
		return mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for prefix, h := range routes {
			if strings.HasPrefix(r.URL.Path, prefix) {
				h.ServeHTTP(w, r)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

// refusalLog logs one line for every HELLO refused for good, with the
// reason quoted (it names the pod, never the token): those its
// authenticator refuses, and those whose identity the coordinator then
// refuses itself (coord.ValidIdentity). Temporary failures, which the shim
// retries, are not logged.
type refusalLog struct {
	coord.Authenticator
	w io.Writer
}

func (a refusalLog) Authenticate(ctx context.Context, token string) (coord.Identity, error) {
	id, err := a.Authenticator.Authenticate(ctx, token)
	if err != nil && !errors.Is(err, coord.ErrUnavailable) {
		// Quoted: the reason holds names a tenant chose (an owner
		// reference's name and UID), which may carry newlines.
		fmt.Fprintf(a.w, names.Product+"-coordinator: refused a HELLO: %q\n", err.Error())
	}
	if err == nil && !coord.ValidIdentity(id) {
		reason := fmt.Sprintf("invalid identity: namespace %q, run %q, node %q, attempt %d", id.Namespace, id.RunUID, id.Node, id.Attempt)
		fmt.Fprintf(a.w, names.Product+"-coordinator: refused a HELLO: %q\n", reason)
	}
	return id, err
}
