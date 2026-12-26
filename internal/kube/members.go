package kube

import (
	"context"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"runnel.stream/runnel/internal/member"
	"runnel.stream/runnel/internal/names"
)

// Defaults of LeaseOptions.
const (
	DefaultLeaseDuration = 15 * time.Second
	DefaultLeaseRenew    = 5 * time.Second
)

// leaseDeleteTimeout bounds the deletion of the own Lease when Run ends.
const leaseDeleteTimeout = 3 * time.Second

// The client-side request limit of the client a LeaseMembers is given (see
// LeaseConfig): two requests per Renew need little, and a queue of other
// requests must never delay a renewal.
const (
	LeaseQPS   = 5
	LeaseBurst = 10
)

// LeaseConfig returns a copy of cfg with a rate limiter of its own, of
// LeaseQPS and LeaseBurst, for the client of LeaseMembers: renewals never
// wait behind the requests of the clients made from cfg.
func LeaseConfig(cfg *rest.Config) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.QPS, c.Burst = LeaseQPS, LeaseBurst
	c.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(LeaseQPS, LeaseBurst)
	return c
}

// LeaseOptions configures LeaseMembers.
type LeaseOptions struct {
	Namespace       string        // names.SystemNamespace
	PodName, PodUID string        // the Lease is named after the pod and owned by it
	Self            member.Member // ID is PodName
	Duration, Renew time.Duration // zero: 15s, 5s
	Now             func() time.Time
}

// LeaseMembers is the membership of the coordinator replicas: each holds
// one Lease in Namespace, named after its pod and labelled
// names.LabelMember, and the replicas whose Leases are alive are the
// members.
//
// A Lease is alive while its renewTime was last seen to change less than
// Duration ago by this process's clock; the first sight of a Lease counts
// as a change. The renewTime itself, written by another replica's clock,
// is never compared with this one. Time during which this process could
// not observe does not count: after a failed tick, or a gap of more than
// two Renews since the last successful list (a paused process), the gap
// between the two successful lists beyond one Renew is unobserved, and the
// age of a Lease whose renewTime has not changed is reduced by it; time
// already observed is kept, so a flaky API server cannot keep a dead peer.
// A Lease that disappears leaves at once. A Lease without a holder or without both addresses (host and
// port) is never a member.
//
// It writes and deletes only the Lease named after its own pod, and lists
// Leases by label: nothing else in the namespace (such as the operator's
// leader-election Lease) is touched.
type LeaseMembers struct {
	c   client.Client
	o   LeaseOptions
	set *member.Set

	mu sync.Mutex // serialises Tick and the deletion; guards the fields below
	// mine is the own Lease as last written; nil until the first write
	// and after a conflict, when it is read again.
	mine *coordinationv1.Lease
	seen map[string]observed // by Lease name, other replicas only
	// lastList is when the last successful list was taken (zero before
	// the first); failed is set by a failed tick since then.
	lastList time.Time
	failed   bool
	// listed is lastList for Fresh, which must not wait for m.mu.
	listed atomic.Pointer[time.Time]
	// regained counts the successful lists that ended a stale period.
	regained atomic.Uint64
}

// observed is what was last seen of another replica's Lease.
type observed struct {
	renew string    // its renewTime, as written
	at    time.Time // when this process first saw that renewTime
}

// NewLeaseMembers returns the membership of o.PodName's replica over c.
// Nothing is written until Tick or Run.
func NewLeaseMembers(c client.Client, o LeaseOptions) *LeaseMembers {
	if o.Duration <= 0 {
		o.Duration = DefaultLeaseDuration
	}
	if o.Renew <= 0 {
		o.Renew = DefaultLeaseRenew
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	o.Self.ID = o.PodName
	return &LeaseMembers{c: c, o: o, set: member.NewSet(o.PodName), seen: map[string]observed{}}
}

// View returns the membership. It is not known (Owner reports ok false)
// until a Tick has succeeded; from then on it holds this replica.
func (m *LeaseMembers) View() member.View { return m.set }

// Fresh reports whether the view is recent: the last successful list was
// taken less than Duration ago, by this process's clock (never before the
// first). A view that is not fresh is kept (View), but a member started
// since may be missing from it: whoever must not act on an incomplete view
// (the trim gate) treats it as closed.
//
// It does not wait for a Tick in flight (the gate asks it before every
// deletion request).
func (m *LeaseMembers) Fresh() bool {
	last := m.listed.Load()
	return last != nil && m.o.Now().Sub(*last) < m.o.Duration
}

// Regained counts the times the view became fresh again: the successful
// lists taken a Duration or more after the one before, by this process's
// clock. Fresh alone cannot show a stale period to someone who did not ask
// during it; a count that moved since the last look does. The first list
// is not counted (there was no view to go stale).
func (m *LeaseMembers) Regained() uint64 { return m.regained.Load() }

// Tick renews the own Lease, creating it if needed, then lists the
// membership Leases and replaces the view, all within Renew. When either
// call fails or the time runs out it returns the error and the view stays
// as it was, whatever its age.
func (m *LeaseMembers) Tick(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, m.o.Renew)
	defer cancel()
	now := m.o.Now()
	if err := m.renew(ctx, now); err != nil {
		m.failed = true
		return err
	}
	var leases coordinationv1.LeaseList
	if err := m.c.List(ctx, &leases, client.InNamespace(m.o.Namespace),
		client.MatchingLabels{names.LabelMember: "true"}); err != nil {
		m.failed = true
		return fmt.Errorf("kube: listing membership leases: %w", err)
	}
	// Blind since the last list: the gap beyond one Renew was not observed.
	var unobserved time.Duration
	if !m.lastList.IsZero() {
		gap := now.Sub(m.lastList)
		if m.failed || gap > 2*m.o.Renew {
			unobserved = max(gap-m.o.Renew, 0)
		}
	}
	// By the clock now, as Fresh reads it, not the tick's start: a list
	// that began inside the Duration and returned after it ends a stale
	// period too.
	if !m.lastList.IsZero() && m.o.Now().Sub(m.lastList) >= m.o.Duration {
		m.regained.Add(1) // before listed: whoever sees it fresh sees the count
	}
	m.failed, m.lastList = false, now
	m.listed.Store(&now)
	members := []member.Member{m.o.Self}
	present := make(map[string]bool, len(leases.Items))
	for i := range leases.Items {
		l := &leases.Items[i]
		if l.Name == m.o.PodName {
			continue
		}
		present[l.Name] = true
		renew := renewTime(l)
		ob, ok := m.seen[l.Name]
		switch {
		case !ok || ob.renew != renew:
			ob = observed{renew: renew, at: now}
		case unobserved > 0:
			ob.at = ob.at.Add(unobserved)
		}
		m.seen[l.Name] = ob
		mem, ok := leaseMember(l)
		if ok && now.Sub(ob.at) < m.o.Duration {
			members = append(members, mem)
		}
	}
	for name := range m.seen {
		if !present[name] {
			delete(m.seen, name)
		}
	}
	m.set.Replace(members)
	return nil
}

// renew writes the own Lease: one update when it was written before,
// otherwise a create, and a read then an update when a Lease of the same
// name exists (an earlier pod's of this name, or ours after a conflict),
// which is taken over.
func (m *LeaseMembers) renew(ctx context.Context, now time.Time) error {
	if m.mine != nil {
		l := m.mine.DeepCopy()
		m.fill(l, now)
		err := m.c.Update(ctx, l)
		switch {
		case err == nil:
			m.mine = l
			return nil
		case apierrors.IsNotFound(err):
			m.mine = nil // deleted under us: create it again below
		case apierrors.IsConflict(err):
			m.mine = nil // read again at the next tick
			return fmt.Errorf("kube: renewing lease %s: %w", m.o.PodName, err)
		default:
			return fmt.Errorf("kube: renewing lease %s: %w", m.o.PodName, err)
		}
	}
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: m.o.PodName, Namespace: m.o.Namespace}}
	m.fill(l, now)
	err := m.c.Create(ctx, l)
	if err == nil {
		m.mine = l
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("kube: creating lease %s: %w", m.o.PodName, err)
	}
	l = &coordinationv1.Lease{}
	if err := m.c.Get(ctx, types.NamespacedName{Namespace: m.o.Namespace, Name: m.o.PodName}, l); err != nil {
		return fmt.Errorf("kube: reading lease %s: %w", m.o.PodName, err)
	}
	m.fill(l, now)
	if err := m.c.Update(ctx, l); err != nil {
		return fmt.Errorf("kube: taking over lease %s: %w", m.o.PodName, err)
	}
	m.mine = l
	return nil
}

// fill sets what this replica states in its Lease, renewed at now.
func (m *LeaseMembers) fill(l *coordinationv1.Lease, now time.Time) {
	if l.Labels == nil {
		l.Labels = map[string]string{}
	}
	l.Labels[names.LabelMember] = "true"
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[names.AnnotationShimAddr] = m.o.Self.ShimAddr
	l.Annotations[names.AnnotationAPIAddr] = m.o.Self.APIAddr
	if len(m.o.Self.Caps) > 0 {
		l.Annotations[names.AnnotationCaps] = strings.Join(m.o.Self.Caps, ",")
	} else {
		delete(l.Annotations, names.AnnotationCaps)
	}
	// The garbage collector removes the Lease of a deleted pod. No
	// blockOwnerDeletion: that would need the pod's finalizers.
	l.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "v1", Kind: "Pod", Name: m.o.PodName, UID: types.UID(m.o.PodUID),
	}}
	holder := m.o.PodName
	secs := int32(math.Ceil(m.o.Duration.Seconds())) // for display; readers judge by their own Duration
	l.Spec.HolderIdentity = &holder
	l.Spec.LeaseDurationSeconds = &secs
	l.Spec.RenewTime = &metav1.MicroTime{Time: now}
}

// renewTime is l's renewTime as written, "" when it has none.
func renewTime(l *coordinationv1.Lease) string {
	if l.Spec.RenewTime == nil {
		return ""
	}
	return l.Spec.RenewTime.UTC().Format(time.RFC3339Nano)
}

// leaseMember is the member l describes; false unless it has a holder and
// both addresses.
func leaseMember(l *coordinationv1.Lease) (member.Member, bool) {
	m := member.Member{
		ID:       l.Name,
		ShimAddr: l.Annotations[names.AnnotationShimAddr],
		APIAddr:  l.Annotations[names.AnnotationAPIAddr],
		Caps:     parseCaps(l.Annotations[names.AnnotationCaps]),
	}
	if l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == "" || !validAddr(m.ShimAddr) || !validAddr(m.APIAddr) {
		return member.Member{}, false
	}
	return m, true
}

// parseCaps splits a Lease's capability annotation (comma-separated; a
// Lease of an older version has none), dropping empty names.
func parseCaps(v string) []string {
	var caps []string
	for c := range strings.SplitSeq(v, ",") {
		if c = strings.TrimSpace(c); c != "" {
			caps = append(caps, c)
		}
	}
	return caps
}

// validAddr reports whether addr is host:port with a host and a port from
// 1 to 65535.
func validAddr(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	return err == nil && n > 0
}

// Run ticks at once and then every Renew until ctx ends, then deletes the
// own Lease, waiting at most 3 s, removes this replica from its own view
// and returns the deletion's error. From then on the view never answers
// self: a run goes to another member, or, with none left, the membership
// is not known. A failed tick is logged and leaves the view as it was.
func (m *LeaseMembers) Run(ctx context.Context) error {
	logger := log.FromContext(ctx).WithName("lease")
	t := time.NewTicker(m.o.Renew)
	defer t.Stop()
	failing := false
	for {
		err := m.Tick(ctx)
		switch {
		case ctx.Err() != nil:
		case err != nil && !failing:
			logger.Error(err, "membership not renewed; keeping the last view")
			failing = true
		case err == nil && failing:
			logger.Info("membership renewed again")
			failing = false
		}
		select {
		case <-ctx.Done():
			err := m.deleteLease()
			m.leave()
			return err
		case <-t.C:
		}
	}
}

// leave replaces the view with the last membership without this replica.
func (m *LeaseMembers) leave() {
	m.mu.Lock()
	defer m.mu.Unlock()
	var others []member.Member
	for _, mem := range m.set.Members() {
		if mem.ID != m.o.PodName {
			others = append(others, mem)
		}
	}
	m.set.Replace(others)
}

// deleteLease deletes the own Lease as last written, so that the others
// see this replica leave at their next tick. Only the Lease this process
// wrote is deleted (by UID); none when it never wrote one.
func (m *LeaseMembers) deleteLease() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.mine == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), leaseDeleteTimeout)
	defer cancel()
	uid := m.mine.UID
	err := m.c.Delete(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: m.o.PodName, Namespace: m.o.Namespace}},
		client.Preconditions{UID: &uid})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("kube: deleting lease %s: %w", m.o.PodName, err)
	}
	m.mine = nil
	return nil
}
