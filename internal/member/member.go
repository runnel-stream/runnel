// Package member is the membership of coordinator replicas and the rendezvous
// hash that maps a key (a run, today) to the one replica that owns it.
//
// A View answers who owns a key over the current live members and tells its
// caller when the membership changes. Single is the view of a lone replica,
// Set is a view whose members are replaced by its caller (for example from
// Kubernetes Leases), and NewFile is a view read from a JSON file.
package member

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"runnel.stream/runnel/internal/names"
)

// Member is one coordinator replica.
type Member struct {
	// ID identifies the replica; it is what the hash is computed over.
	ID string `json:"id"`
	// ShimAddr is the address shims connect to.
	ShimAddr string `json:"shimAddr"`
	// APIAddr is the address of the replica's read API.
	APIAddr string `json:"apiAddr"`
	// Caps are the capabilities the replica announces (names.CapTrim, …);
	// one of an older version announces none.
	Caps []string `json:"caps,omitempty"`
}

// Has reports whether m announces cap.
func (m Member) Has(cap string) bool { return slices.Contains(m.Caps, cap) }

// AllHave reports whether every one of members announces cap; false for
// no members (a membership not known yet).
func AllHave(members []Member, cap string) bool {
	if len(members) == 0 {
		return false
	}
	for _, m := range members {
		if !m.Has(cap) {
			return false
		}
	}
	return true
}

// equalMembers reports whether a and b are the same member, capabilities
// included.
func equalMembers(a, b Member) bool {
	return a.ID == b.ID && a.ShimAddr == b.ShimAddr && a.APIAddr == b.APIAddr && slices.Equal(a.Caps, b.Caps)
}

// View is a replica's view of the membership.
type View interface {
	// Owner returns the member that owns key and whether it is this
	// replica. ok is false while the membership is not known yet, which
	// includes a membership with no members.
	Owner(key string) (m Member, self, ok bool)
	// RunOwner is Owner for a run (key is a RunKey): among the members
	// that do not announce names.CapBase, and among all members only when
	// there is none of those. A base member is the coordinator kept where
	// no pipeline runs, so a run goes to it only while no other is there.
	RunOwner(key string) (m Member, self, ok bool)
	// Members returns the current members sorted by ID. The caller may
	// modify the returned slice.
	Members() []Member
	// Changed returns a channel that is closed at the next change of the
	// view after the call. A caller waits on it, then calls Changed again;
	// to lose no change it calls Changed before it reads Members or Owner.
	Changed() <-chan struct{}
}

// Rendezvous returns the member that owns key: the one with the highest
// score, the score being the first 8 bytes, big-endian, of SHA-256 over the
// member's ID, a zero byte and key. Equal scores go to the lower ID. The
// result does not depend on the order of members, and it must not change
// between releases: it decides which replica owns every run of a live
// cluster. ok is false when there are no members.
func Rendezvous(members []Member, key string) (m Member, ok bool) {
	var best uint64
	for _, c := range members {
		s := score(c.ID, key)
		if !ok || s > best || (s == best && c.ID < m.ID) {
			m, best, ok = c, s, true
		}
	}
	return m, ok
}

func score(id, key string) uint64 {
	h := sha256.New()
	h.Write([]byte(id))
	h.Write([]byte{0})
	h.Write([]byte(key))
	return binary.BigEndian.Uint64(h.Sum(nil))
}

// RunKey is the key a run is hashed by: its namespace, "/", and its UID.
func RunKey(namespace, runUID string) string { return namespace + "/" + runUID }

// runMembers are the members a run may go to: those that do not announce
// names.CapBase, or all of members when every one does. It returns a part
// of members or members itself, never modified.
func runMembers(members []Member) []Member {
	var out []Member
	for i, m := range members {
		if m.Has(names.CapBase) {
			if out == nil {
				out = slices.Clone(members[:i])
			}
			continue
		}
		if out != nil {
			out = append(out, m)
		}
	}
	if len(out) == 0 {
		return members
	}
	return out
}

// NamespaceKey is the key a namespace is hashed by, to choose the replica
// that sweeps it: its name, which holds no "/" and so is never a RunKey.
func NamespaceKey(namespace string) string { return namespace }

// Single returns the view of a replica that is alone: it owns every key, and
// the view never changes.
func Single(self Member) View { return single{self: self, never: make(chan struct{})} }

type single struct {
	self  Member
	never chan struct{}
}

func (s single) Owner(string) (Member, bool, bool)    { return s.self, true, true }
func (s single) RunOwner(string) (Member, bool, bool) { return s.self, true, true }
func (s single) Members() []Member                    { return []Member{s.self} }
func (s single) Changed() <-chan struct{}             { return s.never }

// Set is a View whose members are replaced by its caller. It is safe for
// concurrent use. It starts with no members, so Owner reports ok false until
// the first Replace with at least one member, and again after a Replace with
// none.
type Set struct {
	selfID string

	mu      sync.RWMutex
	members []Member // sorted by compareMembers
	changed chan struct{}
}

// NewSet returns an empty Set for the replica whose ID is selfID.
func NewSet(selfID string) *Set {
	return &Set{selfID: selfID, changed: make(chan struct{})}
}

// Replace sets the members. When they are equal to the current ones, in any
// order, it does nothing; otherwise it fires Changed. members is copied.
func (s *Set) Replace(members []Member) {
	next := make([]Member, len(members))
	for i, m := range members {
		m.Caps = slices.Clone(m.Caps)
		next[i] = m
	}
	slices.SortFunc(next, compareMembers)
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.EqualFunc(next, s.members, equalMembers) {
		return
	}
	s.members = next
	close(s.changed)
	s.changed = make(chan struct{})
}

func compareMembers(a, b Member) int {
	return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.ShimAddr, b.ShimAddr), cmp.Compare(a.APIAddr, b.APIAddr),
		slices.Compare(a.Caps, b.Caps))
}

// Owner implements View.
func (s *Set) Owner(key string) (m Member, self, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok = Rendezvous(s.members, key)
	return m, ok && m.ID == s.selfID, ok
}

// RunOwner implements View.
func (s *Set) RunOwner(key string) (m Member, self, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok = Rendezvous(runMembers(s.members), key)
	return m, ok && m.ID == s.selfID, ok
}

// Members implements View.
func (s *Set) Members() []Member {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.members)
}

// Changed implements View.
func (s *Set) Changed() <-chan struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.changed
}

// NewFile returns a view read from the file at path, a JSON array of Member,
// for the replica whose ID is selfID. The file is read before NewFile
// returns and then checked every interval; it is read again when it was
// replaced or its modification time or size changed. A missing file at
// start means the membership is not known yet; it is picked up when it
// appears. A file that is missing later, unreadable, or has invalid content
// (not such an array, a member with an empty ID, or two members with one ID)
// keeps the last good members. The returned func stops the polling and
// returns once it has stopped; it may be called more than once.
func NewFile(path, selfID string, every time.Duration) (View, func()) {
	f := &file{
		Set:     NewSet(selfID),
		path:    path,
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	f.poll()
	go f.run(every)
	var once sync.Once
	return f, func() {
		once.Do(func() { close(f.done) })
		<-f.stopped
	}
}

type file struct {
	*Set
	path string
	// last is the file last read, valid or not; it is read again only once
	// it differs.
	last    os.FileInfo
	done    chan struct{}
	stopped chan struct{}
}

func (f *file) run(every time.Duration) {
	defer close(f.stopped)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-f.done:
			return
		case <-t.C:
			f.poll()
		}
	}
}

func (f *file) poll() {
	fi, err := os.Stat(f.path)
	if err != nil {
		return
	}
	if f.last != nil && os.SameFile(f.last, fi) && fi.ModTime().Equal(f.last.ModTime()) && fi.Size() == f.last.Size() {
		return
	}
	data, err := os.ReadFile(f.path)
	if err != nil {
		return
	}
	f.last = fi
	members, err := parse(data)
	if err != nil {
		return
	}
	f.Replace(members)
}

func parse(data []byte) ([]Member, error) {
	var members []Member
	if err := json.Unmarshal(data, &members); err != nil {
		return nil, fmt.Errorf("member: decode members file: %w", err)
	}
	if members == nil {
		return nil, errors.New("member: members file is not an array")
	}
	seen := make(map[string]bool, len(members))
	for _, m := range members {
		if m.ID == "" {
			return nil, errors.New("member: member with an empty id")
		}
		if seen[m.ID] {
			return nil, fmt.Errorf("member: duplicate member id %q", m.ID)
		}
		seen[m.ID] = true
	}
	return members, nil
}
