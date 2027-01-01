package member

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"runnel.stream/runnel/internal/names"
)

func members(n int) []Member {
	ms := make([]Member, n)
	for i := range ms {
		id := fmt.Sprintf("coordinator-%d", i)
		ms[i] = Member{ID: id, ShimAddr: id + ":7000", APIAddr: id + ":7001"}
	}
	return ms
}

func keys(n int) []string {
	ks := make([]string, n)
	for i := range ks {
		ks[i] = RunKey("ns", fmt.Sprintf("run-%05d", i))
	}
	return ks
}

func owners(t *testing.T, ms []Member, ks []string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(ks))
	for _, k := range ks {
		m, ok := Rendezvous(ms, k)
		if !ok {
			t.Fatalf("Rendezvous(%d members, %q): ok false", len(ms), k)
		}
		out[k] = m.ID
	}
	return out
}

func TestRunKey(t *testing.T) {
	if got := RunKey("team-a", "uid-1"); got != "team-a/uid-1" {
		t.Fatalf("RunKey = %q", got)
	}
}

func TestRendezvousNoMembers(t *testing.T) {
	if _, ok := Rendezvous(nil, "k"); ok {
		t.Fatal("Rendezvous(nil): ok true")
	}
}

func TestRendezvousIsStable(t *testing.T) {
	ms := members(5)
	shuffled := []Member{ms[3], ms[0], ms[4], ms[2], ms[1]}
	reversed := []Member{ms[4], ms[3], ms[2], ms[1], ms[0]}
	ks := keys(1000)
	want := owners(t, ms, ks)
	for _, in := range [][]Member{shuffled, reversed} {
		if got := owners(t, in, ks); !reflect.DeepEqual(got, want) {
			t.Fatal("owners depend on the order of the members")
		}
	}
}

func TestRendezvousMovesOnlyAffectedKeys(t *testing.T) {
	ms := members(6)
	five, six := ms[:5], ms
	ks := keys(10000)
	before := owners(t, five, ks)

	// Removing coordinator-2 moves exactly the keys it owned.
	var without []Member
	for _, m := range five {
		if m.ID != "coordinator-2" {
			without = append(without, m)
		}
	}
	after := owners(t, without, ks)
	for _, k := range ks {
		moved := before[k] != after[k]
		if owned := before[k] == "coordinator-2"; moved != owned {
			t.Fatalf("key %q: owner %s -> %s after removing coordinator-2", k, before[k], after[k])
		}
	}

	// Adding coordinator-5 moves keys only to it, between 10% and 25% of them.
	after = owners(t, six, ks)
	moved := 0
	for _, k := range ks {
		if before[k] == after[k] {
			continue
		}
		if after[k] != "coordinator-5" {
			t.Fatalf("key %q: owner %s -> %s after adding coordinator-5", k, before[k], after[k])
		}
		moved++
	}
	if moved < len(ks)/10 || moved > len(ks)/4 {
		t.Fatalf("adding a member moved %d of %d keys, want 10%%..25%%", moved, len(ks))
	}
}

func TestRendezvousSpread(t *testing.T) {
	ms := members(5)
	ks := keys(10000)
	count := map[string]int{}
	for _, id := range owners(t, ms, ks) {
		count[id]++
	}
	for _, m := range ms {
		if n := count[m.ID]; n < len(ks)*15/100 || n > len(ks)*25/100 {
			t.Errorf("%s owns %d of %d keys, want 15%%..25%%", m.ID, n, len(ks))
		}
	}
}

// TestRendezvousGolden pins the hash. The expected owners were computed once
// (and checked with shasum -a 256 over "ID\x00key") and written here as
// literals. Changing them changes the owner of runs on every live cluster at
// upgrade: every run whose owner changes is moved at once.
func TestRendezvousGolden(t *testing.T) {
	ms := members(3)
	for key, want := range map[string]string{
		"default/0b6f3f1e-1c2d-4e5f-8a9b-000000000001": "coordinator-0",
		"team-a/run-7": "coordinator-1",
		"y":            "coordinator-2",
	} {
		m, ok := Rendezvous(ms, key)
		if !ok || m.ID != want {
			t.Errorf("Rendezvous(%q) = %q, %v; want %q", key, m.ID, ok, want)
		}
	}
}

func TestSingle(t *testing.T) {
	self := Member{ID: "me", ShimAddr: "s", APIAddr: "a"}
	v := Single(self)
	m, isSelf, ok := v.Owner("any")
	if !ok || !isSelf || !reflect.DeepEqual(m, self) {
		t.Fatalf("Owner = %+v, %v, %v", m, isSelf, ok)
	}
	if got := v.Members(); !reflect.DeepEqual(got, []Member{self}) {
		t.Fatalf("Members = %+v", got)
	}
	select {
	case <-v.Changed():
		t.Fatal("Single's Changed closed")
	default:
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestSetChangedFiresOnceForEqualReplace(t *testing.T) {
	s := NewSet("coordinator-1")
	ms := members(3)
	ch := s.Changed()
	s.Replace(ms)
	if !closed(ch) {
		t.Fatal("first Replace did not fire Changed")
	}
	ch = s.Changed()
	if closed(ch) {
		t.Fatal("new Changed channel is already closed")
	}
	s.Replace([]Member{ms[2], ms[0], ms[1]}) // same set, other order
	if closed(ch) {
		t.Fatal("Replace with an equal set fired Changed")
	}
	s.Replace(ms[:2])
	if !closed(ch) {
		t.Fatal("Replace with a smaller set did not fire Changed")
	}
	if got := s.Members(); !reflect.DeepEqual(got, ms[:2]) {
		t.Fatalf("Members = %+v", got)
	}
	m, self, ok := s.Owner("team-a/run-7")
	if !ok || !self || m.ID != "coordinator-1" {
		t.Fatalf("Owner = %+v, %v, %v", m, self, ok)
	}
}

func TestSetChangedSeveralWaiters(t *testing.T) {
	s := NewSet("a")
	ch1, ch2 := s.Changed(), s.Changed()
	done := make(chan struct{})
	for _, ch := range []<-chan struct{}{ch1, ch2} {
		go func() { <-ch; done <- struct{}{} }()
	}
	s.Replace([]Member{{ID: "a"}})
	for range 2 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("a waiter was not woken")
		}
	}
}

func TestSetReplaceCopiesInput(t *testing.T) {
	s := NewSet("a")
	in := []Member{{ID: "b"}, {ID: "a"}}
	s.Replace(in)
	in[0].ID = "zzz"
	if got := s.Members(); !reflect.DeepEqual(got, []Member{{ID: "a"}, {ID: "b"}}) {
		t.Fatalf("Members = %+v", got)
	}
	got := s.Members()
	got[0].ID = "mutated"
	if s.Members()[0].ID != "a" {
		t.Fatal("Members returned the internal slice")
	}
}

// TestOwnerUnknownBeforeFirstReplace: Owner reports ok false until a Replace
// with at least one member, and again after a Replace with none.
func TestOwnerUnknownBeforeFirstReplace(t *testing.T) {
	s := NewSet("a")
	if _, _, ok := s.Owner("k"); ok {
		t.Fatal("Owner ok before the first Replace")
	}
	if got := s.Members(); len(got) != 0 {
		t.Fatalf("Members = %+v", got)
	}
	s.Replace([]Member{{ID: "a"}})
	if _, self, ok := s.Owner("k"); !ok || !self {
		t.Fatalf("Owner after Replace: self %v ok %v", self, ok)
	}
	s.Replace(nil)
	if _, _, ok := s.Owner("k"); ok {
		t.Fatal("Owner ok after Replace with no members")
	}
}

// writeMembers replaces path by rename, as writers of the members file do.
func writeMembers(t *testing.T, path, content string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("Changed did not fire: %s", what)
	}
}

const pollEvery = 5 * time.Millisecond

func TestFileReloads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "members.json")
	v, stop := NewFile(path, "b", pollEvery)
	defer stop()

	// A missing file means the membership is not known yet.
	if _, _, ok := v.Owner("k"); ok {
		t.Fatal("Owner ok with no file")
	}
	ch := v.Changed()
	writeMembers(t, path, `[{"id":"b","shimAddr":"b:1","apiAddr":"b:2"}]`)
	waitClosed(t, ch, "file appeared")
	m, self, ok := v.Owner("k")
	if !ok || !self || !reflect.DeepEqual(m, Member{ID: "b", ShimAddr: "b:1", APIAddr: "b:2"}) {
		t.Fatalf("Owner = %+v, %v, %v", m, self, ok)
	}

	ch = v.Changed()
	writeMembers(t, path, `[{"id":"c","shimAddr":"c:1","apiAddr":"c:2"},{"id":"a","shimAddr":"a:1","apiAddr":"a:2"}]`)
	waitClosed(t, ch, "file rewritten")
	want := []Member{{ID: "a", ShimAddr: "a:1", APIAddr: "a:2"}, {ID: "c", ShimAddr: "c:1", APIAddr: "c:2"}}
	if got := v.Members(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Members = %+v", got)
	}
	if _, self, _ := v.Owner("k"); self {
		t.Fatal("b owns a key after leaving the members")
	}
}

func TestFileKeepsLastGoodOnGarbage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "members.json")
	good := []Member{{ID: "a", ShimAddr: "a:1", APIAddr: "a:2"}}
	writeMembers(t, path, `[{"id":"a","shimAddr":"a:1","apiAddr":"a:2"}]`)
	v, stop := NewFile(path, "a", pollEvery)
	defer stop()

	// The file is read before NewFile returns.
	if got := v.Members(); !reflect.DeepEqual(got, good) {
		t.Fatalf("Members = %+v", got)
	}
	ch := v.Changed()
	for _, bad := range []string{
		"not json",
		`[{"id":"a"},{"id":"a"}]`, // duplicate ID
		`[{"id":""}]`,             // empty ID
		"",                        // missing file, written below by removal
	} {
		if bad == "" {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		} else {
			writeMembers(t, path, bad)
		}
		time.Sleep(10 * pollEvery)
		if closed(ch) {
			t.Fatalf("Changed fired for %q", bad)
		}
		if got := v.Members(); !reflect.DeepEqual(got, good) {
			t.Fatalf("after %q: Members = %+v", bad, got)
		}
	}

	writeMembers(t, path, `[{"id":"b","shimAddr":"b:1","apiAddr":"b:2"}]`)
	waitClosed(t, ch, "good content after garbage")
	if got := v.Members(); !reflect.DeepEqual(got, []Member{{ID: "b", ShimAddr: "b:1", APIAddr: "b:2"}}) {
		t.Fatalf("Members = %+v", got)
	}
}

func TestFileStopWaitsForPoller(t *testing.T) {
	path := filepath.Join(t.TempDir(), "members.json")
	v, stop := NewFile(path, "a", pollEvery)
	stop()
	stop() // a second call is harmless
	writeMembers(t, path, `[{"id":"a"}]`)
	time.Sleep(10 * pollEvery)
	if _, _, ok := v.Owner("k"); ok {
		t.Fatal("the file was read after stop returned")
	}
}

func TestAllHave(t *testing.T) {
	trim := Member{ID: "a", Caps: []string{"x", "trim"}}
	old := Member{ID: "b"}
	if AllHave(nil, "trim") {
		t.Fatal("AllHave of no members")
	}
	if !AllHave([]Member{trim}, "trim") || AllHave([]Member{trim, old}, "trim") || AllHave([]Member{trim}, "y") {
		t.Fatal("AllHave wrong")
	}
}

// TestSetReplaceCaps: a change of a member's capabilities is a change.
func TestSetReplaceCaps(t *testing.T) {
	s := NewSet("a")
	s.Replace([]Member{{ID: "a"}})
	ch := s.Changed()
	s.Replace([]Member{{ID: "a"}})
	if closed(ch) {
		t.Fatal("equal Replace fired")
	}
	caps := []string{"trim"}
	s.Replace([]Member{{ID: "a", Caps: caps}})
	if !closed(ch) {
		t.Fatal("caps change did not fire")
	}
	caps[0] = "changed"
	if got := s.Members()[0].Caps; !reflect.DeepEqual(got, []string{"trim"}) {
		t.Fatalf("Replace kept the caller's slice: %v", got)
	}
}

// TestFileCaps: the members file gives each member's capabilities; a
// member without the field has none.
func TestFileCaps(t *testing.T) {
	path := filepath.Join(t.TempDir(), "members.json")
	writeMembers(t, path, `[{"id":"a","shimAddr":"a:1","apiAddr":"a:2","caps":["trim"]},{"id":"b","shimAddr":"b:1","apiAddr":"b:2"}]`)
	v, stop := NewFile(path, "a", time.Hour)
	defer stop()
	ms := v.Members()
	if len(ms) != 2 || !ms[0].Has("trim") || len(ms[1].Caps) != 0 || AllHave(ms, "trim") {
		t.Fatalf("Members = %+v", ms)
	}
}

// A run goes to a member that is not the base one; to the base one only
// while it is alone; and a namespace goes to any member.
func TestRunOwnerLeavesTheBaseMemberOut(t *testing.T) {
	base := Member{ID: "runnel-coordinator-base-1", Caps: []string{names.CapTrim, names.CapBase}}
	w1 := Member{ID: "runnel-coordinator-a", Caps: []string{names.CapTrim}}
	w2 := Member{ID: "runnel-coordinator-b", Caps: []string{names.CapTrim}}

	s := NewSet(base.ID)
	s.Replace([]Member{base})
	m, self, ok := s.RunOwner(RunKey("ns", "uid-1"))
	if !ok || !self || m.ID != base.ID {
		t.Fatalf("alone, the base member owns a run: %v %v %v", m, self, ok)
	}

	s.Replace([]Member{base, w1, w2})
	var toBase, nsToBase int
	seen := map[string]int{}
	for i := 0; i < 400; i++ {
		key := RunKey("ns", fmt.Sprintf("uid-%d", i))
		m, self, ok := s.RunOwner(key)
		if !ok || self || m.ID == base.ID {
			toBase++
		}
		seen[m.ID]++
		// The same answer as a rendezvous over the two others alone.
		want, _ := Rendezvous([]Member{w1, w2}, key)
		if m.ID != want.ID {
			t.Fatalf("%s: owner %s, want %s", key, m.ID, want.ID)
		}
		if m, _, _ := s.Owner(NamespaceKey(fmt.Sprintf("ns-%d", i))); m.ID == base.ID {
			nsToBase++
		}
	}
	if toBase != 0 {
		t.Errorf("%d of 400 runs went to the base member beside two others", toBase)
	}
	if seen[w1.ID] == 0 || seen[w2.ID] == 0 {
		t.Errorf("runs not spread over the others: %v", seen)
	}
	if nsToBase == 0 {
		t.Error("no namespace went to the base member: it sweeps as any member does")
	}

	// Members are not modified by the filter.
	if got := s.Members(); len(got) != 3 {
		t.Errorf("members after RunOwner: %v", got)
	}
	s.Replace(nil)
	if _, _, ok := s.RunOwner(RunKey("ns", "uid-1")); ok {
		t.Error("no members: a run has no owner")
	}
}
