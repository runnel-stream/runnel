package queue

import (
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestKeysRoundTrip(t *testing.T) {
	for _, prefix := range []string{"", "runnel", "a/b"} {
		k := Keys{Prefix: prefix, Namespace: "ns", QueueUID: "uid-1"}
		root := k.Root()
		if strings.HasPrefix(root, "/") || strings.Contains(root, "//") || !strings.HasSuffix(root, "/") {
			t.Fatalf("prefix %q: root %q", prefix, root)
		}
		if !strings.HasSuffix(root, "ns/queues/uid-1/") {
			t.Fatalf("prefix %q: root %q", prefix, root)
		}
		id := ItemID("k")
		life := "0123456789abcdef"
		at := time.UnixMilli(1732000000123)

		for _, seq := range []int{0, 1, 10, 4567} {
			for _, retry := range []bool{false, true} {
				key := k.Ready(at, retry, id, life, seq)
				if !strings.HasPrefix(key, k.ReadyDir()) {
					t.Fatalf("ready key %q outside %q", key, k.ReadyDir())
				}
				kind := "w"
				if retry {
					kind = "r"
				}
				if want := k.ReadyDir() + "1732000000123-" + kind + "-" + id + "-" + life + "-" + strconv.Itoa(seq); key != want {
					t.Fatalf("Ready = %q, want %q", key, want)
				}
				gotAt, gotRetry, gotID, gotLife, gotSeq, ok := k.ParseReady(key)
				if !ok || !gotAt.Equal(at) || gotRetry != retry || gotID != id || gotLife != life || gotSeq != seq {
					t.Fatalf("ParseReady(%q) = %v %v %q %q %d %v", key, gotAt, gotRetry, gotID, gotLife, gotSeq, ok)
				}
			}
		}

		for _, attempt := range []int{1, 9, 10, 12345} {
			key := k.Running(id, life, attempt)
			if key != k.RunningDir()+id+"-"+life+"-"+strconv.Itoa(attempt) || !strings.HasPrefix(key, k.RunningPrefix(id, life)) {
				t.Fatalf("Running = %q", key)
			}
			if got, gotLife, gotAttempt, ok := k.ParseRunning(key); !ok || got != id || gotLife != life || gotAttempt != attempt {
				t.Fatalf("ParseRunning(%q) = %q %q %d %v", key, got, gotLife, gotAttempt, ok)
			}
		}

		for _, seq := range []int{0, 1, 10, 4567} {
			for _, st := range []State{StateDone, StateFailed, StateDropped} {
				key := k.Final(st, at, id, life, seq)
				if want := k.FinalDir(st) + "1732000000123-" + id + "-" + life + "-" + strconv.Itoa(seq); key != want {
					t.Fatalf("Final = %q, want %q", key, want)
				}
				gotSt, gotAt, gotID, gotLife, gotSeq, ok := k.ParseFinal(key)
				if !ok || gotSt != st || !gotAt.Equal(at) || gotID != id || gotLife != life || gotSeq != seq {
					t.Fatalf("ParseFinal(%q) = %v %v %q %q %d %v", key, gotSt, gotAt, gotID, gotLife, gotSeq, ok)
				}
			}
		}

		if got := k.Item(id); got != root+"items/"+id {
			t.Fatalf("Item = %q", got)
		}
		if got := k.History(id, life, 1); got != k.HistoryDir(id, life)+"0000000001" || got != root+"history/"+id+"/"+life+"/0000000001" ||
			!strings.HasPrefix(got, k.HistoryRoot(id)) {
			t.Fatalf("History = %q", got)
		}
		if gotID, gotLife, gotSeq, ok := k.ParseHistory(k.History(id, life, 42)); !ok || gotID != id || gotLife != life || gotSeq != 42 {
			t.Fatalf("ParseHistory = %q %q %d %v", gotID, gotLife, gotSeq, ok)
		}
		if got := k.Expiring(id, life); got != root+"expiring/"+id+"/"+life || !strings.HasPrefix(got, k.ExpiringDir(id)) {
			t.Fatalf("Expiring = %q", got)
		}
		if gotID, gotLife, ok := k.ParseExpiring(k.Expiring(id, life)); !ok || gotID != id || gotLife != life {
			t.Fatalf("ParseExpiring = %q %q %v", gotID, gotLife, ok)
		}

		// Keys of another directory, of another queue, or malformed do not parse.
		other := Keys{Prefix: prefix, Namespace: "ns", QueueUID: "uid-2"}
		// Bad endings of "<id>-<life>-<seq>", shared by ready, running and final keys.
		il := id + "-" + life
		badSeq := []string{id, il, il + "-", il + "-01", il + "-00", il + "--1", il + "-+1", il + "-1x", il + "-1-2",
			id[:31] + "-" + life + "-1", strings.ToUpper(id) + "-" + life + "-1", id + "-" + life[:15] + "-1",
			id + "-" + strings.ToUpper(life) + "-1", id + "-1", il + "-99999999999999999999999"}
		bad := []string{
			k.Running(id, life, 1), k.Item(id), other.Ready(at, false, id, life, 0),
			k.ReadyDir() + "x", k.ReadyDir() + "1732000000123-x-" + il + "-0",
			k.ReadyDir() + "001732000000123-w-" + il + "-0",
		}
		for _, e := range badSeq {
			bad = append(bad, k.ReadyDir()+"1732000000123-w-"+e)
		}
		for _, b := range bad {
			if _, _, _, _, _, ok := k.ParseReady(b); ok {
				t.Fatalf("ParseReady(%q) accepted", b)
			}
		}
		badRunning := []string{k.Ready(at, false, id, life, 1), other.Running(id, life, 1), k.RunningDir() + "nothex-1",
			k.RunningDir() + il + "-0"}
		for _, e := range badSeq {
			badRunning = append(badRunning, k.RunningDir()+e)
		}
		for _, b := range badRunning {
			if _, _, _, ok := k.ParseRunning(b); ok {
				t.Fatalf("ParseRunning(%q) accepted", b)
			}
		}
		badFinal := []string{k.Running(id, life, 1), k.Ready(at, false, id, life, 1), root + "expiring/" + id, other.Final(StateDone, at, id, life, 1)}
		for _, e := range badSeq {
			badFinal = append(badFinal, k.FinalDir(StateDone)+"1732000000123-"+e)
		}
		for _, b := range badFinal {
			if _, _, _, _, _, ok := k.ParseFinal(b); ok {
				t.Fatalf("ParseFinal(%q) accepted", b)
			}
		}
		for _, b := range []string{k.ExpiringRoot() + id, k.Expiring(id, life) + "/x", k.ExpiringDir(id) + "nothex",
			other.Expiring(id, life), k.Item(id)} {
			if _, _, ok := k.ParseExpiring(b); ok {
				t.Fatalf("ParseExpiring(%q) accepted", b)
			}
		}
		for _, b := range []string{k.HistoryDir(id, life) + "1", k.HistoryDir(id, life) + "0000000000", k.HistoryRoot(id) + "0000000001",
			k.History(id, life, 1) + "/x", other.History(id, life, 1)} {
			if _, _, _, ok := k.ParseHistory(b); ok {
				t.Fatalf("ParseHistory(%q) accepted", b)
			}
		}
	}
}

func TestReadyKeysSortByTime(t *testing.T) {
	k := Keys{Prefix: "p", Namespace: "ns", QueueUID: "u"}
	base := time.UnixMilli(1732000000000)
	var keys []string
	var want []string
	for i := range 20 {
		at := base.Add(time.Duration(i) * 997 * time.Millisecond)
		key := k.Ready(at, i%2 == 1, RandomID(), RandomLife(), 20-i)
		want = append(want, key)
		keys = append(keys, key)
	}
	// An earlier time sorts first whatever the kind, the id and the life.
	sort.Sort(sort.Reverse(sort.StringSlice(keys)))
	sort.Strings(keys)
	for i := range keys {
		if keys[i] != want[i] {
			t.Fatalf("order at %d: %q, want %q", i, keys[i], want[i])
		}
	}
	// Times far apart, from before the epoch to beyond what thirteen digits
	// hold, sort in order and parse back.
	now := time.Now()
	life := RandomLife()
	times := []time.Time{time.Unix(-5, 0), {}, time.Unix(0, 0), time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC),
		now, now.Add(2562047 * time.Hour)}
	var prev string
	for i, at := range times {
		key := k.Ready(at, false, ItemID("x"), life, 0)
		if _, _, _, _, _, ok := k.ParseReady(key); !ok {
			t.Fatalf("time %v: ready key %q does not parse", at, key)
		}
		if _, _, _, _, _, ok := k.ParseFinal(k.Final(StateDone, at, ItemID("x"), life, 1)); !ok {
			t.Fatalf("time %v: final key does not parse", at)
		}
		if i > 0 && key < prev {
			t.Fatalf("time %v: key %q sorts before %q", at, key, prev)
		}
		prev = key
	}
	if late, nowKey := k.Ready(now.Add(2562047*time.Hour), false, ItemID("x"), life, 0), k.Ready(now, false, ItemID("x"), life, 0); late <= nowKey {
		t.Fatalf("a far time sorts before now: %q <= %q", late, nowKey)
	}
	// So do final keys by their deletion time.
	a, b := k.Final(StateDone, base, ItemID("z"), life, 99), k.Final(StateDone, base.Add(time.Millisecond), ItemID("a"), life, 1)
	if a >= b {
		t.Fatalf("final keys out of order: %q >= %q", a, b)
	}
}

func TestStateOfEntryIsUnderRoot(t *testing.T) {
	k := Keys{Prefix: "p", Namespace: "ns", QueueUID: "u"}
	item := Item{ID: ItemID("k"), Life: RandomLife(), Key: "k", PushedAt: time.UnixMilli(1732000000000)}
	_, entry := StateOf(item, nil)
	if _, _, id, life, seq, ok := k.ParseReady(k.Root() + entry); !ok || id != item.ID || life != item.Life || seq != 0 {
		t.Fatalf("entry %q does not parse as a ready key", entry)
	}
}

func TestRandomLife(t *testing.T) {
	a, b := RandomLife(), RandomLife()
	if !ValidLife(a) || !ValidLife(b) || a == b {
		t.Fatalf("lives %q %q", a, b)
	}
	for _, bad := range []string{"", "0123456789abcde", "0123456789ABCDEF", "0123456789abcdefa", "0123456789abcdeg"} {
		if ValidLife(bad) {
			t.Fatalf("ValidLife(%q)", bad)
		}
	}
}

func TestQueueDirs(t *testing.T) {
	for _, c := range []struct{ prefix, ns, want string }{
		{"", "ns", "ns/queues/"},
		{"runnel", "ns", "runnel/ns/queues/"},
		{"a/b", "team-x", "a/b/team-x/queues/"},
	} {
		if got := QueuesDir(c.prefix, c.ns); got != c.want {
			t.Errorf("QueuesDir(%q, %q) = %q, want %q", c.prefix, c.ns, got, c.want)
		}
		k := Keys{Prefix: c.prefix, Namespace: c.ns, QueueUID: "uid-1"}
		if k.Root() != c.want+"uid-1/" {
			t.Errorf("Root %q is not under QueuesDir %q", k.Root(), c.want)
		}
		ns, ok := strings.CutPrefix(k.Root(), NamespacesDir(c.prefix))
		if !ok || !strings.HasPrefix(ns, c.ns+"/") {
			t.Errorf("Root %q is not under NamespacesDir %q", k.Root(), NamespacesDir(c.prefix))
		}
	}
}

func TestParseItem(t *testing.T) {
	k := Keys{Prefix: "runnel", Namespace: "ns", QueueUID: "uid-1"}
	id := ItemID("k")
	if got, ok := k.ParseItem(k.Item(id)); !ok || got != id {
		t.Fatalf("ParseItem(%q) = %q %v", k.Item(id), got, ok)
	}
	for _, bad := range []string{k.Item("x"), k.ItemsDir(), k.Expiring(id, RandomLife()), "other/" + id} {
		if _, ok := k.ParseItem(bad); ok {
			t.Errorf("ParseItem(%q) ok", bad)
		}
	}
	life := RandomLife()
	if p := k.RunningPrefix(id, life); !strings.HasPrefix(k.Running(id, life, 3), p) || strings.HasPrefix(k.Running(id, RandomLife(), 3), p) {
		t.Errorf("RunningPrefix %q", p)
	}
}
