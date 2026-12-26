package queue

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Keys builds the object keys of one queue, all under
// <prefix>/<namespace>/queues/<queue-uid>/:
//
//	items/<id>                                  the item as pushed, with its life
//	history/<id>/<life>/<seq>                   its events, seq from 1, 10 digits
//	ready/<unix-ms>-<w|r>-<id>-<life>-<seq>          may start at or after that time;
//	                                                 w: never started or requeued, r: a retry
//	running/<id>-<life>-<attempt>                    that attempt is in flight
//	done|failed|dropped/<unix-ms>-<id>-<life>-<seq>  finished; may be deleted after that time
//	expiring/<id>/<life>                             that life is being, or was, deleted
//
// Times are milliseconds since the Unix epoch in 13 digits, so that keys of
// one directory sort by time.
//
// <life> names one life of the item: the push that created items/<id>
// chose it at random (Item.Life), and a life never returns. items/<id> is
// the only name two lives of an item share (its creation is what makes a
// key one item); every other name carries its life, so whatever an old
// life writes or deletes late can only touch the old life's names.
//
// <seq> is the sequence number of the history event that put the item in
// that state (ended, requeued, dropped), in decimal without padding; 0 for
// a pushed item with no history. An entry name belongs to exactly one event
// of one life's history (or to its push, seq 0): ready and final entries
// carry that event's seq, a running entry the attempt of its started event.
// A name that is once wrong is never right again, so an entry that
// disagrees with a history read after it was listed may be deleted.
type Keys struct{ Prefix, Namespace, QueueUID string }

const (
	itemsDir    = "items/"
	historyDir  = "history/"
	readyDir    = "ready/"
	runningDir  = "running/"
	expiringDir = "expiring/"
	seqDigits   = 10
	msDigits    = 13
	readyWait   = "w"
	readyRetry  = "r"
)

// Root is the directory holding every object of the queue. An empty prefix
// gives no leading slash.
func (k Keys) Root() string { return QueuesDir(k.Prefix, k.Namespace) + k.QueueUID + "/" }

// NamespacesDir is the directory whose subdirectories are the namespaces
// of a store under prefix: "<prefix>/", or "" for an empty prefix.
func NamespacesDir(prefix string) string {
	if prefix == "" {
		return ""
	}
	return prefix + "/"
}

// QueuesDir is the directory whose subdirectories are the queues of
// namespace, named by their UID: the Root of each without its UID.
func QueuesDir(prefix, namespace string) string {
	return NamespacesDir(prefix) + namespace + "/queues/"
}

func (k Keys) ItemsDir() string      { return k.Root() + itemsDir }
func (k Keys) Item(id string) string { return k.Root() + itemsDir + id }

// HistoryRoot is the directory of every life's history of item id.
func (k Keys) HistoryRoot(id string) string { return k.Root() + historyDir + id + "/" }

// HistoryDir is the directory of the history of one life of item id.
func (k Keys) HistoryDir(id, life string) string { return k.HistoryRoot(id) + life + "/" }
func (k Keys) History(id, life string, seq int) string {
	return k.HistoryDir(id, life) + fmt.Sprintf("%0*d", seqDigits, seq)
}
func (k Keys) ReadyDir() string { return k.Root() + readyDir }
func (k Keys) Ready(at time.Time, retry bool, id, life string, seq int) string {
	return k.Root() + readyEntry(at, retry, id, life, seq)
}
func (k Keys) RunningDir() string { return k.Root() + runningDir }
func (k Keys) Running(id, life string, attempt int) string {
	return k.Root() + runningEntry(id, life, attempt)
}

// RunningPrefix is the prefix of every running/ entry of one life of
// item id.
func (k Keys) RunningPrefix(id, life string) string { return k.RunningDir() + id + "-" + life + "-" }

// ExpiringRoot is the directory of every marker of the queue.
func (k Keys) ExpiringRoot() string { return k.Root() + expiringDir }

// ExpiringDir is the directory of the markers of item id's lives.
func (k Keys) ExpiringDir(id string) string    { return k.ExpiringRoot() + id + "/" }
func (k Keys) Expiring(id, life string) string { return k.ExpiringDir(id) + life }

// ParseItem reads a key made by Item.
func (k Keys) ParseItem(key string) (id string, ok bool) {
	id, ok = strings.CutPrefix(key, k.ItemsDir())
	return id, ok && ValidID(id)
}

// ParseExpiring reads a key made by Expiring.
func (k Keys) ParseExpiring(key string) (id, life string, ok bool) {
	rest, ok := strings.CutPrefix(key, k.ExpiringRoot())
	if !ok {
		return "", "", false
	}
	id, life, ok = strings.Cut(rest, "/")
	if !ok || !ValidID(id) || !ValidLife(life) {
		return "", "", false
	}
	return id, life, true
}

// ParseHistory reads a key made by History.
func (k Keys) ParseHistory(key string) (id, life string, seq int, ok bool) {
	rest, ok := strings.CutPrefix(key, k.Root()+historyDir)
	if !ok {
		return "", "", 0, false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 3 || !ValidID(parts[0]) || !ValidLife(parts[1]) || len(parts[2]) != seqDigits ||
		strings.TrimLeft(parts[2], "0123456789") != "" {
		return "", "", 0, false
	}
	seq, err := strconv.Atoi(parts[2])
	if err != nil || seq <= 0 {
		return "", "", 0, false
	}
	return parts[0], parts[1], seq, true
}

// FinalDir is the index directory of a final state: done, failed or
// dropped. It panics on another state.
func (k Keys) FinalDir(st State) string { return k.Root() + finalDir(st) }
func (k Keys) Final(st State, deleteAfter time.Time, id, life string, seq int) string {
	return k.Root() + finalEntry(st, deleteAfter, id, life, seq)
}

// ParseReady reads a key made by Ready.
func (k Keys) ParseReady(key string) (at time.Time, retry bool, id, life string, seq int, ok bool) {
	rest, ok := strings.CutPrefix(key, k.ReadyDir())
	if !ok {
		return time.Time{}, false, "", "", 0, false
	}
	at, rest, ok = cutMillis(rest)
	if !ok {
		return time.Time{}, false, "", "", 0, false
	}
	kind, rest, ok := strings.Cut(rest, "-")
	if !ok || (kind != readyWait && kind != readyRetry) {
		return time.Time{}, false, "", "", 0, false
	}
	id, life, seq, ok = cutIDLifeNumber(rest, 0)
	if !ok {
		return time.Time{}, false, "", "", 0, false
	}
	return at, kind == readyRetry, id, life, seq, true
}

// ParseFinal reads a key made by Final.
func (k Keys) ParseFinal(key string) (st State, deleteAfter time.Time, id, life string, seq int, ok bool) {
	for _, s := range []State{StateDone, StateFailed, StateDropped} {
		rest, found := strings.CutPrefix(key, k.FinalDir(s))
		if !found {
			continue
		}
		deleteAfter, rest, ok = cutMillis(rest)
		if !ok {
			return "", time.Time{}, "", "", 0, false
		}
		id, life, seq, ok = cutIDLifeNumber(rest, 0)
		if !ok {
			return "", time.Time{}, "", "", 0, false
		}
		return s, deleteAfter, id, life, seq, true
	}
	return "", time.Time{}, "", "", 0, false
}

// ParseRunning reads a key made by Running: an id, "-", a life, "-", and
// an attempt of at least 1 in decimal without leading zeros.
func (k Keys) ParseRunning(key string) (id, life string, attempt int, ok bool) {
	rest, ok := strings.CutPrefix(key, k.RunningDir())
	if !ok {
		return "", "", 0, false
	}
	return cutIDLifeNumber(rest, 1)
}

// cutIDLifeNumber reads "<id>-<life>-<n>": an item id, a life, and a
// number of at least `least` in decimal, without leading zeros (but "0"
// itself).
func cutIDLifeNumber(s string, least int) (id, life string, n int, ok bool) {
	parts := strings.Split(s, "-")
	if len(parts) != 3 || !ValidID(parts[0]) || !ValidLife(parts[1]) {
		return "", "", 0, false
	}
	num := parts[2]
	if num == "" || strings.TrimLeft(num, "0123456789") != "" || (len(num) > 1 && num[0] == '0') {
		return "", "", 0, false
	}
	n, err := strconv.Atoi(num)
	if err != nil || n < least {
		return "", "", 0, false
	}
	return parts[0], parts[1], n, true
}

func readyEntry(at time.Time, retry bool, id, life string, seq int) string {
	kind := readyWait
	if retry {
		kind = readyRetry
	}
	return readyDir + millis(at) + "-" + kind + "-" + id + "-" + life + "-" + strconv.Itoa(seq)
}

func runningEntry(id, life string, attempt int) string {
	return runningDir + id + "-" + life + "-" + strconv.Itoa(attempt)
}

func finalDir(st State) string {
	switch st {
	case StateDone, StateFailed, StateDropped:
		return string(st) + "/"
	}
	panic(fmt.Sprintf("queue: %q is not a final state", st))
}

func finalEntry(st State, deleteAfter time.Time, id, life string, seq int) string {
	return finalDir(st) + millis(deleteAfter) + "-" + id + "-" + life + "-" + strconv.Itoa(seq)
}

// maxMillis is the largest time a key can hold, in milliseconds since the
// Unix epoch (about the year 2286). It also stands for "never".
const maxMillis = 1e13 - 1

// never is the latest time a key can hold: a record that may be deleted
// after it is never deleted.
var never = time.UnixMilli(maxMillis)

// millis is t in milliseconds since the Unix epoch, in msDigits digits; a
// time before the epoch counts as the epoch, a time after maxMillis as
// maxMillis, so that every key parses and sorts by time.
func millis(t time.Time) string {
	return fmt.Sprintf("%0*d", msDigits, min(max(t.UnixMilli(), 0), maxMillis))
}

// cutMillis reads the time and the "-" that follows it from the start of s.
func cutMillis(s string) (time.Time, string, bool) {
	ms, rest, ok := strings.Cut(s, "-")
	if !ok || len(ms) != msDigits || strings.TrimLeft(ms, "0123456789") != "" {
		return time.Time{}, "", false
	}
	n, err := strconv.ParseInt(ms, 10, 64)
	if err != nil {
		return time.Time{}, "", false
	}
	return time.UnixMilli(n), rest, true
}
