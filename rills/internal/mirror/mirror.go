// Package mirror keeps a folder and a prefix of a bucket alike: it fills the
// folder from the prefix once, and then brings what a program changes in the
// folder to the prefix, pass by pass.
//
// What is in the bucket may be all that is left of a long computation, so in
// doubt the mirror leaves an object as it is. It cannot tell a file that is
// whole from one that is still being written. It goes by these rules.
//
// While the program runs, a file, new or changed, is written to the bucket
// when it is at rest: its size and time are what a look at least 8 s ago
// found, and every look since. When passes are 10 s or more apart, a
// checkpoint is in the bucket one pass after the pass that first sees it. One
// that is removed or rewritten sooner never gets there; the log says so after
// three passes in a row. It must also stay in the folder until its upload has
// ended: a program keeps at least two, and saves less often than one upload
// takes.
//
// When the program succeeded, the last pass writes every new or changed file,
// at rest or not. When it failed or was killed, the last pass writes and
// deletes nothing, and logs the files it leaves behind. So what was written
// in about the last two intervals is not in the bucket then.
//
// An object is deleted only when all of this holds:
//   - This mirror restored or wrote it.
//   - Its file is gone: every look since one at least 8 s ago missed it. In
//     the last pass after a success it is enough that the look before missed
//     it too.
//   - Another file can stand in for it: one that is at rest and in the bucket
//     as it is, not older, and at least half as large.
//   - Nothing waits: every file is in the bucket as it is. A file that is not
//     at rest, one that cannot be opened and one whose upload failed all hold
//     every delete. So does a folder that cannot be read, and what was in it
//     counts as gone only from the next look that can read it.
//
// So a file that is appended to all the time, a log or TensorBoard events,
// holds the deletes for as long as the program runs, and so does a program
// that saves before every pass. The bucket grows meanwhile, and the log tells
// of it.
//
// What this does not protect from:
//   - A torn file. A file whose writer pauses for 8 s or gives up (a full
//     disk, a killed worker under a launcher that lives on), or that is half
//     written when the program exits 0, is uploaded torn, over a whole one of
//     the same name. Write to a name that ends in .tmp, and rename.
//   - Checkpoints of several files. Uploads and deletes go file by file. When
//     a program removes the old checkpoint first and then takes its time over
//     the new one, parts of the old one can be deleted before the new one is
//     whole. Save the new one, then remove the old.
//   - The order of times. The files of one pass are uploaded oldest first, but
//     one that is tried again ends up newer in the bucket than files written
//     after it, and restored files have the times of their objects. A program
//     should pick its checkpoint by name or step, not by time.
//   - A second writer. Uploads ask for nothing: the pod of a lost node that
//     still runs can write over an object of the same name that its
//     replacement has written since. On GCS an object is deleted only in the
//     version this process read or wrote; on S3 it goes by its name, whoever
//     wrote it last.
//
// Names that start with . or end in .tmp, and what is in folders of such
// names, are left alone. So are links and other special files.
package mirror

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"runnel.stream/runnel/rills/internal/bucket"
)

// Fetch writes every object under at, a prefix that ends in / or is empty,
// into dir, which it makes, and returns how many there were. The folders of
// a key become folders of dir; a key that ends in /, a folder marker, is
// passed over. A file gets its object's time. When any key does not name a
// file inside dir, or names one that is a folder too, nothing is written at
// all.
func Fetch(ctx context.Context, s bucket.Store, at bucket.URL, dir string) (files int, err error) {
	err = fetch(ctx, s, at, dir, func(string, fs.FileInfo) { files++ })
	return files, err
}

// fetch is Fetch; done gets the name and state of each file it wrote.
func fetch(ctx context.Context, s bucket.Store, at bucket.URL, dir string, done func(string, fs.FileInfo)) error {
	if at.Key != "" && !strings.HasSuffix(at.Key, "/") {
		return fmt.Errorf("%s: a prefix must end in /", at.Log(at.Key))
	}
	objects, err := s.List(ctx, at.Key)
	if err != nil {
		return err
	}
	names := map[string]bool{}
	files := objects[:0:0]
	for _, o := range objects {
		rel, ok := strings.CutPrefix(o.Key, at.Key)
		if !ok {
			return fmt.Errorf("%s: listed, but not under %s", at.Log(o.Key), at.Log(at.Key))
		}
		if rel == "" || strings.HasSuffix(rel, "/") {
			continue
		}
		if rel == "." || !filepath.IsLocal(rel) || path.Clean(rel) != rel {
			return fmt.Errorf("%s: its name is not a plain path inside the folder", at.Log(o.Key))
		}
		names[rel] = true
		files = append(files, o)
	}
	for _, o := range files {
		for p := path.Dir(o.Key[len(at.Key):]); p != "."; p = path.Dir(p) {
			if names[p] {
				return fmt.Errorf("%s: the prefix has it both as a file and as a folder, of %s: remove one of them",
					at.Log(at.Key+p), at.Log(o.Key))
			}
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir) // no link leads out of it
	if err != nil {
		return err
	}
	defer root.Close()
	for _, o := range files {
		rel := o.Key[len(at.Key):]
		fi, err := fetchFile(ctx, s, o, root, rel)
		var pe *fs.PathError
		if errors.As(err, &pe) {
			return fmt.Errorf("%s: the local file: %w", at.Log(o.Key), pe.Err)
		}
		if err != nil {
			return err
		}
		done(rel, fi)
	}
	return nil
}

func fetchFile(ctx context.Context, s bucket.Store, o bucket.Object, root *os.Root, rel string) (fs.FileInfo, error) {
	if err := root.MkdirAll(path.Dir(rel), 0o755); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(rel, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	err = s.Get(ctx, o.Key, f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	if !o.Updated.IsZero() {
		// A program may take the newest file for its last checkpoint.
		if err := root.Chtimes(rel, o.Updated, o.Updated); err != nil {
			return nil, err
		}
	}
	return root.Lstat(rel)
}

// Mirror mirrors one folder to one prefix. It is for one goroutine at a
// time.
type Mirror struct {
	dir   string
	s     bucket.Store
	at    bucket.URL
	logf  func(format string, args ...any)
	clock func() time.Time // time.Now, but for tests

	restored bool
	known    map[string]object // what this mirror restored or wrote, by name
	last     look
	waits    map[string]int  // passes that found a file not at rest, since its last upload
	starved  int             // passes in a row that found files not at rest and uploaded none
	held     int             // passes in a row that kept objects because files were not in the bucket
	told     map[string]bool // names of links and the like, logged already
}

// settle is how long a file must stay the same to be at rest. It is less than
// the 10 s that passes are apart at least, so that one a little early still
// finds at rest what the pass before it saw.
const settle = 8 * time.Second

// state tells one version of a file from the next.
type state struct {
	size int64
	time time.Time
}

func stateOf(fi fs.FileInfo) state { return state{fi.Size(), fi.ModTime()} }

func (s state) is(o state) bool { return s.size == o.size && s.time.Equal(o.time) }

// object is the version of a file that is in the bucket.
type object struct {
	state
	written time.Time
}

// look is what one look at the folder found.
type look struct {
	at    time.Time        // when it began
	files map[string]found // to mirror, by name
	// The files of known that this look missed, and the time of the first look
	// in a row that did. A look that could not see all misses none.
	missed map[string]time.Time
}

// found is a file of a look, and the time of the first look that found it so.
type found struct {
	state
	since time.Time
}

// gone says whether a look at a name, for a file, found none; ENOTDIR is for
// one in a folder that a file took the place of.
func gone(fi fs.FileInfo, err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || err == nil && fi.IsDir()
}

// New returns a mirror of dir to at, a prefix that ends in / or is empty.
// logf gets one line per call, without its end.
func New(dir string, s bucket.Store, at bucket.URL, logf func(format string, args ...any), opts ...Option) *Mirror {
	m := &Mirror{dir: dir, s: s, at: at, logf: logf, clock: time.Now, told: map[string]bool{}}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// Option is an option of New.
type Option func(*Mirror)

// WithClock makes now the mirror's clock, by which it tells how long a file
// has been at rest. It is for tests: without it that is time.Now.
func WithClock(now func() time.Time) Option { return func(m *Mirror) { m.clock = now } }

// restores is how often Restore begins, when objects go away meanwhile.
const restores = 3

// Restore fills the folder from the prefix, as Fetch does. The folder must be
// empty or absent. When an object goes away between the listing and its turn,
// as the last passes of a lost node's pod may cause, the folder is emptied and
// all is fetched anew. After an error the folder may hold a part of it, and no
// Pass is made: a program must not begin with that, or with nothing, and then
// write over good files.
func (m *Mirror) Restore(ctx context.Context) error {
	m.restored = false
	if there, err := os.ReadDir(m.dir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	} else if len(there) > 0 {
		return fmt.Errorf("the checkpoint folder must start empty: it holds %s", show(there[0].Name()))
	}
	for n := 1; ; n++ {
		m.known, m.waits = map[string]object{}, map[string]int{}
		err := fetch(ctx, m.s, m.at, m.dir, func(rel string, fi fs.FileInfo) {
			// The mirror does not see files it skips, so it must not take
			// them for deleted.
			if !slices.ContainsFunc(strings.Split(rel, "/"), skipped) {
				m.known[rel] = object{stateOf(fi), fi.ModTime()} // its object's time
			}
		})
		if err == nil {
			break
		}
		if !errors.Is(err, bucket.ErrNotExist) || n == restores {
			return err
		}
		if err := empty(m.dir); err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(m.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	var fail failures
	m.last = m.look(root, &fail)
	m.restored = fail.n == 0
	return fail.err()
}

// empty removes all that is in dir.
func empty(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	there, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	for _, d := range there {
		if err := root.RemoveAll(d.Name()); err != nil {
			return err
		}
	}
	return nil
}

// skipped says whether a file or folder of this name is left alone.
func skipped(name string) bool {
	return strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp")
}

// Pass brings the files that are at rest to the bucket, and deletes objects
// whose files are gone; the package's comment says when. The error names the
// first failure; all are logged. Pass(ctx, true) is FinalPass(ctx, true).
func (m *Mirror) Pass(ctx context.Context, final bool) error {
	return m.pass(ctx, final, false)
}

// FinalPass is the pass after the program ended. When it succeeded, every new
// or changed file is written, and one that changes even now is a failure.
// Otherwise the bucket stays as it is, and the files left behind are logged.
func (m *Mirror) FinalPass(ctx context.Context, succeeded bool) error {
	return m.pass(ctx, succeeded, !succeeded)
}

// pass is a pass while the program runs, or the final one after it succeeded,
// or the one after it failed.
func (m *Mirror) pass(ctx context.Context, final, failed bool) error {
	if !m.restored {
		return errors.New("the folder was not restored: nothing is mirrored")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(m.dir)
	if err != nil {
		return err // a folder that is gone is not a folder that was emptied
	}
	defer root.Close()

	var fail failures
	last, now := m.last, m.look(root, &fail)
	m.last = now
	if failed {
		m.leave(now)
		return fail.err()
	}
	maps.DeleteFunc(m.waits, func(rel string, _ int) bool { _, there := now.files[rel]; return !there })
	uploaded, waiting := 0, 0
	names := now.oldestFirst()
	for _, rel := range names {
		file := now.files[rel]
		if m.known[rel].is(file.state) {
			continue
		}
		if !final && now.at.Sub(file.since) < settle {
			m.wait(rel)
			waiting++
			continue
		}
		err := m.upload(ctx, root, rel, file.state)
		switch {
		case err == nil:
			delete(m.waits, rel)
			uploaded++
		case errors.Is(err, errGone):
			waiting++
		case errors.Is(err, bucket.ErrChanged) && !final:
			m.wait(rel)
			waiting++
		default:
			fail.add(m, rel, err)
		}
		if ctx.Err() != nil {
			return fail.stopped(ctx)
		}
	}
	if waiting == 0 || uploaded > 0 {
		m.starved = 0
	} else if m.starved++; logsAt(m.starved) {
		m.logf("nothing new has reached the bucket for %d syncs: files are removed or rewritten before they have been at rest for a sync interval, one file keeps changing, or files are removed before their upload ended", m.starved)
	}

	due := m.due(last, now, final)
	holder := fail.rel
	for _, rel := range names {
		if holder == "" && !m.known[rel].is(now.files[rel].state) {
			holder = rel
		}
	}
	if holder == "" || len(due) == 0 {
		m.held = 0
		m.deleteGone(ctx, root, due, &fail)
		if ctx.Err() != nil {
			return fail.stopped(ctx)
		}
		return fail.err()
	}
	if m.held++; logsAt(m.held) {
		m.logf("%s: not in the bucket yet: for %d passes nothing is deleted because of such files: %d objects wait for it",
			show(holder), m.held, len(due))
	}
	return fail.err()
}

// logsAt says whether something that has come n times in a row is logged: at
// the third time and whenever the count has doubled since.
func logsAt(n int) bool { return n%3 == 0 && n/3&(n/3-1) == 0 }

// wait notes that rel is not at rest.
func (m *Mirror) wait(rel string) {
	m.waits[rel]++
	if n := m.waits[rel]; logsAt(n) {
		m.logf("%s: not mirrored: %d passes found it changing: %s", show(rel), n, m.inBucket(rel))
	}
}

// inBucket says how old the object of a file is that is not in the bucket as
// it is now.
func (m *Mirror) inBucket(rel string) string {
	if o, ok := m.known[rel]; ok {
		return fmt.Sprintf("its object in the bucket is %v old", m.clock().Sub(o.written).Round(time.Second))
	}
	return "it has no object in the bucket"
}

// leaves is how many files leave names.
const leaves = 10

// leave logs the files that are not in the bucket as they are, the newest
// first.
func (m *Mirror) leave(now look) {
	n := 0
	for _, rel := range slices.Backward(now.oldestFirst()) {
		if m.known[rel].is(now.files[rel].state) {
			continue
		}
		if n++; n <= leaves {
			m.logf("%s: not mirrored: the program failed or was killed: %s", show(rel), m.inBucket(rel))
		}
	}
	if n > leaves {
		m.logf("%d more files are not mirrored", n-leaves)
	}
}

// oldestFirst are the names of the files, so that their objects are in the
// order of the files' times too.
func (l look) oldestFirst() []string {
	return slices.SortedFunc(maps.Keys(l.files), func(a, b string) int {
		return cmp.Or(l.files[a].time.Compare(l.files[b].time), strings.Compare(a, b))
	})
}

// look looks at the folder. What it cannot read is a failure.
func (m *Mirror) look(root *os.Root, fail *failures) look {
	l := look{at: m.clock(), files: map[string]found{}, missed: map[string]time.Time{}}
	whole := true
	_ = fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if rel == "." {
			if err != nil {
				whole = false
				fail.add(m, "the folder", err)
			}
			return nil
		}
		if skipped(d.Name()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		var fi fs.FileInfo
		if err == nil {
			fi, err = root.Lstat(rel)
		}
		switch {
		case gone(fi, err): // or a folder
		case err != nil:
			whole = false
			fail.add(m, rel, err)
		case !fi.Mode().IsRegular():
			if !m.told[rel] {
				m.told[rel] = true
				m.logf("%s: not mirrored: it is a link or another special file", show(rel))
			}
		case !utf8.ValidString(rel):
			// Its key would be that of another such file.
			fail.add(m, rel, errors.New("its name is not valid UTF-8"))
		default:
			file := found{stateOf(fi), l.at}
			if before, ok := m.last.files[rel]; ok && before.is(file.state) {
				file.since = before.since
			}
			l.files[rel] = file
		}
		return nil
	})
	if !whole {
		return l
	}
	for rel := range m.known {
		if _, there := l.files[rel]; !there {
			l.missed[rel] = l.at
			if since, ok := m.last.missed[rel]; ok {
				l.missed[rel] = since
			}
		}
	}
	return l
}

// errGone says that a file went away before it was read to its end.
var errGone = errors.New("went away while it was being read")

// upload writes rel, which was found as now, to the bucket.
func (m *Mirror) upload(ctx context.Context, root *os.Root, rel string, now state) error {
	// Without O_NONBLOCK a pipe that takes the file's place would hold the
	// open for good.
	f, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		if gone(root.Lstat(rel)) {
			return errGone
		}
		return err
	}
	defer f.Close()
	// check says whether the open file, and the one of its name, are still
	// what was found.
	check := func() error {
		opened, err := f.Stat()
		if err != nil {
			return err
		}
		named, err := root.Lstat(rel)
		if gone(named, err) {
			return errGone
		}
		if err != nil {
			return err
		}
		for _, fi := range []fs.FileInfo{opened, named} {
			if !stateOf(fi).is(now) {
				return bucket.ErrChanged
			}
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	if err := m.s.Put(ctx, m.at.Key+rel, f, now.size, check); err != nil {
		return err
	}
	m.known[rel] = object{now, m.clock()} // and not what the file may be by now
	return nil
}

// due are the objects to delete: their files are gone, and each has one that is
// at rest and in the bucket to keep in its stead.
func (m *Mirror) due(last, now look, final bool) []string {
	var keepers []state
	for rel, file := range now.files {
		if m.known[rel].is(file.state) && now.at.Sub(file.since) >= settle {
			keepers = append(keepers, file.state)
		}
	}
	var due []string
	for rel := range now.missed {
		old := m.known[rel]
		since, before := last.missed[rel]
		if before && (final || now.at.Sub(since) >= settle) && slices.ContainsFunc(keepers, func(k state) bool {
			return !k.time.Before(old.time) && k.size >= old.size-old.size/2
		}) {
			due = append(due, rel)
		}
	}
	slices.Sort(due)
	return due
}

// deleteGone deletes the objects that are due, unless their files are back.
func (m *Mirror) deleteGone(ctx context.Context, root *os.Root, due []string, fail *failures) {
	for _, rel := range due {
		if ctx.Err() != nil {
			return
		}
		if !gone(root.Lstat(rel)) {
			continue
		}
		err := m.s.Delete(ctx, m.at.Key+rel)
		if errors.Is(err, bucket.ErrReplaced) {
			m.logf("%s: its object stays: %v", show(rel), bucket.ErrReplaced)
		} else if err != nil {
			fail.add(m, rel, err)
			continue
		}
		delete(m.known, rel) // if the file comes back it is new
	}
}

// failures are those of one pass.
type failures struct {
	first error
	rel   string // its file
	n     int
}

func (f *failures) add(m *Mirror, rel string, err error) {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		err = pe.Err // its path may break the log line
	}
	err = fmt.Errorf("%s: %w", show(rel), err)
	m.logf("%v", err)
	if f.n++; f.n == 1 {
		f.first, f.rel = err, rel
	}
}

func (f *failures) err() error {
	if f.n > 1 {
		return fmt.Errorf("%w (and %d more failed)", f.first, f.n-1)
	}
	return f.first
}

// stopped is the error of a pass that the end of ctx cut short.
func (f *failures) stopped(ctx context.Context) error {
	if f.n > 0 {
		return f.err()
	}
	return ctx.Err()
}

// show is a name for a message: quoted when it has characters that do not
// print, so that a line stays one.
func show(rel string) string {
	if !utf8.ValidString(rel) || strings.ContainsFunc(rel, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return strconv.Quote(rel)
	}
	return rel
}
