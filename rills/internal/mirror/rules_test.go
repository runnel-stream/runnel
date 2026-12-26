package mirror

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"runnel.stream/runnel/rills/internal/bucket"
)

// passes makes n passes that must not fail.
func passes(t *testing.T, f fixture, n int) {
	t.Helper()
	for range n {
		must(t, f.Pass(ctx, false))
	}
}

func (l *logged) has(parts ...string) bool {
	return slices.ContainsFunc(l.lines, func(line string) bool {
		return !slices.ContainsFunc(parts, func(p string) bool { return !strings.Contains(line, p) })
	})
}

func TestStopWhileDeleting(t *testing.T) {
	each(t, map[string]string{"ckpt/a.pt": "a", "ckpt/b.pt": "b", "ckpt/c.pt": "c"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "a.pt")
		remove(t, f.dir, "b.pt")
		passes(t, f, 1)
		stopped, cancel := context.WithCancel(ctx)
		f.hook.del = func(string) error { cancel(); return nil }
		if err := f.Pass(stopped, false); !errors.Is(err, context.Canceled) {
			t.Errorf("%v", err)
		}
		if len(f.hook.dels) != 1 {
			t.Errorf("deleted %q", f.hook.dels)
		}
	})
}

// A folder takes the place of a file, and a file that of a folder.
func TestFileAndFolder(t *testing.T) {
	each(t, map[string]string{"ckpt/a": "a", "ckpt/b/x": "x"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "a")
		write(t, f.dir, "a/y", "y")
		must(t, os.RemoveAll(filepath.Join(f.dir, "b")))
		write(t, f.dir, "b", "b")
		passes(t, f, 1)
		has(t, f, "a", "a")
		passes(t, f, 1)
		hasNot(t, f, "a")
		hasNot(t, f, "b/x")
		has(t, f, "a/y", "y")
		has(t, f, "b", "b")
		must(t, os.RemoveAll(f.dir))
		must(t, f.Restore(ctx))
		files(t, f.dir, map[string]string{"a/y": "y", "b": "b"})
	})
	each(t, map[string]string{"ckpt/a\nb": "a", "ckpt/a\nb/c/x": "x"}, func(t *testing.T, f fixture) {
		err := f.Restore(ctx)
		if err == nil || !strings.Contains(err.Error(), f.at.Log("ckpt/a\nb")+": the prefix has it both as a file and as a folder") {
			t.Errorf("%v", err)
		}
		files(t, f.dir, map[string]string{})
	})
}

func (f fixture) setTime(key string, at time.Time) {
	f.gcs.SetCreated("b", key, at)
	f.aws.SetModified("b", key, at)
}

// The newest object is the newest file.
func TestRestoreTimes(t *testing.T) {
	each(t, map[string]string{"ckpt/ckpt-9.pt": "9", "ckpt/ckpt-10.pt": "10"}, func(t *testing.T, f fixture) {
		at := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
		f.setTime("ckpt/ckpt-9.pt", at)
		f.setTime("ckpt/ckpt-10.pt", at.Add(time.Hour))
		must(t, f.Restore(ctx))
		for name, want := range map[string]time.Time{"ckpt-9.pt": at, "ckpt-10.pt": at.Add(time.Hour)} {
			fi, err := os.Stat(filepath.Join(f.dir, name))
			must(t, err)
			if !fi.ModTime().Equal(want) {
				t.Errorf("%s: %v, want %v", name, fi.ModTime(), want)
			}
		}
		passes(t, f, 1)
		must(t, f.FinalPass(ctx, true))
		if len(f.hook.puts) != 0 {
			t.Errorf("put %q", f.hook.puts)
		}
	})
}

func TestUploadsOldestFirst(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		for _, name := range []string{"ckpt-9.pt", "z/a", "ckpt-10.pt"} {
			write(t, f.dir, name, name)
		}
		passes(t, f, 2)
		if want := []string{"ckpt/ckpt-9.pt", "ckpt/z/a", "ckpt/ckpt-10.pt"}; !slices.Equal(f.hook.puts, want) {
			t.Errorf("put %q", f.hook.puts)
		}
	})
}

// The pod of a lost node goes on deleting while this one restores.
func TestRestoreWhileObjectsGo(t *testing.T) {
	each(t, map[string]string{"ckpt/1.pt": "1", "ckpt/2/x": "2", "ckpt/3.pt": "3"}, func(t *testing.T, f fixture) {
		f.hook.get = func(key string) error {
			if key == "ckpt/3.pt" {
				f.hook.get = nil
				must(t, f.hook.Store.Delete(ctx, "ckpt/2/x"))
				must(t, f.hook.Store.Delete(ctx, "ckpt/3.pt"))
				put(t, f, "4.pt", "4")
			}
			return nil
		}
		must(t, f.Restore(ctx))
		files(t, f.dir, map[string]string{"1.pt": "1", "4.pt": "4"})
		passes(t, f, 2)
		if len(f.hook.puts)+len(f.hook.dels) != 0 {
			t.Errorf("put %q, deleted %q", f.hook.puts, f.hook.dels)
		}
	})
	// Not for ever, and for no other failure.
	for _, c := range []struct {
		err   error
		tries int
	}{{fmt.Errorf("k: %w", bucket.ErrNotExist), 3}, {errors.New("refused"), 1}} {
		f := setup(t, "gs://b/ckpt/", map[string]string{"ckpt/a": "a"})
		n := 0
		f.hook.get = func(string) error { n++; return c.err }
		if err := f.Restore(ctx); !errors.Is(err, c.err) || n != c.tries {
			t.Errorf("%v after %d tries, want %d", err, n, c.tries)
		}
		if err := f.Pass(ctx, false); err == nil {
			t.Error("a pass after a failed restore")
		}
	}
}

func TestRestoreNotEmpty(t *testing.T) {
	each(t, map[string]string{"ckpt/a.pt": "a"}, func(t *testing.T, f fixture) {
		write(t, f.dir, ".x", "x")
		if err := f.Restore(ctx); err == nil || !strings.Contains(err.Error(), "must start empty") {
			t.Errorf("%v", err)
		}
		files(t, f.dir, map[string]string{".x": "x"})
		must(t, os.RemoveAll(f.dir))
		must(t, f.Restore(ctx))
		files(t, f.dir, map[string]string{"a.pt": "a"})
	})
}

// A second restore begins anew: what the first knew is not taken for
// deleted.
func TestRestoreAgain(t *testing.T) {
	each(t, map[string]string{"ckpt/a.pt": "a", "ckpt/b.pt": "b"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		must(t, os.RemoveAll(f.dir))
		must(t, f.hook.Store.Delete(ctx, "ckpt/a.pt"))
		must(t, f.Restore(ctx))
		put(t, f, "a.pt", "another writer's")
		passes(t, f, 2)
		has(t, f, "a.pt", "another writer's")
	})
}

func TestRestoreCloseFails(t *testing.T) {
	each(t, map[string]string{"ckpt/a\nb": "a"}, func(t *testing.T, f fixture) {
		f.hook.got = func(o *os.File) { o.Close() }
		err := f.Restore(ctx)
		if !errors.Is(err, os.ErrClosed) || strings.Contains(err.Error(), "\n") {
			t.Errorf("%v", err)
		}
	})
}

// The pod of a lost node does not delete what its replacement wrote. S3
// cannot be told.
func TestDeletesNotAnothersVersion(t *testing.T) {
	f := setup(t, "gs://b/ckpt/", map[string]string{"ckpt/a.pt": "a", "ckpt/b.pt": "b"})
	must(t, f.Restore(ctx))
	remove(t, f.dir, "a.pt")
	passes(t, f, 1)
	f.gcs.Put("b", "ckpt/a.pt", []byte("the other's"), "x")
	passes(t, f, 3)
	has(t, f, "a.pt", "the other's")
	if len(f.hook.dels) != 1 || len(f.log.lines) != 1 || !f.log.has("a.pt", "another writer") {
		t.Errorf("deleted %q, logged %q", f.hook.dels, f.log.lines)
	}
}

// A name with a line end stays in its line.
func TestNamesInMessages(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads every file")
	}
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "un\nread", "x")
		must(t, os.Chmod(filepath.Join(f.dir, "un\nread"), 0))
		passes(t, f, 1)
		err := f.Pass(ctx, false)
		if err == nil || err.Error() != `"un\nread": permission denied` {
			t.Errorf("%v", err)
		}
		if len(f.log.lines) != 1 || strings.Contains(f.log.lines[0], "\n") {
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

const (
	oldWhole = "OLD-OLD-OLD-OLD-OLD-OLD-OLD-OLD-OLD-OLD!"
	newWhole = "new-new-new-new-new-new-new-new-new-new!"
	torn     = "new-n"
)

// act does one step of a program: "rm a b", "mv a b", or "a text" to write a
// in place, making it if it is not there.
func act(t *testing.T, f fixture, step string) {
	t.Helper()
	w := strings.SplitN(step, " ", 3)
	switch w[0] {
	case "rm":
		for _, name := range strings.Fields(step)[1:] {
			remove(t, f.dir, name)
		}
	case "mv":
		must(t, os.Rename(filepath.Join(f.dir, w[1]), filepath.Join(f.dir, w[2])))
	default:
		overwrite(t, f.dir, w[0], w[1])
	}
}

func contents(t *testing.T, f fixture) map[string]string {
	t.Helper()
	objects, err := f.hook.Store.List(ctx, "ckpt/")
	must(t, err)
	all := map[string]string{}
	for _, o := range objects {
		all[o.Key], _ = get(t, f, strings.TrimPrefix(o.Key, "ckpt/"))
	}
	return all
}

// However a program replaces its checkpoint, whatever passes come between
// its steps, and wherever it is killed: the bucket has a whole one, and no
// torn one takes the place of a whole one.
func TestKilledAnywhere(t *testing.T) {
	for name, c := range map[string]struct {
		old   string
		steps []string
	}{
		"remove, write aside, rename": {"4.pt", []string{"rm 4.pt", "5.pt.tmp " + torn, "5.pt.tmp " + newWhole, "mv 5.pt.tmp 5.pt"}},
		"write aside, rename, remove": {"4.pt", []string{"5.pt.tmp " + torn, "5.pt.tmp " + newWhole, "mv 5.pt.tmp 5.pt", "rm 4.pt"}},
		"remove, write in place":      {"4.pt", []string{"rm 4.pt", "5.pt " + torn, "5.pt " + newWhole}},
		"write in place, remove":      {"4.pt", []string{"5.pt " + torn, "5.pt " + newWhole, "rm 4.pt"}},
		"one name, removed first":     {"latest.pt", []string{"rm latest.pt", "latest.pt " + torn, "latest.pt " + newWhole}},
		"one name, in place":          {"latest.pt", []string{"latest.pt " + torn, "latest.pt " + newWhole}},
	} {
		t.Run(name, func(t *testing.T) {
			each(t, nil, func(t *testing.T, first fixture) {
				for mask := range 1 << len(c.steps) {
					for kill := range len(c.steps) + 1 {
						f := setup(t, first.at.Scheme+"://b/ckpt/", map[string]string{"ckpt/" + c.old: oldWhole})
						check := func(when string) {
							t.Helper()
							all := contents(t, f)
							whole := 0
							for _, got := range all {
								if got == oldWhole || got == newWhole {
									whole++
								}
							}
							if whole > 0 && whole == len(all) {
								return
							}
							t.Errorf("passes %b, killed after %d, %s: the bucket holds %q", mask, kill, when, all)
						}
						must(t, f.Restore(ctx))
						for i, step := range c.steps[:kill] {
							act(t, f, step)
							if mask&(1<<i) != 0 {
								must(t, f.Pass(ctx, false))
								check("pass")
							}
						}
						must(t, f.FinalPass(ctx, false))
						check("the end")
					}
				}
			})
		})
	}
}

// U1: any file, of a new name or a known one, renamed or written in place,
// goes up at the second look that finds it the same.
func TestUploadsAtRest(t *testing.T) {
	each(t, map[string]string{"ckpt/a.pt": "one", "ckpt/b.pt": "one"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "two")
		overwrite(t, f.dir, "b.pt", "two")
		write(t, f.dir, "c.pt", "two")
		passes(t, f, 1)
		if len(f.hook.puts) != 0 {
			t.Errorf("put %q at the first look", f.hook.puts)
		}
		overwrite(t, f.dir, "b.pt", "three") // and again
		passes(t, f, 1)
		has(t, f, "a.pt", "two")
		has(t, f, "b.pt", "one")
		has(t, f, "c.pt", "two")
		passes(t, f, 1)
		has(t, f, "b.pt", "three")
		passes(t, f, 1)
		if len(f.hook.puts) != 3 {
			t.Errorf("put %q", f.hook.puts)
		}
	})
}

// Two looks that follow at once do not show a file at rest; looks in between
// do not start its time again.
func TestRestsForSettle(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "one")
		for _, after := range []time.Duration{0, 0, 4 * time.Second, 3999 * time.Millisecond} {
			*f.now = f.now.Add(after)
			must(t, f.Mirror.Pass(ctx, false))
			hasNot(t, f, "a.pt")
		}
		*f.now = f.now.Add(time.Millisecond)
		must(t, f.Mirror.Pass(ctx, false))
		has(t, f, "a.pt", "one")
	})
}

func TestRealClock(t *testing.T) {
	before := time.Now()
	at := New(t.TempDir(), nil, bucket.URL{}, t.Logf).clock()
	if at.Before(before) || at.After(time.Now()) {
		t.Errorf("the clock says %v at %v", at, before)
	}
}

// The time a look takes is not a time at rest.
func TestSlowLook(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "one")
		must(t, f.Mirror.Pass(ctx, false))
		at := f.now.Add(5 * time.Second)
		f.Mirror.clock = func() time.Time { defer func() { at = at.Add(settle) }(); return at }
		must(t, f.Mirror.Pass(ctx, false))
		hasNot(t, f, "a.pt")
	})
}

// The look of a pass that was cut short counts as any other.
func TestLookOfStoppedPass(t *testing.T) {
	each(t, map[string]string{"ckpt/3.pt": oldWhole, "ckpt/4.pt": oldWhole, "ckpt/latest.pt": "one"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "a")
		passes(t, f, 1)
		overwrite(t, f.dir, "latest.pt", "two")
		remove(t, f.dir, "3.pt")
		stopped, cancel := context.WithCancel(ctx)
		f.hook.put = func(string) error { cancel(); return nil }
		if err := f.Pass(stopped, false); !errors.Is(err, context.Canceled) {
			t.Errorf("%v", err)
		}
		f.hook.put = nil
		passes(t, f, 1)
		has(t, f, "latest.pt", "two")
		hasNot(t, f, "3.pt")
	})
}

// The size alone tells of a change, and so does the time.
func TestSizeAndTime(t *testing.T) {
	each(t, map[string]string{"ckpt/a.pt": "one", "ckpt/b.pt": "one"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		a := filepath.Join(f.dir, "a.pt")
		fi, err := os.Stat(a)
		must(t, err)
		must(t, os.WriteFile(a, []byte("longer"), 0o644))
		must(t, os.Chtimes(a, fi.ModTime(), fi.ModTime()))
		overwrite(t, f.dir, "b.pt", "TWO")
		passes(t, f, 2)
		has(t, f, "a.pt", "longer")
		has(t, f, "b.pt", "TWO")
	})
}

// U2: a program that ended well has written all it wanted to.
func TestLastMomentSave(t *testing.T) {
	for name, last := range map[string]func(f fixture) error{
		"FinalPass": func(f fixture) error { return f.FinalPass(ctx, true) },
		"Pass":      func(f fixture) error { return f.Pass(ctx, true) },
	} {
		t.Run(name, func(t *testing.T) {
			each(t, map[string]string{"ckpt/latest.pt": oldWhole, "ckpt/4.pt": oldWhole}, func(t *testing.T, f fixture) {
				must(t, f.Restore(ctx))
				remove(t, f.dir, "4.pt")
				passes(t, f, 1)
				overwrite(t, f.dir, "latest.pt", newWhole)
				write(t, f.dir, "5.pt", newWhole)
				must(t, last(f))
				has(t, f, "latest.pt", newWhole)
				has(t, f, "5.pt", newWhole)
				// Neither was at rest, so neither lets the old one go.
				has(t, f, "4.pt", oldWhole)
			})
		})
	}
}

// After a kill or a failure nothing goes up and nothing goes. What stays
// behind is named, the newest first.
func TestKilled(t *testing.T) {
	each(t, map[string]string{"ckpt/latest.pt": oldWhole, "ckpt/4.pt": oldWhole, "ckpt/gone.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "gone.pt")
		write(t, f.dir, "5.pt", newWhole)
		passes(t, f, 1)
		*f.now = f.now.Add(time.Hour)
		overwrite(t, f.dir, "latest.pt", torn)
		must(t, f.FinalPass(ctx, false))
		if len(f.hook.puts)+len(f.hook.dels) != 0 {
			t.Errorf("put %q, deleted %q", f.hook.puts, f.hook.dels)
		}
		if len(f.log.lines) != 2 || !strings.HasPrefix(f.log.lines[0], "latest.pt: not mirrored: ") || !strings.HasSuffix(f.log.lines[0], " old") ||
			!strings.HasPrefix(f.log.lines[1], "5.pt: not mirrored: ") || !strings.HasSuffix(f.log.lines[1], "no object in the bucket") {
			t.Errorf("logged %q", f.log.lines)
		}
	})
	// What it cannot read is a failure.
	if os.Getuid() != 0 {
		each(t, map[string]string{"ckpt/sub/x": "x"}, func(t *testing.T, f fixture) {
			must(t, f.Restore(ctx))
			sub := filepath.Join(f.dir, "sub")
			defer os.Chmod(sub, 0o755)
			must(t, os.Chmod(sub, 0))
			if err := f.FinalPass(ctx, false); err == nil || !strings.HasPrefix(err.Error(), "sub: ") {
				t.Errorf("%v", err)
			}
		})
	}
	// Not a line for each of thousands.
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		for i := range 13 {
			write(t, f.dir, fmt.Sprint(i, ".pt"), "x")
		}
		must(t, f.FinalPass(ctx, false))
		if n := len(f.log.lines); n != 11 || !f.log.has("12.pt: ") || !f.log.has("3.pt: ") ||
			f.log.lines[10] != "3 more files are not mirrored" {
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

// A look finds a file half written, and the program dies while that pass goes
// on. The time since is not a time at rest.
func TestKilledDuringPass(t *testing.T) {
	each(t, map[string]string{"ckpt/latest.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "big.bin", "big")
		passes(t, f, 1)
		overwrite(t, f.dir, "latest.pt", torn)
		f.hook.put = func(string) error { *f.now = f.now.Add(9 * time.Second); return nil }
		passes(t, f, 1)
		has(t, f, "big.bin", "big")
		must(t, f.FinalPass(ctx, false))
		has(t, f, "latest.pt", oldWhole)
	})
}

// However often a program starts and dies, the bucket stays as it is.
func TestCrashLoop(t *testing.T) {
	each(t, map[string]string{"ckpt/latest.pt": oldWhole, "ckpt/4.pt": oldWhole}, func(t *testing.T, f fixture) {
		for range 5 {
			must(t, os.RemoveAll(f.dir))
			must(t, f.Restore(ctx))
			remove(t, f.dir, "4.pt")
			overwrite(t, f.dir, "latest.pt", torn)
			passes(t, f, 1)
			*f.now = f.now.Add(time.Minute)
			must(t, f.FinalPass(ctx, false))
		}
		if len(f.hook.puts)+len(f.hook.dels) != 0 {
			t.Errorf("put %q, deleted %q", f.hook.puts, f.hook.dels)
		}
	})
}

// U4: a file that is never at rest is told of, ever more seldom.
func TestNeverAtRest(t *testing.T) {
	each(t, map[string]string{"ckpt/latest.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		var told []int
		for i := 1; i <= 25; i++ {
			overwrite(t, f.dir, "latest.pt", fmt.Sprint("version ", i))
			overwrite(t, f.dir, "new.pt", fmt.Sprint("version ", i))
			n := len(f.log.lines)
			passes(t, f, 1)
			if len(f.log.lines) == n+3 { // one for each, and one for the passes
				told = append(told, i)
			} else if len(f.log.lines) != n {
				t.Errorf("pass %d logged %q", i, f.log.lines[n:])
			}
		}
		has(t, f, "latest.pt", oldWhole)
		hasNot(t, f, "new.pt")
		if want := []int{3, 6, 12, 24}; !slices.Equal(told, want) {
			t.Errorf("told at %v, want %v", told, want)
		}
		// The object is of December 10, 12:00; the clock began on the 20th.
		if !f.log.has("latest.pt", "3 passes", "228h3m0s old") || !f.log.has("new.pt", "3 passes", "no object") {
			t.Errorf("logged %q", f.log.lines)
		}
		// At rest it goes up, and its count begins anew.
		n := len(f.log.lines)
		passes(t, f, 1)
		has(t, f, "latest.pt", "version 25")
		for i := range 3 {
			overwrite(t, f.dir, "latest.pt", fmt.Sprint("more ", i))
			passes(t, f, 1)
		}
		if len(f.log.lines) != n+2 || !strings.Contains(f.log.lines[n], "3m0s old") {
			t.Errorf("logged %q", f.log.lines[n:])
		}
	})
}

const starving = "nothing new has reached the bucket for %d syncs: files are removed or rewritten before they have been at rest for a sync interval, one file keeps changing, or files are removed before their upload ended"

// The only checkpoint is replaced by one of another name before each pass:
// none is ever at rest, and no name waits long enough to be told of.
func TestNothingReachesBucket(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		var want []string
		save := func(i int) {
			write(t, f.dir, fmt.Sprint(i+1, ".pt"), newWhole)
			if i > 0 {
				remove(t, f.dir, fmt.Sprint(i, ".pt"))
			}
			passes(t, f, 1)
		}
		for i := range 25 {
			save(i)
			if n := i + 1; n == 3 || n == 6 || n == 12 || n == 24 {
				want = append(want, fmt.Sprintf(starving, n))
			}
			if !slices.Equal(f.log.lines, want) {
				t.Fatalf("after %d: %q", i+1, f.log.lines)
			}
		}
		if len(f.hook.puts) != 0 || len(f.waits) != 1 {
			t.Errorf("put %q, waiting %v", f.hook.puts, f.waits)
		}
		passes(t, f, 1) // goes up
		save(25)
		save(26)
		must(t, os.Remove(filepath.Join(f.dir, "27.pt")))
		passes(t, f, 1) // nothing waits
		save(0)
		save(1)
		if !slices.Equal(f.log.lines, want) {
			t.Errorf("the count does not begin anew: %q", f.log.lines[len(want):])
		}
	})
}

// Files that change or go while they are read have not reached the bucket
// either.
func TestNothingReachesBucketInTime(t *testing.T) {
	for name, spoil := range map[string]func(t *testing.T, f fixture){
		"changes": func(t *testing.T, f fixture) { overwrite(t, f.dir, "a.pt", "two") },
		"goes": func(t *testing.T, f fixture) {
			remove(t, f.dir, "a.pt")
			write(t, f.dir, "b.pt", "two")
		},
	} {
		t.Run(name, func(t *testing.T) {
			each(t, nil, func(t *testing.T, f fixture) {
				must(t, f.Restore(ctx))
				write(t, f.dir, "a.pt", "one")
				f.hook.put = func(string) error { spoil(t, f); return nil }
				passes(t, f, 3)
				if !f.log.has(fmt.Sprintf(starving, 3)) || len(f.hook.puts) != 1 {
					t.Errorf("put %q, logged %q", f.hook.puts, f.log.lines)
				}
			})
		})
	}
	// One that did reach it counts, though another waits.
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "one")
		for i := range 4 {
			overwrite(t, f.dir, "events", fmt.Sprint(i))
			passes(t, f, 1)
		}
		has(t, f, "a.pt", "one")
		if f.log.has(fmt.Sprintf(starving, 3)) {
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

// An upload that fails is told of as that, and not as a file that changes.
func TestFailedIsNotStarved(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "1.pt", newWhole)
		passes(t, f, 1)
		f.hook.put = func(string) error { return errors.New("refused") }
		for range 5 {
			if f.Pass(ctx, false) == nil {
				t.Error("no error")
			}
		}
		if f.log.has(fmt.Sprintf(starving, 3)) || len(f.log.lines) != 5 {
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

// A name that went away and came back waits anew.
func TestWaitsAnew(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		for i := range 5 {
			if i == 2 {
				remove(t, f.dir, "a.pt")
			} else {
				write(t, f.dir, "a.pt", fmt.Sprint(i))
			}
			passes(t, f, 1)
		}
		if len(f.log.lines) != 0 {
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

// A file that changes while it is read is not written, nor one that another
// takes the place of. In the last pass of a good end that is a failure.
func TestChangesWhileRead(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, f fixture){
		"longer":    func(t *testing.T, f fixture) { overwrite(t, f.dir, "a.pt", "longer") },
		"same size": func(t *testing.T, f fixture) { overwrite(t, f.dir, "a.pt", "TWO") },
		"replaced":  func(t *testing.T, f fixture) { write(t, f.dir, "a.pt", "TWO") },
		// The name has the size and time it had, but what is read has not.
		"open one only": func(t *testing.T, f fixture) {
			p := filepath.Join(f.dir, "a.pt")
			fi, err := os.Stat(p)
			must(t, err)
			must(t, os.Rename(p, p+".tmp"))
			overwrite(t, f.dir, "a.pt.tmp", "bad")
			write(t, f.dir, "a.pt", "TWO")
			must(t, os.Chtimes(p, fi.ModTime(), fi.ModTime()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			each(t, map[string]string{"ckpt/a.pt": "old"}, func(t *testing.T, f fixture) {
				must(t, f.Restore(ctx))
				write(t, f.dir, "a.pt", "one")
				passes(t, f, 1)
				f.hook.put = func(string) error { change(t, f); return nil }
				passes(t, f, 1)
				if len(f.hook.puts) != 1 {
					t.Fatalf("put %q", f.hook.puts)
				}
				has(t, f, "a.pt", "old")
				write(t, f.dir, "a.pt", "one")
				if err := f.FinalPass(ctx, true); !errors.Is(err, bucket.ErrChanged) || !strings.HasPrefix(err.Error(), "a.pt: ") {
					t.Errorf("%v", err)
				}
				has(t, f, "a.pt", "old")
			})
		})
	}
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "one")
		f.hook.put = func(string) error { remove(t, f.dir, "a.pt"); return nil }
		must(t, f.FinalPass(ctx, true)) // no failure
		hasNot(t, f, "a.pt")
	})
}

// What is written after the check is not taken for what was uploaded.
func TestChangeAfterUpload(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "one")
		passes(t, f, 1)
		f.hook.after = func(string) { overwrite(t, f.dir, "a.pt", "two") }
		passes(t, f, 1)
		f.hook.after = nil
		has(t, f, "a.pt", "one")
		passes(t, f, 2)
		has(t, f, "a.pt", "two")
	})
}

// A pipe that takes a file's place does not hold the pass.
func TestPipeSwappedIn(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		write(t, f.dir, "a.pt", "one")
		write(t, f.dir, "b.pt", "one")
		f.hook.put = func(key string) error {
			if key == "ckpt/a.pt" {
				remove(t, f.dir, "b.pt")
				return syscall.Mkfifo(filepath.Join(f.dir, "b.pt"), 0o644)
			}
			return nil
		}
		done := make(chan error, 1)
		go func() { done <- f.FinalPass(ctx, true) }()
		select {
		case err := <-done:
			if !errors.Is(err, bucket.ErrChanged) {
				t.Errorf("%v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the pass hangs")
		}
	})
}

// D2: an object goes at the second look that misses its file, behind a
// newer whole file that is in the bucket.
func TestDeletes(t *testing.T) {
	each(t, map[string]string{"ckpt/4.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		put(t, f, "foreign.pt", "another writer's")
		write(t, f.dir, "5.pt", newWhole)
		passes(t, f, 2)
		has(t, f, "5.pt", newWhole)
		remove(t, f.dir, "4.pt")
		passes(t, f, 1)
		has(t, f, "4.pt", oldWhole)
		must(t, f.FinalPass(ctx, true)) // the last pass of a good end deletes too
		hasNot(t, f, "4.pt")
		// The last one never goes.
		remove(t, f.dir, "5.pt")
		passes(t, f, 3)
		has(t, f, "5.pt", newWhole)
		has(t, f, "foreign.pt", "another writer's")
	})
}

// Looks that follow at once do not show that a file is gone for good, however
// many they are. The end of a program that succeeded does.
func TestGoneForSettle(t *testing.T) {
	each(t, map[string]string{"ckpt/3.pt": oldWhole, "ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		*f.now = f.now.Add(time.Minute)
		remove(t, f.dir, "4.pt")
		for _, after := range []time.Duration{0, 0, 4 * time.Second, 3999 * time.Millisecond} {
			*f.now = f.now.Add(after)
			must(t, f.Mirror.Pass(ctx, false))
			has(t, f, "4.pt", oldWhole)
		}
		*f.now = f.now.Add(time.Millisecond)
		must(t, f.Mirror.Pass(ctx, false))
		hasNot(t, f, "4.pt")
		remove(t, f.dir, "3.pt")
		must(t, f.Mirror.Pass(ctx, false))
		must(t, f.Mirror.FinalPass(ctx, true))
		hasNot(t, f, "3.pt")
	})
}

// A file is no keeper for having been seen a second before the end.
func TestKeeperAtRestAtEnd(t *testing.T) {
	each(t, map[string]string{"ckpt/4.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		passes(t, f, 1)
		write(t, f.dir, "5.pt", newWhole)
		passes(t, f, 1)
		must(t, f.FinalPass(ctx, true))
		has(t, f, "5.pt", newWhole)
		has(t, f, "4.pt", oldWhole)
	})
}

// What does not let an old checkpoint go.
func TestNoKeeper(t *testing.T) {
	half := len(oldWhole) / 2
	for name, c := range map[string]struct {
		size  int
		older bool
		goes  bool
	}{
		"half as large":  {half, false, true},
		"less than half": {half - 1, false, false},
		"older":          {len(oldWhole), true, false},
	} {
		t.Run(name, func(t *testing.T) {
			each(t, map[string]string{"ckpt/4.pt": oldWhole}, func(t *testing.T, f fixture) {
				must(t, f.Restore(ctx))
				remove(t, f.dir, "4.pt")
				write(t, f.dir, "5.pt", newWhole[:c.size])
				if c.older {
					at := time.Date(2026, 12, 10, 11, 59, 59, 0, time.UTC) // the object is of 12:00
					must(t, os.Chtimes(filepath.Join(f.dir, "5.pt"), at, at))
				}
				passes(t, f, 4)
				has(t, f, "5.pt", newWhole[:c.size])
				if _, there := get(t, f, "4.pt"); there == c.goes {
					t.Errorf("4.pt is there: %v", there)
				}
			})
		})
	}
	// Of the time of the old one, as two objects of one second are on S3.
	each(t, map[string]string{"ckpt/4.pt": oldWhole, "ckpt/5.pt": newWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		passes(t, f, 2)
		hasNot(t, f, "4.pt")
	})
}

// A file that two looks found the same, but that is not in the bucket yet,
// lets nothing go.
func TestKeeperInBucket(t *testing.T) {
	each(t, map[string]string{"ckpt/4.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		write(t, f.dir, "5.pt", newWhole)
		for range 3 {
			*f.now = f.now.Add(time.Second)
			must(t, f.Mirror.Pass(ctx, false))
			hasNot(t, f, "5.pt")
			has(t, f, "4.pt", oldWhole)
		}
		passes(t, f, 1)
		has(t, f, "5.pt", newWhole)
		hasNot(t, f, "4.pt")
	})
}

// A keeper that is being rewritten is none.
func TestKeeperAtRest(t *testing.T) {
	each(t, map[string]string{"ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		for i := range 4 {
			overwrite(t, f.dir, "5.pt", newWhole+fmt.Sprint(i))
			passes(t, f, 1)
		}
		has(t, f, "4.pt", oldWhole)
		passes(t, f, 1) // at rest and uploaded
		hasNot(t, f, "4.pt")
	})
}

func TestKeepsLastThree(t *testing.T) {
	each(t, nil, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		for i := 1; i <= 10; i++ {
			name := fmt.Sprintf("%d.pt", i)
			write(t, f.dir, name+".tmp", newWhole)
			act(t, f, "mv "+name+".tmp "+name)
			if i > 3 {
				remove(t, f.dir, fmt.Sprintf("%d.pt", i-3))
			}
			for n := range 3 {
				passes(t, f, 1)
				all := contents(t, f)
				if len(all) > 4 || i > 1 && all[fmt.Sprintf("ckpt/%d.pt", i-1)] != newWhole || n > 0 && (all["ckpt/"+name] != newWhole || len(all) > 3) {
					t.Errorf("after %d, pass %d: %q", i, n+1, all)
				}
			}
		}
		if want := map[string]string{"ckpt/8.pt": newWhole, "ckpt/9.pt": newWhole, "ckpt/10.pt": newWhole}; !maps.Equal(contents(t, f), want) {
			t.Errorf("%q", contents(t, f))
		}
		if len(f.log.lines) != 0 {
			t.Errorf("logged %q", f.log.lines)
		}
	})
}

// A file that grows at every pass holds all deletes, and is told of, ever
// more seldom. The end of a program that succeeded lets them go.
func TestHeld(t *testing.T) {
	for _, end := range []string{"rest", "success"} {
		t.Run(end, func(t *testing.T) {
			each(t, map[string]string{"ckpt/3.pt": oldWhole, "ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole}, func(t *testing.T, f fixture) {
				must(t, f.Restore(ctx))
				remove(t, f.dir, "3.pt")
				remove(t, f.dir, "4.pt")
				var told []int
				// The first pass misses the files, the second would delete them.
				for i := range 26 {
					overwrite(t, f.dir, "events", strings.Repeat("event ", i+1))
					n := len(f.log.lines)
					passes(t, f, 1)
					if slices.ContainsFunc(f.log.lines[n:], func(l string) bool {
						return l == fmt.Sprintf("events: not in the bucket yet: for %d passes nothing is deleted because of such files: 2 objects wait for it", i)
					}) {
						told = append(told, i)
					}
				}
				if want := []int{3, 6, 12, 24}; !slices.Equal(told, want) {
					t.Errorf("told at %v, want %v: %q", told, want, f.log.lines)
				}
				if len(f.hook.puts)+len(f.hook.dels) != 0 {
					t.Errorf("put %q, deleted %q", f.hook.puts, f.hook.dels)
				}
				if end == "rest" {
					passes(t, f, 1)
				} else {
					overwrite(t, f.dir, "events", "the end")
					must(t, f.FinalPass(ctx, true))
					has(t, f, "events", "the end")
				}
				hasNot(t, f, "3.pt")
				hasNot(t, f, "4.pt")
				has(t, f, "5.pt", oldWhole)
				// The count begins anew, and only when there is what to delete.
				write(t, f.dir, "6.pt", oldWhole)
				passes(t, f, 2)
				n := len(f.log.lines)
				for i := range 4 {
					overwrite(t, f.dir, "events", fmt.Sprint("more ", i))
					passes(t, f, 1)
				}
				remove(t, f.dir, "5.pt")
				for i := range 4 {
					overwrite(t, f.dir, "events", fmt.Sprint("and more ", i))
					passes(t, f, 1)
				}
				held := slices.DeleteFunc(slices.Clone(f.log.lines[n:]), func(l string) bool { return !strings.Contains(l, "nothing is deleted") })
				if len(held) != 1 || !strings.Contains(held[0], "for 3 passes") || !strings.Contains(held[0], ": 1 objects") {
					t.Errorf("logged %q", held)
				}
			})
		})
	}
}

// A checkpoint of several files. Whatever passes come between the steps, in
// whatever time, and wherever the program is killed, all of the old one or all
// of the new one is in the bucket.
func TestSeveralFiles(t *testing.T) {
	saveFirst := []string{"n1 " + newWhole, "n2 " + torn, "n2 " + newWhole, "rm o1", "rm o2"}
	for name, c := range map[string]struct {
		old, new []string
		steps    []string
		always   bool          // a pass after each step, not only after some
		gap      time.Duration // between two passes
	}{
		"save first, 5 s":     {[]string{"o1", "o2"}, []string{"n1", "n2"}, saveFirst, false, 5 * time.Second},
		"save first, at once": {[]string{"o1", "o2"}, []string{"n1", "n2"}, saveFirst, false, time.Millisecond},
		// With two passes between n1 and n2, or between the removals, this one
		// is not safe.
		"remove first": {[]string{"o1", "o2", "o3"}, []string{"n1", "n2", "n3"},
			[]string{"rm o1 o2 o3", "n1 " + newWhole, "n2 " + newWhole, "n3 " + newWhole}, true, time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			each(t, nil, func(t *testing.T, first fixture) {
				for mask := range 1 << len(c.steps) {
					if c.always && mask != 1<<len(c.steps)-1 {
						continue
					}
					for kill := range len(c.steps) + 1 {
						objects := map[string]string{}
						for _, o := range c.old {
							objects["ckpt/"+o] = oldWhole
						}
						f := setup(t, first.at.Scheme+"://b/ckpt/", objects)
						check := func(when string) {
							t.Helper()
							all := contents(t, f)
							whole := func(names []string, want string) bool {
								return !slices.ContainsFunc(names, func(n string) bool { return all["ckpt/"+n] != want })
							}
							if !whole(c.old, oldWhole) && !whole(c.new, newWhole) {
								t.Errorf("passes %b, killed after %d, %s: the bucket holds %q", mask, kill, when, all)
							}
						}
						pass := func() {
							*f.now = f.now.Add(c.gap)
							must(t, f.Mirror.Pass(ctx, false))
							check("pass")
						}
						must(t, f.Restore(ctx))
						for i, step := range c.steps[:kill] {
							act(t, f, step)
							if mask&(1<<i) != 0 {
								pass()
							}
						}
						if kill == len(c.steps) {
							for range 5 {
								pass()
							}
						}
						must(t, f.FinalPass(ctx, false))
						check("the end")
					}
				}
			})
		})
	}
}

// A program that begins with an empty folder and small files keeps the old
// checkpoints until it has a whole one of its own.
func TestBeginsEmpty(t *testing.T) {
	old := map[string]string{"ckpt/1/a": oldWhole, "ckpt/1/b": oldWhole, "ckpt/2/a": oldWhole, "ckpt/2/b": oldWhole}
	each(t, old, func(t *testing.T, f fixture) {
		oldStay := func() {
			t.Helper()
			for key, want := range old {
				has(t, f, strings.TrimPrefix(key, "ckpt/"), want)
			}
		}
		must(t, f.Restore(ctx))
		must(t, os.Rename(f.dir, f.dir+".old"))
		must(t, os.Mkdir(f.dir, 0o755))
		passes(t, f, 3)
		write(t, f.dir, "args.json", "{}")
		passes(t, f, 3)
		has(t, f, "args.json", "{}")
		oldStay()
		write(t, f.dir, "3/a", newWhole)
		passes(t, f, 1)
		oldStay()
		write(t, f.dir, "3/b", newWhole)
		passes(t, f, 1)
		has(t, f, "3/a", newWhole)
		oldStay()
		passes(t, f, 1)
		if want := map[string]string{"ckpt/args.json": "{}", "ckpt/3/a": newWhole, "ckpt/3/b": newWhole}; !maps.Equal(contents(t, f), want) {
			t.Errorf("%q", contents(t, f))
		}
	})
}

// A failed upload holds all deletes, though its file is gone by the end of
// the pass.
func TestDeletesNotAfterFailure(t *testing.T) {
	each(t, map[string]string{"ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		write(t, f.dir, "6.pt", newWhole)
		write(t, f.dir, "7.pt", newWhole)
		passes(t, f, 1)
		f.hook.put = func(key string) error {
			remove(t, f.dir, strings.TrimPrefix(key, "ckpt/"))
			return errors.New("refused")
		}
		err := f.Pass(ctx, false)
		if err == nil || err.Error() != "6.pt: refused (and 1 more failed)" || !f.log.has("7.pt: refused") {
			t.Errorf("%v, logged %q", err, f.log.lines)
		}
		has(t, f, "4.pt", oldWhole)
		f.hook.put = nil
		passes(t, f, 1)
		hasNot(t, f, "4.pt")
	})
}

// A file that cannot be read holds deletes too.
func TestDeletesNotBesideUnreadable(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads every file")
	}
	each(t, map[string]string{"ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		write(t, f.dir, "secret", "x")
		must(t, os.Chmod(filepath.Join(f.dir, "secret"), 0))
		passes(t, f, 1)
		for range 3 {
			if err := f.Pass(ctx, false); err == nil || err.Error() != "secret: permission denied" {
				t.Errorf("%v", err)
			}
		}
		has(t, f, "4.pt", oldWhole)
		if !f.log.has("secret: not in the bucket yet", "3 passes", "1 objects") {
			t.Errorf("logged %q", f.log.lines)
		}
		must(t, os.Chmod(filepath.Join(f.dir, "secret"), 0o600))
		passes(t, f, 1)
		hasNot(t, f, "4.pt")
	})
}

// A file in a folder that cannot be read is not missing, in this look or in
// the one before.
func TestDeletesNotUnread(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads every folder")
	}
	each(t, map[string]string{"ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole, "ckpt/sub/x": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		sub := filepath.Join(f.dir, "sub")
		defer os.Chmod(sub, 0o755)
		remove(t, f.dir, "4.pt")
		passes(t, f, 1)
		must(t, os.Chmod(sub, 0))
		for range 2 {
			if err := f.Pass(ctx, false); err == nil || !strings.Contains(err.Error(), "sub: ") {
				t.Errorf("%v", err)
			}
		}
		has(t, f, "4.pt", oldWhole)
		has(t, f, "sub/x", oldWhole)
		must(t, os.Chmod(sub, 0o755))
		remove(t, f.dir, "sub/x")
		passes(t, f, 1)
		has(t, f, "sub/x", oldWhole) // missed for the first time
		passes(t, f, 1)
		hasNot(t, f, "sub/x")
		hasNot(t, f, "4.pt")
		// A folder that is gone is not an empty one.
		must(t, os.RemoveAll(f.dir))
		if err := f.Pass(ctx, false); err == nil {
			t.Error("no error")
		}
		has(t, f, "5.pt", oldWhole)
	})
}

// A file that is back for one look has not been missed by two in a row, though
// it is gone again at once.
func TestBackForOneLook(t *testing.T) {
	each(t, map[string]string{"ckpt/4.pt": oldWhole, "ckpt/5.pt": oldWhole}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		remove(t, f.dir, "4.pt")
		passes(t, f, 1)
		write(t, f.dir, "4.pt", newWhole)
		at := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC) // older than 5.pt
		must(t, os.Chtimes(filepath.Join(f.dir, "4.pt"), at, at))
		f.hook.after = func(string) { remove(t, f.dir, "4.pt") }
		must(t, f.FinalPass(ctx, true))
		has(t, f, "4.pt", newWhole)
	})
}

// A delete that fails is an error, and is made again; a file that is back is
// not deleted, and one that comes back later is uploaded again.
func TestDeleteFails(t *testing.T) {
	each(t, map[string]string{"ckpt/a.pt": "a", "ckpt/b.pt": "b", "ckpt/c.pt": "c"}, func(t *testing.T, f fixture) {
		must(t, f.Restore(ctx))
		away := filepath.Join(filepath.Dir(f.dir), "away")
		must(t, os.Rename(filepath.Join(f.dir, "a.pt"), away))
		remove(t, f.dir, "b.pt")
		passes(t, f, 1)
		f.hook.del = func(string) error { return errors.New("refused") }
		if err := f.Pass(ctx, false); err == nil || err.Error() != "a.pt: refused (and 1 more failed)" {
			t.Errorf("%v", err)
		}
		f.hook.del = func(string) error { write(t, f.dir, "b.pt", "b2"); f.hook.del = nil; return nil }
		passes(t, f, 1)
		hasNot(t, f, "a.pt")
		has(t, f, "b.pt", "b")
		must(t, os.Rename(away, filepath.Join(f.dir, "a.pt")))
		passes(t, f, 2)
		has(t, f, "a.pt", "a")
		has(t, f, "b.pt", "b2")
	})
}
