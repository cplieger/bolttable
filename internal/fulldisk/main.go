// Command fulldisk fills a small disk while a store on it is updated, copied,
// restored, given a new key and written, and checks that nothing is lost: each
// failure names the want of room, the old store stays, and with room again the
// work goes on. Its argument is a folder on a disk of about 64 MB of its own:
//
//	mount -t tmpfs -o size=64M none /mnt/small && fulldisk /mnt/small
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2"
	"golang.org/x/sys/unix"
)

type before struct {
	Text string `json:"text"`
}
type after struct {
	Words string `json:"words"`
}

const records = 12000

var disk string // a folder on the small disk

var (
	ctx   = context.Background()
	quiet = slog.New(slog.DiscardHandler)
)

type app[V any] struct {
	s *bolttable.Schema
	t *bolttable.Table[uint64, V]
	o bolttable.Options
}

func declare[V any](form int, list func(*V) string) *app[V] {
	a := &app[V]{s: bolttable.Must(bolttable.NewSchema("full"))}
	ns := bolttable.Must(a.s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	a.t = bolttable.Must(bolttable.DefineTable(ns, "t", bolttable.Uint64Key{}, bolttable.JSON[V](), bolttable.TableOptions{ID: "app.t", Form: form}))
	bolttable.Must(bolttable.DefineIndex(a.t, "text", bolttable.IndexOptions{Revision: "1"}, func(_ uint64, v *V) ([]bolttable.Entry, error) {
		return []bolttable.Entry{{Key: []byte(list(v))}}, nil
	}))
	a.o = bolttable.Options{Name: "full", Logger: quiet}
	return a
}
func v1() *app[before] { return declare[before](1, func(a *before) string { return a.Text[:20] }) }
func v2() *app[after] {
	b := declare[after](2, func(b *after) string { return b.Words[:20] })
	if err := bolttable.DefineStep(b.t, 1, bolttable.Uint64Key{}, bolttable.JSON[before](), func(k uint64, a *before) (uint64, *after, error) { return k, &after{a.Text}, nil }); err != nil {
		panic(err)
	}
	return b
}

func text(i uint64) string {
	return fmt.Sprintf("%020d", i*7919%1000003) + strings.Repeat("abcdefghij", 40)
}

func free() int64 {
	var st unix.Statfs_t
	if err := unix.Statfs(filepath.Dir(disk), &st); err != nil {
		panic(err)
	}
	return int64(st.Bavail) * st.Bsize //nolint:gosec // G115: small and not negative
}

func fill(rest int64) {
	n := free() - rest
	if n <= 0 {
		return
	}
	f, err := os.OpenFile(filepath.Join(disk, "ballast"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		panic(err)
	}
	_, _ = f.Write(make([]byte, n)) // until nothing more fits
	if err := f.Close(); err != nil && !errors.Is(err, unix.ENOSPC) {
		panic(err)
	}
}
func empty() { os.Remove(filepath.Join(disk, "ballast")) }
func sum(p string) string {
	b, err := os.ReadFile(p)
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func cp(from, to string) {
	b, err := os.ReadFile(from)
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile(to, b, 0o600); err != nil { //nolint:gosec // G703: a trial
		panic(err)
	}
}

var wrong int

func bad(f string, a ...any) { wrong++; fmt.Printf("WRONG "+f+"\n", a...) }

func whole[V any](what string, a *app[V], p string, least int) {
	db, err := bolttable.Open(ctx, p, a.s, a.o)
	if err != nil {
		bad("%s: the store does not open with room again: %v", what, err)
		return
	}
	defer db.Close(ctx)
	n := 0
	if err := db.View(ctx, func(r *bolttable.ReadTx) error {
		return a.t.Scan(r, bolttable.Range{}, func(uint64, *V) (bool, error) { n++; return true, nil })
	}); err != nil || n < least {
		bad("%s: %d records, %v", what, n, err)
	}
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: fulldisk <a folder on a small disk>")
		os.Exit(2)
	}
	disk = filepath.Join(os.Args[1], "bolttable-full")
	if n := free(); n > 256<<20 {
		fmt.Fprintf(os.Stderr, "fulldisk: %s has %d MB free; give it a disk of its own of about 64 MB\n", os.Args[1], n>>20)
		os.Exit(2)
	}
	if run() > 0 {
		os.Exit(1)
	}
}

func run() int { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	defer os.RemoveAll(disk)
	base, _ := os.MkdirTemp("", "fulldisk-")
	defer os.RemoveAll(base)
	a, b := v1(), v2()
	first := filepath.Join(base, "a.db")
	db := bolttable.Must(bolttable.Open(ctx, first, a.s, a.o))
	for from := uint64(1); from <= records; from += 2000 {
		if err := db.Update(ctx, func(tx *bolttable.Tx) error {
			for i := from; i < from+2000; i++ {
				if err := a.t.Put(tx, i, &before{text(i)}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			panic(err)
		}
	}
	copied := filepath.Join(base, "copy.db")
	bolttable.Must(db.CopyTo(ctx, copied))
	db.Close(ctx)
	size := func(p string) int64 { fi, _ := os.Stat(p); return fi.Size() }
	fmt.Println("store", size(first), "copy", size(copied), "free", free())

	//nolint:govet // fieldalignment: the fields stand in the order they are read in
	type job struct {
		name string
		run  func(p string) error
		new  bool // the store is of the new form afterwards
	}
	jobs := []job{
		{"update", func(p string) error {
			st, err := bolttable.Open(ctx, p, b.s, b.o)
			if err == nil {
				err = st.Close(ctx)
			}
			return err
		}, true},
		{"copy", func(p string) error {
			st, err := bolttable.Open(ctx, p, a.s, a.o)
			if err != nil {
				return err
			}
			defer st.Close(ctx)
			_, err = st.CopyTo(ctx, disk+"/c.st")
			if _, serr := os.Stat(disk + "/c.st"); (serr == nil) != (err == nil) {
				bad("copy: %v, the file: %v", err, serr)
			}
			os.Remove(disk + "/c.st")
			return err
		}, false},
		{"restore", func(p string) error { _, err := bolttable.Restore(ctx, p, copied, a.s, a.o); return err }, false},
		{"place and restart", func(p string) error {
			st, err := bolttable.Open(ctx, p, a.s, a.o)
			if err != nil {
				return err
			}
			_, err = st.PlaceRestore(ctx, copied)
			st.Close(ctx)
			if err != nil {
				return err
			}
			st, err = bolttable.Open(ctx, p, a.s, a.o)
			if err != nil {
				bad("the start with a copy that does not fit: %v", err)
				return err
			}
			defer st.Close(ctx)
			if r, _ := st.LastRestore(); r != nil && r.State == bolttable.RestoreFailed {
				return errors.Join(bolttable.ErrNoSpace, errors.New(r.Problem))
			}
			return nil
		}, false},
		{"new key", func(p string) error {
			return bolttable.Rewrite(ctx, p, a.s, a.o, func(_ context.Context, tx *bolttable.Tx) error { return a.t.Put(tx, 1, &before{text(1)}) })
		}, false},
	}
	for _, j := range jobs {
		done, refused, later := 0, 0, 0
		for i := range 24 {
			os.RemoveAll(disk)
			if err := os.MkdirAll(disk, 0o700); err != nil {
				panic(err)
			}
			p := disk + "/a.db"
			cp(first, p)
			before := sum(p)
			sudden := i >= 12
			stop := make(chan struct{})
			if sudden { // the room goes while the work runs
				at := time.Duration(rand.IntN(300)) * time.Millisecond //nolint:gosec // G404: a trial
				go func() {
					defer close(stop)
					time.Sleep(at)
					fill(int64(rand.IntN(3)) << 12) //nolint:gosec // G404: a trial
				}()
			} else {
				fill(int64(i) * free() / 12)
				close(stop)
			}
			err := j.run(p)
			<-stop
			switch {
			case err == nil:
				done++
			case errors.Is(err, bolttable.ErrNoSpace):
				refused++
			default:
				later++
				if later < 4 {
					fmt.Println("   ", j.name, "answers", err)
				}
			}
			if err != nil && sum(p) != before {
				if db, err = bolttable.Open(ctx, p, a.s, a.o); err != nil { // changed by an ordinary open at most
					bad("%s: after a failure the store does not open: %v", j.name, err)
				} else {
					db.Close(ctx)
				}
			}
			empty()
			if j.new && err == nil {
				whole(j.name, b, p, records)
			} else {
				whole(j.name, a, p, records)
			}
			if j.new && err != nil {
				whole(j.name+" again", b, p, records)
			}
			if left, _ := os.ReadDir(disk + "/.a.db.bolttable/work"); len(left) != 0 {
				bad("%s leaves %v", j.name, left)
			}
		}
		fmt.Printf("%-18s done %d, no room %d, another error %d\n", j.name, done, refused, later)
	}

	// ordinary saves on a disk that fills and gets room again
	os.RemoveAll(disk)
	if err := os.MkdirAll(disk, 0o700); err != nil {
		panic(err)
	}
	p := disk + "/s.db"
	db = bolttable.Must(bolttable.Open(ctx, p, a.s, a.o))
	stored, failed, healed := map[uint64]bool{}, 0, 0
	id, down := uint64(0), false
	for range 400 {
		if rand.IntN(20) == 0 { //nolint:gosec // G404: a trial
			empty()
		}
		if rand.IntN(12) == 0 { //nolint:gosec // G404: a trial
			fill(int64(rand.IntN(200)) << 12) //nolint:gosec // G404: a trial
		}
		from := id
		err := db.Update(ctx, func(tx *bolttable.Tx) error {
			for range 40 {
				id++
				if err := a.t.Put(tx, id, &before{text(id)}); err != nil {
					return err
				}
			}
			return nil
		})
		switch {
		case err == nil:
			for i := from + 1; i <= id; i++ {
				stored[i] = true
			}
			if down {
				healed++
			}
			down = false
			if db.Err() != nil {
				bad("Err after a good save: %v", db.Err())
			}
		case errors.Is(err, bolttable.ErrCommit):
			failed++
			down = true
			if db.Err() == nil {
				bad("Err is nil after a failed save")
			}
		case errors.Is(err, bolttable.ErrCommitUnknown), errors.Is(err, bolttable.ErrWriteFenced):
			fmt.Println("    a save answers", err)
			empty()
			db.Close(ctx)
			db = bolttable.Must(bolttable.Open(ctx, p, a.s, a.o))
		default:
			bad("a save answers %v", err)
		}
		if len(stored) > 30000 {
			break
		}
	}
	empty()
	db.Close(ctx)
	db = bolttable.Must(bolttable.Open(ctx, p, a.s, a.o))
	n := 0
	err := db.View(ctx, func(r *bolttable.ReadTx) error {
		return a.t.Scan(r, bolttable.Range{}, func(id uint64, _ *before) (bool, error) {
			n++
			if !stored[id] {
				bad("record %d of a failed save is there", id)
			}
			return true, nil
		})
	})
	if err != nil || n != len(stored) {
		bad("%d of %d saved records, %v", n, len(stored), err)
	}
	db.Close(ctx)
	fmt.Printf("saves: %d records, %d saves failed for want of room, %d times it went on by itself\n", n, failed, healed)
	fmt.Println("wrong:", wrong)
	return wrong
}
