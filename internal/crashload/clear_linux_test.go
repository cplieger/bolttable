package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// clearMarks are the clear phase's marks in the order the phase writes
// them, its open marks and commit marks left out.
func clearMarks() []string {
	var want []string
	for k := 1; k <= clears; k++ {
		want = append(want, markFill(k, "start"), markFill(k, "ok"), markClear(k, "start"), markClear(k, "ok"), markAck(k, "start"), markAck(k, "ok"))
	}
	return append(want, markFill(clears+1, "start"), markFill(clears+1, "ok"), markTxClear("start"), markTxClear("ok"))
}

func isClearMark(m string) bool {
	return strings.HasPrefix(m, "scratch fill ") || strings.HasPrefix(m, "file clear ") || strings.HasPrefix(m, "reset ack ") || strings.HasPrefix(m, "tx clear ")
}

func TestClearPhaseClearsAndAcknowledges(t *testing.T) {
	img := runWorkload(t)
	if got := slices.DeleteFunc(slices.Clone(img.marks), func(m string) bool { return !isClearMark(m) }); !slices.Equal(got, clearMarks()) {
		t.Errorf("the clear phase's marks %q, want %q", got, clearMarks())
	}
	entries, err := os.ReadDir(filepath.Join(privateDirOf(img.dir), "copies"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := []string{clearCopyName(clears)}; !slices.Equal(names, want) {
		t.Errorf("copies/ holds %q, want the last clear's copy alone %q", names, want)
	}
	if rev, err := storedScratchRev(storePath(img.dir)); err != nil || rev != lastScratch {
		t.Errorf("scratch is stored at revision %d (%v), want %d", rev, err, lastScratch)
	}
	pending, rows, err := storedScratch(storePath(img.dir), lastScratch)
	if err != nil || len(pending) != 0 || rows != 0 {
		t.Errorf("after the phase %d entries pending and %d scratch rows (%v), want none", len(pending), rows, err)
	}
	if g, err := scratchGeneration(storePath(img.dir)); err != nil || g != clears+2 {
		t.Errorf("scratch's table generation is %d (%v), want %d: the install's, raised by each clear and by the Tx.Clear", g, err, clears+2)
	}
	if err := checkImage(img); err != nil {
		t.Errorf("the run's own image fails: %v", err)
	}
}

// uptoMark cuts img's marks before the first mark equal to m.
func uptoMark(t *testing.T, img image, m string) image {
	t.Helper()
	i := slices.Index(img.marks, m)
	if i < 0 {
		t.Fatalf("no mark %q", m)
	}
	img.marks = img.marks[:i]
	return img
}

func TestClearOracleRefusesLostOrMixedState(t *testing.T) {
	clearOracle := phaseNamed(t, "clear").oracle
	for _, c := range []struct {
		name  string
		image func(t *testing.T) image
		fails string // a part of the oracle's failure, or "" for none
	}{
		{"the whole run", runWorkload, ""},
		{"between the last acknowledgement's marks", func(t *testing.T) image {
			return uptoMark(t, runWorkload(t), markAck(clears, "ok"))
		}, ""},
		{"a committed clear with no entry before its acknowledgement", func(t *testing.T) image {
			return uptoMark(t, runWorkload(t), markAck(clears, "start"))
		}, "no entry before its acknowledgement"},
		{"the stored revision before its clear's start", func(t *testing.T) image {
			return uptoMark(t, runWorkload(t), markClear(clears, "start"))
		}, "is stored at revision"},
		{"the last copy lost after its ok", func(t *testing.T) image {
			img := runWorkload(t)
			removeAll(t, clearCopyPath(img.dir, clears))
			return img
		}, "copy is gone"},
		{"a half-written copy before its ok", func(t *testing.T) image {
			img := runWorkload(t)
			if err := os.Truncate(clearCopyPath(img.dir, clears), 4096); err != nil {
				t.Fatal(err)
			}
			return uptoMark(t, img, markClear(clears, "ok"))
		}, "copy:"},
		{"an entry pending after its acknowledgement", runUnacked, "is pending after"},
		{"scratch rows after the Tx.Clear with no fill", func(t *testing.T) image {
			img := runWorkload(t)
			refill(t, img.dir)
			return img
		}, "emptied"},
		{"between the Tx.Clear's marks", func(t *testing.T) image {
			return uptoMark(t, runWorkload(t), markTxClear("ok"))
		}, ""},
		{"scratch emptied before the Tx.Clear's start", func(t *testing.T) image {
			return uptoMark(t, runWorkload(t), markTxClear("start"))
		}, "scratch is empty"},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := clearOracle.check(c.image(t))
			switch {
			case c.fails == "" && err != nil:
				t.Errorf("the clear oracle answered %v, want nil", err)
			case c.fails != "" && (err == nil || !strings.Contains(err.Error(), c.fails)):
				t.Errorf("the clear oracle answered %v, want a failure naming %q", err, c.fails)
			}
		})
	}
}

// runUnacked runs every phase before the clear phase, then the first
// fill and clearing reopen, writing the acknowledgement's marks without
// acknowledging, as a lost AckClear would leave the image.
func runUnacked(t *testing.T) image {
	t.Helper()
	var out bytes.Buffer
	w := &workload{out: &out, dir: t.TempDir(), seed: 1}
	for _, p := range phaseTable {
		if p.name == "clear" {
			break
		}
		if err := p.run(w); err != nil {
			t.Fatalf("phase %s: %v", p.name, err)
		}
	}
	if err := w.fillScratch(1); err != nil {
		t.Fatal(err)
	}
	w.rev = 2
	for _, m := range []string{markClear(1, "start"), markClear(1, "ok"), markAck(1, "start"), markAck(1, "ok")} {
		if m == markClear(1, "ok") {
			s, err := w.open()
			if err != nil {
				t.Fatal(err)
			}
			if err := closing(s, nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.mark(m); err != nil {
			t.Fatal(err)
		}
	}
	return image{dir: w.dir, seed: w.seed, marks: strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")}
}

// scratchGeneration answers scratch's table generation in the store at
// path, opened read-only.
func scratchGeneration(path string) (uint64, error) {
	s, tb, err := declare(lastScratch)
	if err != nil {
		return 0, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), path, s, bolttable.ReadOptions{})
	if err != nil {
		return 0, err
	}
	var g bolttable.Generation
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		g, err = r.TableGeneration(tb.scratch)
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	return binary.BigEndian.Uint64(g[16:]), err
}

// refill writes one more fill into scratch at its last revision, after
// the Tx.Clear's, with no mark.
func refill(t *testing.T, dir string) {
	t.Helper()
	w := &workload{out: io.Discard, dir: dir, seed: 1, rev: lastScratch}
	if err := w.fillScratch(clears + 2); err != nil {
		t.Fatal(err)
	}
}
