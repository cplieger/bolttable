package main

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// The write-fence phase's schedule as the tests read it: Faults.Commit
// fails every tenth of its first 30 operations.
const fenceFailures = faultOps / faultEvery

// attemptMark is one attempt or commit mark: its verb, the attempt's
// ordinal and the operations its labels name, in join order.
type attemptMark struct {
	verb string
	n    uint64
	ops  []uint64
}

// attemptMarks reads every attempt and commit mark of marks, in order.
func attemptMarks(t *testing.T, marks []string) []attemptMark {
	t.Helper()
	var out []attemptMark
	for _, m := range marks {
		fields := strings.Fields(m)
		if len(fields) == 0 || (fields[0] != "attempt" && fields[0] != "commit") {
			continue
		}
		if len(fields) < 2 {
			t.Fatalf("mark %q names no ordinal", m)
		}
		n, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			t.Fatalf("mark %q: %v", m, err)
		}
		a := attemptMark{verb: fields[0], n: n}
		for _, label := range fields[2:] {
			i, err := strconv.ParseUint(strings.TrimPrefix(label, "op-"), 10, 64)
			if !strings.HasPrefix(label, "op-") || err != nil {
				t.Fatalf("mark %q holds the label %q, want op-<i>", m, label)
			}
			a.ops = append(a.ops, i)
		}
		out = append(out, a)
	}
	return out
}

func TestWriteFencePhaseFailsThenFencesThenLifts(t *testing.T) {
	causes := recordCauses(t)
	img := runWorkload(t)
	phase := outcomes(between(t, img.marks, "open-9", "open-10"))
	var want []string
	for i := uint64(fenceBase + 1); i <= fencedOp; i++ {
		answer := markAcked
		switch {
		case i == fencedOp:
			answer = markUnknown
		case (i-fenceBase)%faultEvery == 0:
			answer = markFailed
		}
		want = append(want, fmt.Sprintf("start-%d", i), fmt.Sprintf("%s-%d", answer, i))
	}
	if !slices.Equal(phase, want) {
		t.Errorf("the write-fence phase's marks %q, want %q", phase, want)
	}
	if got := (*causes)[:2]; !slices.Equal(got, []bolttable.OpenCause{bolttable.OpenStart, bolttable.OpenReopen}) {
		t.Errorf("the write-fence phase's opens had the causes %v, want a Live's Open, then the Reopen that lifts the fence", got)
	}
	tail := operationSteps(t, between(t, img.marks, "open-10", "open-11"), fencedOp+1)
	if len(tail) != liftedOps || slices.ContainsFunc(tail, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the reopen ran %v, want %d single acknowledged operations", tail, liftedOps)
	}
	var attempted, committed bool
	for _, a := range attemptMarks(t, between(t, img.marks, "open-9", "open-10")) {
		for _, i := range a.ops {
			if (i-fenceBase)%faultEvery == 0 {
				t.Errorf("%s %d names the operation %d that Faults.Commit failed before any attempt", a.verb, a.n, i)
			}
			if i == fencedOp {
				attempted = attempted || a.verb == "attempt"
				committed = committed || a.verb == "commit"
			}
		}
	}
	if !attempted || !committed {
		t.Errorf("the fenced operation %d has attempt mark %v and commit mark %v, want both: its commit reached the file", fencedOp, attempted, committed)
	}
	got, err := readBack(img)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got.present[fencedOp]; !ok || !got.rows[fencedOp] || got.rows[fencedDeletes] {
		t.Errorf("the fenced operation %d present %v with its row %v, and the row %d it deletes %v: want the commit whole", fencedOp, ok, got.rows[fencedOp], fencedDeletes, got.rows[fencedDeletes])
	}
	if err := checkImage(img); err != nil {
		t.Errorf("the run's own image fails: %v", err)
	}
}

// TestFencedOperationIsFixedByItsNumber pins phase 5's schedule: its
// operations are numbered from fenceBase in either mode, the fenced one
// writes 16 bytes and deletes the phase's last 40 KiB row, and the
// reopen's write 40 KiB each.
func TestFencedOperationIsFixedByItsNumber(t *testing.T) {
	if beforeFence >= fenceBase || maxSyncOps >= fenceBase {
		t.Fatalf("the phases before the write fence reach operation %d (%d with -sync), not below fenceBase %d", beforeFence, maxSyncOps, fenceBase)
	}
	if got := payloadSize(fencedOp); got != 16 {
		t.Errorf("the fenced operation writes %d bytes, want 16", got)
	}
	for i := uint64(fencedOp + 1); i <= fencedOp+liftedOps; i++ {
		if got := payloadSize(i); got != 40<<10 {
			t.Errorf("the reopen's operation %d writes %d bytes, want 40 KiB", i, got)
		}
	}
	last := uint64(0)
	for i := uint64(fenceBase + 1); i < fencedOp; i++ {
		if payloadSize(i) == 40<<10 && (i-fenceBase)%faultEvery != 0 && deletes(i+5, true) != i {
			last = i
		}
	}
	if got := deletes(fencedOp, true); got != last || last == 0 {
		t.Errorf("the fenced operation deletes row %d, want %d, the phase's last 40 KiB row present", got, last)
	}
	if deletes(fencedOp, false) != 0 {
		t.Error("a Batch member numbered as the fenced operation deletes a row")
	}
	if d := uint64(fencedOp + 5); deletes(d, true) == fencedOp {
		t.Errorf("operation %d deletes the fenced operation's row, so no image could show it whole", d)
	}
}

func TestEveryCommitIsMarked(t *testing.T) {
	img := runWorkload(t)
	m := markedOf(img.marks)
	seen := map[uint64]bool{}
	var open []string
	for k, line := range img.marks {
		if strings.HasPrefix(line, "open-") {
			open = append(open, line)
		}
		as := attemptMarks(t, []string{line})
		if len(as) == 0 || as[0].verb != "attempt" {
			continue
		}
		a := as[0]
		if next := nextCommitMark(img.marks[k+1:], len(a.ops) > 0); next != "commit"+strings.TrimPrefix(line, "attempt") {
			t.Errorf("attempt mark %q is not followed by its commit mark", line)
		}
		for _, i := range a.ops {
			if seen[i] {
				t.Errorf("operation %d is named by two attempts", i)
			}
			seen[i] = true
		}
	}
	for _, i := range workloadOps() {
		switch a := m.answer[i]; {
		case a == markFailed && seen[i]:
			t.Errorf("operation %d answered failed before the meta write, yet an attempt names it", i)
		case a != markFailed && !seen[i]:
			t.Errorf("operation %d answered %q and no attempt mark names it", i, a)
		}
	}
	if len(open) == 0 {
		t.Fatal("no open marks")
	}
	// Each open numbers its commits from 1. The retired deletion commits
	// in the background from the open's admission, which can come before
	// the workload writes the open's mark, so the attempts are cut into
	// opens by their numbers: each is the one before it plus one, or 1 to
	// begin the next open's.
	as := slices.DeleteFunc(attemptMarks(t, img.marks), func(a attemptMark) bool { return a.verb != "attempt" })
	runs := 0
	for k, a := range as {
		switch {
		case a.n == 1:
			runs++
		case k == 0 || a.n != as[k-1].n+1:
			t.Errorf("attempt %d is numbered %d after %d, want each open's attempts from 1 in order", k+1, a.n, as[max(k-1, 0)].n)
		}
	}
	if runs > len(open) {
		t.Errorf("the attempts number %d opens' commits from 1, but the run made %d opens", runs, len(open))
	}
}

// nextCommitMark answers the first attempt or commit mark of marks: for
// an operation's attempt the next mark, since its call waits for the
// commit; for a library attempt the next of those two kinds, since the
// retired deletion commits in the background while the workload writes
// its other marks, and the writer runs one commit at a time.
func nextCommitMark(marks []string, ops bool) string {
	for _, m := range marks {
		if ops || strings.HasPrefix(m, "attempt ") || strings.HasPrefix(m, "commit ") {
			return m
		}
	}
	return ""
}

// segments cuts marks at each open mark, one segment per open.
func segments(marks []string) [][]string {
	var out [][]string
	for _, m := range marks {
		if strings.HasPrefix(m, "open-") {
			out = append(out, nil)
			continue
		}
		if len(out) > 0 {
			out[len(out)-1] = append(out[len(out)-1], m)
		}
	}
	return out
}

// logKeyOf answers the key of operation i's log row.
func logKeyOf(tx *bolttable.Tx, tb *tables, i uint64) (key uint64, row []byte, err error) {
	err = tb.log.Scan(tx.Read(), bolttable.Range{}, func(k uint64, v *[]byte) (bool, error) {
		if binary.BigEndian.Uint64(*v) == i {
			key, row = k, slices.Clone(*v)
			return false, nil
		}
		return true, nil
	})
	if err == nil && row == nil {
		err = fmt.Errorf("no log row holds operation %d", i)
	}
	return key, row, err
}

// deleteOperation removes operation i wholly: its row, which takes its
// entry, parts and weight, and its log row.
func deleteOperation(tx *bolttable.Tx, tb *tables, i uint64) error {
	if _, err := tb.rows.Delete(tx, i); err != nil {
		return err
	}
	k, _, err := logKeyOf(tx, tb, i)
	if err != nil {
		return err
	}
	_, err = tb.log.Delete(tx, k)
	return err
}

// answeredAs answers marks with operation i's answer replaced by answer.
func answeredAs(marks []string, i uint64, answer string) []string {
	for k, m := range marks {
		for _, kind := range []string{markAcked, markUnknown, markFailed} {
			if m == fmt.Sprintf("%s-%d", kind, i) {
				marks[k] = fmt.Sprintf("%s-%d", answer, i)
			}
		}
	}
	return marks
}

// sharedAttempt answers the operations of the last attempt that names two
// or more, and one of them whose row no scheduled deletion removes.
func sharedAttempt(t *testing.T, marks []string) (ops []uint64, member uint64) {
	t.Helper()
	as := attemptMarks(t, marks)
	for _, a := range slices.Backward(as) {
		if a.verb != "attempt" || len(a.ops) < 2 {
			continue
		}
		for _, i := range a.ops {
			if d := i + 5; deletes(d, !inGroup(d)) != i && i != fencedDeletes {
				return a.ops, i
			}
		}
	}
	t.Fatal("no attempt mark names two operations")
	return nil, 0
}

func TestRowsOracleJudgesPresenceByTheLog(t *testing.T) {
	rows := phaseNamed(t, "rows-and-indexes").oracle
	const last = lastOp
	for _, c := range []struct {
		change func(t *testing.T, img image) image
		want   string // a part of the failure
		name   string
	}{
		{name: "an acknowledged operation's log row lost", want: fmt.Sprintf("operation %d", last), change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				k, _, err := logKeyOf(tx, tb, last)
				if err == nil {
					_, err = tb.log.Delete(tx, k)
				}
				return err
			})
			return img
		}},
		{name: "an unknown operation's log row without its row", want: fmt.Sprintf("operation %d", last), change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error { _, err := tb.rows.Delete(tx, last); return err })
			return withMarks(img, func(m []string) []string { return answeredAs(m, last, markUnknown) })
		}},
		{name: "an unknown operation's row without its log row", want: fmt.Sprintf("operation %d", last), change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				k, _, err := logKeyOf(tx, tb, last)
				if err == nil {
					_, err = tb.log.Delete(tx, k)
				}
				return err
			})
			return withMarks(img, func(m []string) []string { return answeredAs(m, last, markUnknown) })
		}},
		{name: "two log rows of one operation", want: "both hold", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				_, r, err := logKeyOf(tx, tb, last)
				if err == nil {
					err = putLog(tx, tb, &r)
				}
				return err
			})
			return img
		}},
		{name: "a deleted row stored whole again", want: "outlives", change: func(t *testing.T, img image) image {
			gone := uint64(0)
			for i := uint64(last); i > 5 && gone == 0; i-- {
				gone = deletes(i, !inGroup(i))
			}
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				p := payload(1, gone, payloadSize(gone))
				if err := tb.rows.Put(tx, gone, &p); err != nil {
					return err
				}
				for _, k := range partKeys(gone) {
					part := p[:tagSize]
					if err := tb.parts.Put(tx, k, &part); err != nil {
						return err
					}
				}
				return nil
			})
			return img
		}},
		{name: "a blob holding another operation's payload", want: "blob", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				return tb.blobs.Put(tx, last, (&workload{seed: img.seed}).blob(last, last+1))
			})
			return img
		}},
		{name: "a blob outliving its row", want: "blob", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				err := deleteOperation(tx, tb, last)
				if err == nil {
					err = tb.blobs.Put(tx, last, (&workload{seed: img.seed}).blob(last, last))
				}
				return err
			})
			return withMarks(img, func(m []string) []string { return answeredAs(m, last, markUnknown) })
		}},
		{name: "an attempt's operations split", want: "attempt", change: func(t *testing.T, img image) image {
			ops, member := sharedAttempt(t, img.marks)
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error { return deleteOperation(tx, tb, member) })
			return withMarks(img, func(m []string) []string {
				for _, i := range ops {
					m = answeredAs(m, i, markUnknown)
				}
				return m
			})
		}},
		{name: "a present operation no attempt mark names", want: "attempt", change: func(t *testing.T, img image) image {
			return withMarks(img, func(m []string) []string {
				n := len(m)
				m = slices.DeleteFunc(m, func(s string) bool {
					return strings.HasPrefix(s, "attempt ") && slices.Contains(strings.Fields(s), fmt.Sprintf("op-%d", last))
				})
				if len(m) == n {
					t.Fatalf("no attempt mark names op-%d", last)
				}
				return m
			})
		}},
		{name: "log keys out of commit order", want: "key", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				ka, ra, err := logKeyOf(tx, tb, last-1)
				if err != nil {
					return err
				}
				kb, rb, err := logKeyOf(tx, tb, last)
				if err != nil {
					return err
				}
				if err := tb.log.Put(tx, ka, &rb); err != nil {
					return err
				}
				return tb.log.Put(tx, kb, &ra)
			})
			return img
		}},
		{name: "a stamp that falls", want: "stamp", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				k, r, err := logKeyOf(tx, tb, last)
				if err != nil {
					return err
				}
				binary.BigEndian.PutUint64(r[8:16], 0)
				return tb.log.Put(tx, k, &r)
			})
			return img
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			img := c.change(t, runWorkload(t))
			err := rows.check(img)
			switch {
			case err == nil:
				t.Error("the image passes")
			case !strings.Contains(err.Error(), c.want):
				t.Errorf("the failure %q does not name %q", err, c.want)
			}
		})
	}
}
