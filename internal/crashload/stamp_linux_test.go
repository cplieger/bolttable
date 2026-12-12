package main

import (
	"encoding/binary"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

func TestStampPhaseRisesAboveTheRecordAcrossAReopen(t *testing.T) {
	start := time.Now()
	img := runWorkload(t)
	at := slices.Index(img.marks, "open-8")
	if at < 0 {
		t.Fatalf("no open-8 mark for the stamp phase in %q", img.marks)
	}
	steps := operationSteps(t, img.marks[at+1:], 486+sequenceOps)
	if len(steps) != stampOps || slices.ContainsFunc(steps, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the stamp phase ran %v, want %d single operations", steps, stampOps)
	}
	st, err := storedStamps(img.dir)
	if err != nil || !st.ok {
		t.Fatalf("StampHead of the run's image = %v, %v, %v", st.head, st.ok, err)
	}
	if head := st.head; head.Before(start.Truncate(time.Millisecond)) {
		t.Errorf("the stamp head %v is below the run's start %v: the stamp phase's clock an hour back set it", head, start)
	}
}

// setStampRecord writes b as the stamp record of the store in dir through
// the engine, or deletes the record for a nil b.
func setStampRecord(t *testing.T, dir string, b []byte) {
	t.Helper()
	e, err := bbolt.Open(storePath(dir), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Update(func(tx *bbolt.Tx) error {
		lib := tx.Bucket([]byte("bolttable"))
		if b == nil {
			return lib.Delete([]byte("stamp"))
		}
		return lib.Put([]byte("stamp"), b)
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStampOracleRefusesALostOrDamagedRecord(t *testing.T) {
	stamp := phaseNamed(t, "stamp").oracle
	img := runWorkload(t)
	if err := stamp.check(img); err != nil {
		t.Fatalf("the whole workload's image fails the stamp check: %v", err)
	}
	if err := stamp.check(image{dir: t.TempDir()}); err != nil {
		t.Errorf("an image with no data file fails the stamp check: %v", err)
	}
	fresh := runNewStore(t)
	if err := stamp.check(withMarks(fresh, func(m []string) []string { return append(m, "open-2", "start-1") })); err != nil {
		t.Errorf("an image with no acknowledged operation, no log row and no record fails the stamp check: %v", err)
	}
	for _, c := range []struct {
		change func(t *testing.T, img image) image
		want   string // a part of the failure
		name   string
	}{
		{name: "no stamp record", want: "no stamp record", change: func(t *testing.T, img image) image {
			setStampRecord(t, img.dir, nil)
			return img
		}},
		{name: "no stamp record and no acknowledged operation", want: "log row", change: func(t *testing.T, img image) image {
			setStampRecord(t, img.dir, nil)
			return withMarks(img, func(m []string) []string {
				return slices.DeleteFunc(m, func(s string) bool { return strings.HasPrefix(s, "ack-") })
			})
		}},
		{name: "a 7-byte stamp record", want: "stamp head", change: func(t *testing.T, img image) image {
			setStampRecord(t, img.dir, make([]byte, 7))
			return img
		}},
		{name: "a record below a log row's stamp", want: "log row", change: func(t *testing.T, img image) image {
			setStampRecord(t, img.dir, binary.BigEndian.AppendUint64(nil, 1))
			return img
		}},
		{name: "a log row that holds no stamp", want: "log row 9999", change: func(t *testing.T, img image) image {
			damage(t, img, func(tx *bolttable.Tx, tb *tables) error {
				short := binary.BigEndian.AppendUint64(nil, 9999)
				return tb.log.Put(tx, 9999, &short)
			})
			return img
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := stamp.check(c.change(t, runWorkload(t)))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("the stamp check = %v, want a failure naming %q", err, c.want)
			}
		})
	}
}
