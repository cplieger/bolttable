package main

import (
	"slices"
	"testing"
	"time"

	"go.etcd.io/bbolt"
)

func TestStampPhaseRisesAboveTheRecordAcrossAReopen(t *testing.T) {
	start := time.Now()
	img := runWorkload(t)
	at := slices.Index(img.marks, "open-7")
	if at < 0 {
		t.Fatalf("no open-7 mark for the stamp phase in %q", img.marks)
	}
	stamps := operationSteps(t, img.marks[at+1:], 486)
	if len(stamps) != stampOps || slices.ContainsFunc(stamps, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the stamp phase ran %v, want %d single operations", stamps, stampOps)
	}
	head, ok, err := storedStampHead(img.dir)
	if err != nil || !ok {
		t.Fatalf("StampHead of the run's image = %v, %v, %v", head, ok, err)
	}
	if head.Before(start.Truncate(time.Millisecond)) {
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
	setStampRecord(t, img.dir, nil)
	if err := stamp.check(image{dir: img.dir, marks: []string{"open-1", "start-1"}}); err != nil {
		t.Errorf("an image with no acknowledged operation and no record fails the stamp check: %v", err)
	}
	if err := stamp.check(img); err == nil {
		t.Error("an image with acknowledged operations and no stamp record passes the stamp check")
	}
	setStampRecord(t, img.dir, make([]byte, 7))
	if err := stamp.check(img); err == nil {
		t.Error("an image with a 7-byte stamp record passes the stamp check")
	}
}
