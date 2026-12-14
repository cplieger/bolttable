package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// logBuilder writes a dm-log-writes log as the kernel lays it out
// (drivers/md/dm-log-writes.c): a super block in sector 0 (magic, version,
// entry count, sector size), then each entry in its own sector (sector,
// sector count, flags, data length, a mark's name after them), a write's
// data in the sectors after its entry, a discard's in none.
type logBuilder struct {
	sectorSize int
	body       []byte
	n          uint64
}

func newLog() *logBuilder { return &logBuilder{sectorSize: 512} }

func (b *logBuilder) entry(sector, sectors, flags uint64, name string, data []byte) *logBuilder {
	e := make([]byte, b.sectorSize)
	le := binary.LittleEndian
	le.PutUint64(e[0:], sector)
	le.PutUint64(e[8:], sectors)
	le.PutUint64(e[16:], flags)
	le.PutUint64(e[24:], uint64(len(name)))
	copy(e[32:], name)
	b.body = append(append(b.body, e...), data...)
	b.n++
	return b
}

func (b *logBuilder) write(sector uint64, data []byte) *logBuilder {
	return b.entry(sector, uint64(len(data)/b.sectorSize), 0, "", data)
}

func (b *logBuilder) flush() *logBuilder { return b.entry(0, 0, 1, "", nil) }

func (b *logBuilder) fua(sector uint64, data []byte) *logBuilder {
	return b.entry(sector, uint64(len(data)/b.sectorSize), 2, "", data)
}

func (b *logBuilder) mark(name string) *logBuilder { return b.entry(0, 0, 8, name, nil) }

func (b *logBuilder) discard(sector, sectors uint64) *logBuilder {
	return b.entry(sector, sectors, 4, "", nil)
}

// bytes answers the log as the kernel leaves it at the target's removal,
// its own dm-log-writes-end mark last.
func (b *logBuilder) bytes() []byte { return b.mark("dm-log-writes-end").cut() }

// cut answers the log as it stands, as the kernel leaves it once logging
// stopped (the log device filled) before the end mark.
func (b *logBuilder) cut() []byte {
	s := make([]byte, b.sectorSize)
	le := binary.LittleEndian
	le.PutUint64(s[0:], 0x6a736677736872)
	le.PutUint64(s[8:], 1)
	le.PutUint64(s[16:], b.n)
	le.PutUint32(s[24:], uint32(b.sectorSize))
	return append(s, b.body...)
}

func sectors(n int, fill byte) []byte { return bytes.Repeat([]byte{fill}, n*512) }

func TestReplayToEveryEntry(t *testing.T) {
	log := newLog().
		write(0, sectors(1, 'a')).
		mark("m0").
		write(2, sectors(2, 'b')).
		flush().
		fua(1, sectors(1, 'c')).
		mark("m1").
		discard(2, 1).
		bytes()
	wl, err := readLog(bytes.NewReader(log), int64(len(log)))
	if err != nil {
		t.Fatal(err)
	}
	if got := len(wl.entries); got != 7 {
		t.Fatalf("%d entries, want 7", got)
	}
	baseline := sectors(4, '0')
	wl.imageSize = int64(len(baseline))
	// want[p] is the image after the first p entries, marks[p] the marks
	// logged before point p.
	want := []string{"0000", "a000", "a000", "a0bb", "a0bb", "acbb", "acbb", "acZb"}
	marks := [][]string{nil, nil, {"m0"}, {"m0"}, {"m0"}, {"m0"}, {"m0", "m1"}, {"m0", "m1"}}
	img := filepath.Join(t.TempDir(), "img")
	if err := os.WriteFile(img, baseline, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	for p := range len(wl.entries) + 1 {
		if p > 0 {
			if err := wl.apply(f, wl.entries[p-1]); err != nil {
				t.Fatal(err)
			}
		}
		b, err := os.ReadFile(img)
		if err != nil {
			t.Fatal(err)
		}
		if got := sectorSummary(b); got != want[p] {
			t.Errorf("point %d image %s, want %s", p, got, want[p])
		}
		if got := wl.marksBefore(p); !slices.Equal(got, marks[p]) {
			t.Errorf("point %d marks %v, want %v", p, got, marks[p])
		}
	}
}

// sectorSummary names each 512-byte sector by its fill byte, Z for zeros.
func sectorSummary(b []byte) string {
	var s strings.Builder
	for i := 0; i < len(b); i += 512 {
		if b[i] == 0 {
			s.WriteByte('Z')
		} else {
			s.WriteByte(b[i])
		}
	}
	return s.String()
}

func TestReadLogRefusesDamage(t *testing.T) {
	good := newLog().write(0, sectors(1, 'a')).mark("m0").bytes()
	for _, c := range []struct {
		name string
		log  func() []byte
	}{
		{"an empty log", func() []byte { return nil }},
		{"another magic", func() []byte {
			b := bytes.Clone(good)
			b[0]++
			return b
		}},
		{"another version", func() []byte {
			b := bytes.Clone(good)
			b[8] = 2
			return b
		}},
		{"a sector size that is not a power of two of at least 512", func() []byte {
			b := bytes.Clone(good)
			binary.LittleEndian.PutUint32(b[24:], 500)
			return b
		}},
		{"more entries than the log holds", func() []byte {
			b := bytes.Clone(good)
			binary.LittleEndian.PutUint64(b[16:], 4)
			return b
		}},
		{"more entries than the log has sectors", func() []byte {
			b := bytes.Clone(good)
			binary.LittleEndian.PutUint64(b[16:], 1<<62)
			return b
		}},
		{"a log cut short before the kernel's end mark", func() []byte {
			return newLog().write(0, sectors(1, 'a')).mark("m0").cut()
		}},
		{"a log with no entries", func() []byte { return newLog().cut() }},
		{"the kernel's end mark before the last entry", func() []byte {
			return newLog().mark("dm-log-writes-end").write(0, sectors(1, 'a')).bytes()
		}},
		{"a super block alone", func() []byte { return good[:28] }},
		{"a write's data past the log", func() []byte { return good[:512+512+100] }},
		{"a mark name longer than its sector", func() []byte {
			b := bytes.Clone(good)
			binary.LittleEndian.PutUint64(b[2*512+512+24:], 600)
			return b
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := c.log()
			if _, err := readLog(bytes.NewReader(b), int64(len(b))); err == nil {
				t.Error("the damaged log was read")
			}
		})
	}
}

func TestReadLogBoundsTheSectorSizeByTheLog(t *testing.T) {
	b := bytes.Clone(newLog().bytes()[:28])
	binary.LittleEndian.PutUint32(b[24:], 1<<30)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := readLog(bytes.NewReader(b), int64(len(b)))
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Error("a sector size larger than the log was read")
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Errorf("reading a 28-byte log allocated %d bytes", grew)
	}
}

func TestApplyRefusesAWritePastTheImage(t *testing.T) {
	log := newLog().write(8, sectors(1, 'a')).bytes()
	wl, err := readLog(bytes.NewReader(log), int64(len(log)))
	if err != nil {
		t.Fatal(err)
	}
	img := filepath.Join(t.TempDir(), "img")
	if err := os.WriteFile(img, sectors(4, '0'), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(img, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	wl.imageSize = 4 * 512
	if err := wl.apply(f, wl.entries[0]); err == nil {
		t.Error("a write past the image was applied")
	}
}
