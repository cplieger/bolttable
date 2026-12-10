package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
)

// The log dm-log-writes keeps (Linux drivers/md/dm-log-writes.c,
// Documentation/admin-guide/device-mapper/log-writes.rst): a super block in
// the log's first sector, then each entry in its own sector, a mark's name
// after the entry's fields, a write's data in the sectors that follow it
// and a discard's in none. Sectors are the super block's sector size.
const (
	logMagic    = 0x6a736677736872
	logVersion  = 1
	flagDiscard = 1 << 2
	flagMark    = 1 << 3
	superSize   = 28
	entrySize   = 32
	// endMark is the mark the kernel logs at the target's removal; a log
	// without it stopped early, as logging does once the log device fills
	// (dm-log-writes.c log_writes_dtr, log_one_block).
	endMark = "dm-log-writes-end"
)

// logEntry is one entry of the log.
type logEntry struct {
	mark    string
	sector  uint64 // the device sector a write or discard starts at
	sectors uint64
	flags   uint64
	data    int64 // the offset of a write's data in the log
}

// writeLog is a read log, applied to an image of imageSize bytes.
type writeLog struct {
	r          io.ReaderAt
	entries    []logEntry
	sectorSize uint64
	imageSize  int64
}

// readLog reads the size bytes of the log r, refusing a log whose super
// block or any entry the kernel could not have written, or that does not
// end with the kernel's end mark. The entries it answers leave that mark
// out.
func readLog(r io.ReaderAt, size int64) (*writeLog, error) {
	ss, n, err := readSuper(r, uint64(size)) //nolint:gosec // size is a file's size
	if err != nil {
		return nil, err
	}
	wl := &writeLog{r: r, sectorSize: ss, entries: make([]logEntry, 0, n)}
	sector := make([]byte, ss)
	at := uint64(1)
	for i := range n {
		e, next, err := readEntry(r, sector, at, uint64(size)) //nolint:gosec // size is a file's size
		if err != nil {
			return nil, fmt.Errorf("entry %d of %d: %w", i, n, err)
		}
		if e.flags&flagMark != 0 && e.mark == endMark && i != n-1 {
			return nil, fmt.Errorf("entry %d of %d is the kernel's end mark", i, n)
		}
		wl.entries = append(wl.entries, e)
		at = next
	}
	if n == 0 || wl.entries[n-1].flags&flagMark == 0 || wl.entries[n-1].mark != endMark {
		return nil, fmt.Errorf("the log of %d entries ends without the kernel's %s mark: it was cut short", n, endMark)
	}
	wl.entries = wl.entries[:n-1]
	return wl, nil
}

// readSuper reads the super block of a log of size bytes: its sector size,
// at most the log's size, and its entry count, at most the sectors after
// the super block's.
func readSuper(r io.ReaderAt, size uint64) (ss, n uint64, err error) {
	var super [superSize]byte
	if _, err := r.ReadAt(super[:], 0); err != nil {
		return 0, 0, fmt.Errorf("read the log's super block: %w", err)
	}
	le := binary.LittleEndian
	if m := le.Uint64(super[0:]); m != logMagic {
		return 0, 0, fmt.Errorf("the log's magic is %#x, not dm-log-writes'", m)
	}
	if v := le.Uint64(super[8:]); v != logVersion {
		return 0, 0, fmt.Errorf("the log's version is %d", v)
	}
	ss = uint64(le.Uint32(super[24:]))
	if ss < 512 || bits.OnesCount64(ss) != 1 || ss > size {
		return 0, 0, fmt.Errorf("the log's sector size is %d in a log of %d bytes", ss, size)
	}
	if n = le.Uint64(super[16:]); n > size/ss-1 {
		return 0, 0, fmt.Errorf("the log counts %d entries in %d sectors", n, size/ss)
	}
	return ss, n, nil
}

// readEntry reads the entry at sector at of a log of size bytes, sector
// being one sector's buffer, and answers the sector after its data.
func readEntry(r io.ReaderAt, sector []byte, at, size uint64) (logEntry, uint64, error) {
	ss := uint64(len(sector))
	if (at+1)*ss > size {
		return logEntry{}, 0, errors.New("past the log's end")
	}
	if _, err := r.ReadAt(sector, int64(at*ss)); err != nil { //nolint:gosec // inside the log
		return logEntry{}, 0, err
	}
	le := binary.LittleEndian
	e := logEntry{sector: le.Uint64(sector[0:]), sectors: le.Uint64(sector[8:]), flags: le.Uint64(sector[16:])}
	if e.flags&flagMark != 0 {
		nameLen := le.Uint64(sector[24:])
		if nameLen > ss-entrySize {
			return logEntry{}, 0, fmt.Errorf("its mark holds %d bytes, more than its sector", nameLen)
		}
		e.mark = string(sector[entrySize : entrySize+nameLen])
	}
	at++
	if e.flags&flagDiscard == 0 && e.sectors > 0 {
		if e.sectors > size/ss || (at+e.sectors)*ss > size {
			return logEntry{}, 0, errors.New("its data is past the log's end")
		}
		e.data = int64(at * ss) //nolint:gosec // inside the log
		at += e.sectors
	}
	return e, at, nil
}

// marksBefore answers the marks of the log's first p entries, in order.
func (wl *writeLog) marksBefore(p int) []string {
	var marks []string
	for _, e := range wl.entries[:p] {
		if e.flags&flagMark != 0 {
			marks = append(marks, e.mark)
		}
	}
	return marks
}

// apply writes e to img: a write's data, zeros over a discard, nothing for
// a flush or a mark.
func (wl *writeLog) apply(img io.WriterAt, e logEntry) error {
	if e.flags&flagMark != 0 || e.sectors == 0 {
		return nil
	}
	ss := wl.sectorSize
	size := uint64(wl.imageSize) //nolint:gosec // an image's size
	if e.sectors > size/ss || e.sector > size/ss-e.sectors {
		return fmt.Errorf("an entry of %d sectors at sector %d is past the image's %d bytes", e.sectors, e.sector, wl.imageSize)
	}
	buf := make([]byte, min(e.sectors*ss, 1<<20))
	for done := uint64(0); done < e.sectors*ss; {
		chunk := buf[:min(uint64(len(buf)), e.sectors*ss-done)]
		if e.flags&flagDiscard != 0 {
			clear(chunk)
		} else if _, err := wl.r.ReadAt(chunk, e.data+int64(done)); err != nil {
			return fmt.Errorf("read a write's data: %w", err)
		}
		if _, err := img.WriteAt(chunk, int64(e.sector*ss+done)); err != nil { //nolint:gosec // inside the image
			return fmt.Errorf("write the image: %w", err)
		}
		done += uint64(len(chunk))
	}
	return nil
}
