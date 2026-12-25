package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

// fsIocFiemap is Linux's FS_IOC_FIEMAP ioctl, _IOWR('f', 11, struct
// fiemap) (linux/fs.h); the flags are linux/fiemap.h's.
const (
	fsIocFiemap    = 0xc020660b
	fiemapFlagSync = 0x1

	fiemapExtentLast      = 0x1
	fiemapExtentUnknown   = 0x2
	fiemapExtentDelalloc  = 0x4
	fiemapExtentEncoded   = 0x8
	fiemapExtentEncrypted = 0x80
	fiemapExtentUnaligned = 0x100
	fiemapExtentInline    = 0x200
	fiemapExtentTail      = 0x400
	fiemapExtentUnwritten = 0x800

	// fiemapNoDevice are the flags of an extent with no plain device
	// location the fault can cover.
	fiemapNoDevice = fiemapExtentUnknown | fiemapExtentDelalloc | fiemapExtentEncoded | fiemapExtentEncrypted |
		fiemapExtentUnaligned | fiemapExtentInline | fiemapExtentTail | fiemapExtentUnwritten
)

// fiemapExtent is struct fiemap_extent: bytes of the file from logical at
// physical bytes of the filesystem's device.
type fiemapExtent struct {
	logical, physical, length uint64
	_                         [2]uint64
	flags                     uint32
	_                         [3]uint32
}

// fiemapRequest is struct fiemap with room for its extents.
type fiemapRequest struct {
	start, length        uint64
	flags, mapped, count uint32
	_                    uint32
	extents              [8]fiemapExtent
}

// fileMetaExtents answers the device extents of the first two pages of
// the file at path, the meta pages at the engine's default page size,
// which every store bolttable creates has.
func fileMetaExtents(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	meta := uint64(2 * os.Getpagesize()) //nolint:gosec // a page size is positive
	req := fiemapRequest{length: meta, flags: fiemapFlagSync}
	req.count = uint32(len(req.extents))
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), fsIocFiemap, uintptr(unsafe.Pointer(&req))); errno != 0 {
		if errors.Is(errno, syscall.EOPNOTSUPP) || errors.Is(errno, syscall.ENOTTY) {
			return nil, fmt.Errorf("%w: %w", errNoFiemap, errno)
		}
		return nil, fmt.Errorf("FIEMAP of %s: %w", path, errno)
	}
	return sectorExtents(req.extents[:min(req.mapped, req.count)], meta)
}

// sectorExtents clips extents, in file order, to the file's first length
// bytes and answers them as fault-arm's start+count in 512-byte sectors.
// Those bytes must be mapped whole, with no hole, to plain device extents
// in sectors.
func sectorExtents(extents []fiemapExtent, length uint64) ([]string, error) {
	var out []string
	at := uint64(0)
	for _, e := range extents {
		if at >= length || e.logical != at {
			break
		}
		if e.flags&fiemapNoDevice != 0 {
			return nil, fmt.Errorf("the extent at byte %d has the FIEMAP flags %#x, no plain device location", e.logical, e.flags)
		}
		end := min(e.logical+e.length, length)
		if e.physical%512 != 0 || (end-at)%512 != 0 {
			return nil, fmt.Errorf("the extent at byte %d is not whole 512-byte sectors of the device", e.logical)
		}
		out = append(out, fmt.Sprintf("%d+%d", e.physical/512, (end-at)/512))
		at = end
		if e.flags&fiemapExtentLast != 0 {
			break
		}
	}
	if at < length {
		return nil, fmt.Errorf("the bytes from %d of the first %d are not mapped to the device", at, length)
	}
	return out, nil
}
