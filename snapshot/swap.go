package snapshot

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/cplieger/bolttable/internal/wirestand"
)

// The swap's bounds.
var (
	// quietAllWait bounds QuietAll: a quiescer's 10 s cancel of running
	// requests plus 5 s for cancelled work to return.
	quietAllWait = 15 * time.Second
	// swapDrain bounds a swap's wait for its handle's calls in flight.
	swapDrain = 10 * time.Second
)

// maintenance is what an operation quieted, by level; each level resumes
// in reverse of the order it was entered.
type maintenance struct {
	writes, all []func()
}

// enter quiets at level, in order, each of qs not yet entered there. On an
// error, which holds nothing of the quiescer that answered it, the ones
// already entered stay entered, for leave or a later enter.
func (m *maintenance) enter(ctx context.Context, qs []wirestand.Quiescer, level quiet) error {
	list := &m.writes
	if level == quietAll {
		list = &m.all
	}
	for i := len(*list); i < len(qs); i++ {
		resume, err := qs[i].Quiesce(ctx, level)
		if err != nil {
			return fmt.Errorf("snapshot: quiesce %d of %d: %w", i+1, len(qs), err)
		}
		*list = append(*list, resume)
	}
	return nil
}

// leave resumes level's quiescers in reverse.
func (m *maintenance) leave(level quiet) {
	list := &m.writes
	if level == quietAll {
		list = &m.all
	}
	for _, resume := range slices.Backward(*list) {
		resume()
	}
	*list = nil
}

// swapFile replaces f's live file by its staged one.
func (s *Snapshot) swapFile(ctx context.Context, f *markerFile) error {
	return s.swapPart(ctx, f.Part, func() error { return renameIn(s.c.fs, f, !f.LiveAbsent) })
}

// swapPart runs rename through part's handle when it has one, whose Swap
// closes it around the rename and reopens it.
func (s *Snapshot) swapPart(ctx context.Context, part string, rename func() error) error {
	live := s.c.part(part).live
	if live == nil {
		return rename()
	}
	ctx, cancel := context.WithTimeout(ctx, swapDrain)
	defer cancel()
	return live.Swap(ctx, rename)
}

// renameIn sets the live file aside as its .pre-import when setAside, then
// renames the staged file to the live path.
func renameIn(fsy fsys, f *markerFile, setAside bool) error {
	if setAside {
		if err := fsy.rename(f.Live, f.PreImport); err != nil {
			return err
		}
	}
	// Without this sync a crash could persist the staged rename and lose a
	// set-aside rename made here or by a process that died after it, and the
	// old file with it.
	if err := fsy.syncDir(filepath.Dir(f.Live)); err != nil {
		return err
	}
	return fsy.rename(f.Staged, f.Live)
}
