package settingstore

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/cplieger/bolttable"
)

// The codes a refused stage answers, the snapshot catalog's, named here
// and declared there.
const (
	codeSchemaMismatch  = "snapshot_schema_mismatch"
	codeSnapshotInvalid = "snapshot_invalid"
)

// stage readies the settings file staged for an import's swap. Every
// section's validator, then its warn, runs with the staged document as next
// and the running one as prev, the defaults while the handle is closed. On
// success one transaction of the staged file writes its import audit entry
// and replaces its restart marks by those of every path whose served value
// differs from the running document, its document and revisions kept. It
// answers warn's field errors, which the person confirms; a refused stage
// answers a *refusal and writes nothing.
func (s *Store[D]) stage(ctx context.Context, staged *bolttable.DB) ([]fieldError, error) {
	r, next, err := s.readStaged(ctx, staged)
	if err != nil {
		return nil, err
	}
	prev := s.c.defaults()
	if o := s.open(); o != nil {
		prev = cloneDoc(&o.stored)
	}
	var fes, warnings []fieldError
	if verr := staged.View(ctx, func(tx *bolttable.ReadTx) error {
		if fes = s.validateAll(ctx, tx, &next, &prev); len(fes) > 0 {
			return nil
		}
		for i := range s.c.sections {
			if w := s.c.sections[i].warn; w != nil {
				warnings = append(warnings, w(ctx, tx, &next, &prev)...)
			}
		}
		return nil
	}); verr != nil {
		return nil, verr
	}
	if len(fes) > 0 {
		return nil, invalid(fes)
	}
	paths, err := s.importChanges(r, &prev, &next)
	if err != nil {
		return nil, err
	}
	if err := staged.Update(ctx, func(tx *bolttable.Tx) error {
		return s.writeRow(ctx, tx, r, &Entry{At: time.Now().UTC(), Op: "import", Paths: paths, Revision: r.Revision})
	}); err != nil {
		return nil, err
	}
	return warnings[:min(len(warnings), maxFieldErrors)], nil
}

// readStaged reads the staged file's row and its document strictly, its
// secrets opened. Only a row at this build's schema is staged, so an
// import never runs the upgrade chain.
func (s *Store[D]) readStaged(ctx context.Context, staged *bolttable.DB) (*row, D, error) {
	var doc D
	var raw []byte
	var found bool
	if err := staged.View(ctx, func(r *bolttable.ReadTx) error {
		var err error
		raw, found, err = s.table.Get(r, documentKey)
		return err
	}); err != nil {
		return nil, doc, err
	}
	if !found {
		return nil, doc, s.stagedInvalid("the staged file holds no document")
	}
	r, err := decodeRow(raw)
	if err != nil {
		return nil, doc, s.stagedInvalid("the staged document row does not decode")
	}
	if *r.Schema != s.c.version {
		return nil, doc, &refusal{Code: codeSchemaMismatch, Fields: []fieldError{{
			Path: s.c.name, Code: "schema", Message: fmt.Sprintf("archive %d, this app %d", *r.Schema, s.c.version),
		}}}
	}
	if len(r.Document) > maxDocument {
		return nil, doc, s.stagedInvalid("the staged document is over 1 MiB encoded")
	}
	if doc, err = s.decodeDocument(r); err != nil {
		return nil, doc, s.stagedInvalid("the staged document does not decode at this app's schema")
	}
	s.c.openSealed(&doc)
	return r, doc, nil
}

// stagedInvalid refuses a staged file this build cannot read; message
// names why, never a value.
func (s *Store[D]) stagedInvalid(message string) *refusal {
	return &refusal{Code: codeSnapshotInvalid, Fields: []fieldError{{Path: s.c.name, Code: fieldMalformed, Message: message}}}
}

// importChanges replaces r's restart marks, and the components they name,
// by those of the paths whose served value an import of next over prev
// changes, a path the environment sets serving its value either way, and
// answers, sorted, the paths whose stored value it changes.
func (s *Store[D]) importChanges(r *row, prev, next *D) ([]string, error) {
	servedPrev, servedNext := cloneDoc(prev), cloneDoc(next)
	s.applyEnv(&servedPrev)
	s.applyEnv(&servedNext)
	r.Marks, r.Components = map[string]string{}, map[string]Component{}
	var paths []string
	for i := range s.c.sections {
		sec := &s.c.sections[i]
		paths = append(paths, s.changedPaths(sec.name, prev, next)...)
		if err := sec.mark(r, s.changedPaths(sec.name, &servedPrev, &servedNext)); err != nil {
			return nil, err
		}
	}
	slices.Sort(paths)
	return paths, nil
}
