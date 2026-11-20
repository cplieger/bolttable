package settingstore

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

// The codes a refused stage answers, the snapshot catalog's, named here
// and declared there.
const (
	codeSchemaMismatch  = "snapshot_schema_mismatch"
	codeSnapshotInvalid = "snapshot_invalid"
)

// Stage checks the settings file staged for an import's swap: every
// section's validator, then its warn, with the staged document as next and
// the running one as prev (the defaults while the handle is closed). On
// success one transaction of the staged file writes its import audit entry
// and replaces its marks by those of every path whose served value differs
// from the running document. It answers warn's field errors; a refusal
// writes nothing and answers an error carrying its code and fields.
func (s *Store[D]) Stage(ctx context.Context, staged *bolttable.DB) ([]wirestand.FieldError, error) {
	warnings, err := s.stage(ctx, staged)
	if r, ok := errors.AsType[*refusal](err); ok {
		return nil, &wirestand.Error{Code: r.Code, Message: describe(r.Fields), Fields: r.Fields}
	}
	return warnings, err
}

// stage is Stage.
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

// StageDefaults writes a reset's settings file: on a staged file holding
// no document row, in one transaction, the schema's defaults at this
// build's version with every section at revision 1, the marks of every
// path whose served value differs from the running document (none while
// the handle is closed, whose document is the defaults), and one audit
// entry "reset". A staged file that already holds a row is refused,
// unchanged, so it never overwrites a document.
func (s *Store[D]) StageDefaults(ctx context.Context, staged *bolttable.DB) error {
	return s.stageDefaults(ctx, staged)
}

// errStagedDocument refuses StageDefaults over a file holding a document.
var errStagedDocument = errors.New("settingstore: the staged file already holds a document")

// stageDefaults is StageDefaults.
func (s *Store[D]) stageDefaults(ctx context.Context, staged *bolttable.DB) error {
	next := s.c.defaults()
	prev := s.c.defaults()
	if o := s.open(); o != nil {
		prev = cloneDoc(&o.stored)
	}
	version := s.c.version
	now := time.Now().UTC()
	r := &row{
		Schema: &version, Revision: 1, Sections: map[string]uint64{}, Changed: map[string]time.Time{},
	}
	for i := range s.c.sections {
		r.Sections[s.c.sections[i].name] = 1
		r.Changed[s.c.sections[i].name] = now
	}
	// The changes are read before sealing, which rewrites next's secrets.
	paths, err := s.importChanges(r, &prev, &next)
	if err != nil {
		return err
	}
	if failed, serr := s.c.sealSecrets(&next); serr != nil {
		s.logger.Error("settingstore: a secret did not seal, so the reset was not staged",
			"store", s.c.name, "paths", failed)
		return serr
	}
	if r.Document, err = json.Marshal(&next, storedJSON); err != nil {
		return fmt.Errorf("encode the document: %w", err)
	}
	if len(r.Document) > maxDocument {
		return formatError("the defaults are over 1 MiB encoded")
	}
	return staged.Update(ctx, func(tx *bolttable.Tx) error {
		switch _, found, gerr := s.table.Get(tx.Read(), documentKey); {
		case gerr != nil:
			return gerr
		case found:
			return errStagedDocument
		}
		return s.writeRow(ctx, tx, r, &Entry{At: now, Op: "reset", Paths: paths, Revision: 1})
	})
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
