package settingstore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable"
)

// staging is one staged settings file and what stage answered over it.
type staging struct {
	err      error
	path     string
	before   []byte
	warnings []fieldError
}

// stageArchive takes the steps an import takes before its commit point:
// a Backup of the settings file at archive, opened read-only, to
// <path>.import, then stage over it, the staged file closed after. before
// holds the staged file's bytes ahead of stage.
func stageArchive(ctx context.Context, t *testing.T, s *Store[testDoc], path, archive string) staging {
	t.Helper()
	return stageArchiveWith(ctx, t, s.stage, path, archive)
}

// stageArchiveWith is stageArchive through the given stage function.
func stageArchiveWith(ctx context.Context, t *testing.T, stage func(context.Context, *bolttable.DB) ([]fieldError, error), path, archive string) staging {
	t.Helper()
	st := staging{path: path + ".import"}
	src, err := bolttable.OpenReadOnly(archive, FileSchema(), bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := src.Backup(ctx, st.path); err != nil {
		t.Fatal(err)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	if st.before, err = os.ReadFile(st.path); err != nil {
		t.Fatal(err)
	}
	db, err := bolttable.Open(st.path, FileSchema(), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	st.warnings, st.err = stage(ctx, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return st
}

// importSettings imports the settings file at archive into s, whose handle
// live serves the file at path: stageArchive, then a swap renaming the
// staged file over the live one. A refused stage swaps nothing.
func importSettings(t *testing.T, s *Store[testDoc], live *bolttable.Live, path, archive string) staging {
	t.Helper()
	st := stageArchive(t.Context(), t, s, path, archive)
	if st.err != nil {
		return st
	}
	if err := live.Swap(t.Context(), func() error { return os.Rename(st.path, path) }); err != nil {
		t.Fatal(err)
	}
	return st
}

// archiveOf writes raw as the document row of a settings file of its own,
// another deployment's, and answers its path.
func archiveOf(t *testing.T, raw string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "archive.db")
	putRow(t, path, raw)
	return path
}

// libraryDocument is the default document with the library's port and
// ceiling as given.
func libraryDocument(port, ceiling int) string {
	return fmt.Sprintf(`{"arr":{"url":"http://arr.local","api_key":null,"indexers":[]},"library":{"port":%d,"ceiling":%d}}`, port, ceiling)
}

// libraryValue is a save body's value of the library section.
func libraryBody(port, ceiling int) string {
	return fmt.Sprintf(`{"port":%d,"ceiling":%d}`, port, ceiling)
}
