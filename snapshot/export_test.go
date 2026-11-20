package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"go.etcd.io/bbolt"
)

// The bytes the export tests look for in an archive's parts.
const (
	productMarker  = "product-row-7f3a9c"
	accountMarker  = "account-row-2b81d4"
	settingsSecret = "sealed-settings-secret-e60d1b"
)

// exportFixture is a Snapshot over a fresh fixture whose handles are open,
// with a row in the product and accounts files and a stand-in for a sealed
// secret in the settings file.
func exportFixture(t *testing.T) (*fixture, *Snapshot) {
	t.Helper()
	f := newFixture(t)
	f.writeSettingsSecret(t)
	c := f.config(t)
	for _, part := range partOrder {
		if err := c.part(part).live.Open(); err != nil {
			t.Fatal(err)
		}
	}
	f.writeRows(t, c.data.live, c.accounts.live)
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return f, s
}

// writeSettingsSecret writes the settings file with settingsSecret in its
// first table's bucket, as the settings store keeps a sealed value: bytes
// the file holds and no other part may.
func (f *fixture) writeSettingsSecret(t *testing.T) {
	t.Helper()
	l, err := bolttable.NewLive(f.paths.Settings, schemaOf(partSettings), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(l.Open(), l.Close()); err != nil {
		t.Fatal(err)
	}
	db, err := bbolt.Open(f.paths.Settings, 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(partSettings)).Bucket([]byte{1})
		if b == nil {
			return errors.New("the settings file has no first table")
		}
		return b.Put([]byte("probe"), []byte(settingsSecret))
	})
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
}

// writeRows puts a product row and an account row through their handles.
func (f *fixture) writeRows(t *testing.T, data, accounts *bolttable.Live) {
	t.Helper()
	ctx := t.Context()
	if err := data.Update(ctx, func(tx *bolttable.Tx) error {
		for i := range uint64(50) {
			if err := productItems.Put(tx, i+1, &item{Name: productMarker}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Update(ctx, func(tx *bolttable.Tx) error {
		return accountRows.Put(tx, 1, &account{Login: accountMarker})
	}); err != nil {
		t.Fatal(err)
	}
}

// exportBytes is s's archive of parts.
func exportBytes(t *testing.T, s *Snapshot, parts ...string) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := s.Export(t.Context(), parts, &b); err != nil {
		t.Fatalf("Export(%q) = %v", parts, err)
	}
	return b.Bytes()
}

// closeHandles closes every part's handle of s.
func closeHandles(t *testing.T, s *Snapshot) {
	t.Helper()
	for _, part := range partOrder {
		if l := s.c.part(part).live; l != nil {
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// walkFile is every key of the bbolt file at path, each bucket's path
// before it, mapped to its value in hex: the file's content, whatever its
// page layout.
func walkFile(t *testing.T, path string) map[string]string {
	t.Helper()
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	out := map[string]string{}
	var walk func(prefix string, b *bbolt.Bucket) error
	walk = func(prefix string, b *bbolt.Bucket) error {
		return b.ForEach(func(k, v []byte) error {
			key := prefix + "/" + hex.EncodeToString(k)
			if v == nil {
				if child := b.Bucket(k); child != nil {
					out[key] = "bucket"
					return walk(key, child)
				}
			}
			out[key] = hex.EncodeToString(v)
			return nil
		})
	}
	if err := db.View(func(tx *bbolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
			key := hex.EncodeToString(name)
			out[key] = "bucket"
			return walk(key, b)
		})
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

// spanFile writes the bytes of part's span in archive to a file and answers
// its path.
func spanFile(t *testing.T, archive []byte, v *verified, part string) string {
	t.Helper()
	sp := v.spans[part]
	path := filepath.Join(t.TempDir(), entryName(part))
	if err := os.WriteFile(path, archive[sp.offset:sp.offset+sp.size], 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// assertNoExportDirs fails t when an export left its directory in the
// spool directory.
func assertNoExportDirs(t *testing.T, spool string) {
	t.Helper()
	entries, err := os.ReadDir(spool)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), exportDirPrefix) {
			t.Errorf("the spool directory still holds %s", e.Name())
		}
	}
}

// exportMixes are the part mixes an export is checked for.
var exportMixes = [][]string{
	{partData},
	{partSettings},
	{partAccounts},
	{partSettings, partAccounts},
	{partData, partSettings, partAccounts},
}

func TestExportRoundTripsThroughReader(t *testing.T) {
	for _, mix := range exportMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			f, s := exportFixture(t)
			archive := exportBytes(t, s, mix...)
			v, err := s.readArchive(t.Context(), bytes.NewReader(archive), int64(len(archive)), mix)
			if err != nil {
				t.Fatalf("readArchive = %v", err)
			}
			if v.manifest.App != "media_app" || v.manifest.AppVersion != "3.2.0" {
				t.Errorf("manifest app %q version %q", v.manifest.App, v.manifest.AppVersion)
			}
			if got := slices.Sorted(maps.Keys(v.manifest.Parts)); !slices.Equal(got, slices.Sorted(slices.Values(mix))) {
				t.Errorf("manifest parts = %q, want %q", got, mix)
			}
			closeHandles(t, s)
			for _, part := range mix {
				want := walkFile(t, f.paths.live(part))
				if got := walkFile(t, spanFile(t, archive, v, part)); !maps.Equal(got, want) {
					t.Errorf("%s part holds %d keys, the live file %d; they differ", part, len(got), len(want))
				}
			}
		})
	}
}

func TestExportManifestNamesSchemasAndTime(t *testing.T) {
	_, s := exportFixture(t)
	s.c.data.version, s.c.settings.version = 12, 4
	s.c.accountsSchema = AccountsSchema{Store: 3, Codec: 2}
	at := time.Date(2026, 11, 20, 9, 30, 15, 123456789, time.FixedZone("x", 3600))
	s.c.now = func() time.Time { return at }
	archive := exportBytes(t, s, partData, partSettings, partAccounts)
	tr := tar.NewReader(bytes.NewReader(archive))
	hdr, err := tr.Next()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(tr)
	if err != nil {
		t.Fatal(err)
	}
	m, err := parseManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := at.UTC().Truncate(time.Second)
	if !m.Created.Equal(want) || m.Created.Location() != time.UTC {
		t.Errorf("created = %v, want %v in UTC", m.Created, want)
	}
	if !hdr.ModTime.Equal(want) {
		t.Errorf("manifest entry time = %v, want %v", hdr.ModTime, want)
	}
	for part, schema := range map[string]string{partData: "12", partSettings: "4", partAccounts: `{"store":3,"codec":2}`} {
		if got := string(m.Parts[part].Schema); got != schema {
			t.Errorf("%s schema = %s, want %s", part, got, schema)
		}
	}
	if m.Format != manifestFormat {
		t.Errorf("format = %d", m.Format)
	}
}

func TestArchivePartsAreWholeFiles(t *testing.T) {
	_, s := exportFixture(t)
	archive := exportBytes(t, s, partData, partSettings, partAccounts)
	v, err := s.readArchive(t.Context(), bytes.NewReader(archive), int64(len(archive)), []string{partData, partSettings, partAccounts})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, part := range partOrder {
		// Backup's page layout varies from copy to copy, so the copies are
		// compared key by key.
		path := filepath.Join(dir, part+".backup")
		if err := s.c.part(part).live.Backup(t.Context(), path); err != nil {
			t.Fatal(err)
		}
		want := walkFile(t, path)
		if got := walkFile(t, spanFile(t, archive, v, part)); !maps.Equal(got, want) {
			t.Errorf("%s part holds %d keys, a backup of its file %d; they differ", part, len(got), len(want))
		}
	}
	span := func(part string) []byte { sp := v.spans[part]; return archive[sp.offset : sp.offset+sp.size] }
	for _, c := range []struct {
		part, marker string
		want         bool
	}{
		{partData, productMarker, true},
		{partData, settingsSecret, false},
		{partData, accountMarker, false},
		{partSettings, settingsSecret, true},
		{partSettings, productMarker, false},
		{partSettings, accountMarker, false},
		{partAccounts, accountMarker, true},
		{partAccounts, productMarker, false},
		{partAccounts, settingsSecret, false},
	} {
		if got := bytes.Contains(span(c.part), []byte(c.marker)); got != c.want {
			t.Errorf("%s part holds %s: %v, want %v", c.part, c.marker, got, c.want)
		}
	}
}

func TestExportOfRunningAppWhereReadOnlyIsLocked(t *testing.T) {
	f, s := exportFixture(t)
	for _, part := range partOrder {
		rdb, err := bolttable.OpenReadOnly(f.paths.live(part), schemaOf(part), bolttable.ReadOptions{})
		if err == nil {
			_ = rdb.Close()
		}
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Fatalf("OpenReadOnly of the running %s file = %v, want ErrLocked", part, err)
		}
	}
	archive := exportBytes(t, s, partData, partSettings, partAccounts)
	if _, err := s.readArchive(t.Context(), bytes.NewReader(archive), int64(len(archive)), []string{partData}); err != nil {
		t.Errorf("readArchive = %v", err)
	}
}

func TestExportHoldsNoKeyFile(t *testing.T) {
	f, s := exportFixture(t)
	archive := exportBytes(t, s, partData, partSettings, partAccounts)
	tr := tar.NewReader(bytes.NewReader(archive))
	var names []string
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, hdr.Name)
		if hdr.Typeflag != tar.TypeReg || hdr.Mode != 0o600 || hdr.Format != tar.FormatUSTAR || hdr.Linkname != "" || len(hdr.PAXRecords) != 0 {
			t.Errorf("%s: type %c mode %o format %v link %q pax %v, want a USTAR regular file at 0600", hdr.Name, hdr.Typeflag, hdr.Mode, hdr.Format, hdr.Linkname, hdr.PAXRecords)
		}
	}
	if want := []string{entryManifest, "accounts.db", "settings.db", "data.db"}; !slices.Equal(names, want) {
		t.Errorf("entries = %q, want %q", names, want)
	}
	for _, seed := range []string{"current", "previous"} {
		key, _ := fakeKey(seed)
		if bytes.Contains(archive, key) || bytes.Contains(archive, []byte(hex.EncodeToString(key))) {
			t.Errorf("the archive holds the %s key", seed)
		}
	}
	assertNoExportDirs(t, f.spool)
}

func TestExportHeaderOverUSTARSize(t *testing.T) {
	mod := time.Date(2026, 11, 20, 9, 30, 15, 0, time.UTC)
	for _, c := range []struct {
		name   string
		size   int64
		format tar.Format
	}{
		{"largest_ustar", ustarMaxSize, tar.FormatUSTAR},
		{"over_ustar", ustarMaxSize + 1, tar.FormatPAX},
	} {
		t.Run(c.name, func(t *testing.T) {
			var b bytes.Buffer
			tw := tar.NewWriter(&b)
			if err := tw.WriteHeader(entryHeader("data.db", c.size, mod)); err != nil {
				t.Fatalf("WriteHeader = %v", err)
			}
			hdr, err := tar.NewReader(&b).Next()
			if err != nil {
				t.Fatal(err)
			}
			if hdr.Size != c.size || hdr.Format != c.format || hdr.Name != "data.db" {
				t.Errorf("read back size %d format %v name %q, want %d %v", hdr.Size, hdr.Format, hdr.Name, c.size, c.format)
			}
			if err := admitHeader(hdr, hdr.Name); err != nil {
				t.Errorf("the reader refuses the header: %v", err)
			}
		})
	}
}

func TestExportStrandedTempsRemoved(t *testing.T) {
	f := newFixture(t)
	stranded := filepath.Join(f.spool, exportDirPrefix+"4021")
	if err := os.MkdirAll(filepath.Join(stranded, "inner"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stranded, "inner", "data.db"), []byte("half a copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	kept := map[string]bool{
		filepath.Join(f.spool, "spooled-request"):         false,
		filepath.Join(f.spool, exportDirPrefix+"as-file"): false,
		filepath.Join(f.spool, "other-dir"):               true,
	}
	for path, dir := range kept {
		var err error
		if dir {
			err = os.Mkdir(path, 0o700)
		} else {
			err = os.WriteFile(path, []byte("spool"), 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := newSnapshot(f.config(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(stranded); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the stranded export directory is still there: %v", err)
	}
	for path := range kept {
		if _, err := os.Lstat(path); err != nil {
			t.Errorf("%s was removed: %v", filepath.Base(path), err)
		}
	}
}

func TestExportWithoutKeyWritesNothing(t *testing.T) {
	cases := map[string]struct {
		edit    func(t *testing.T, s *Snapshot)
		parts   []string
		wantErr error
	}{
		"no_key": {
			edit:    func(_ *testing.T, s *Snapshot) { s.c.keys = fakeKeys{keyless: true} },
			parts:   []string{partData, partSettings},
			wantErr: errNoKey,
		},
		"a_part_that_cannot_be_copied": {
			edit: func(t *testing.T, s *Snapshot) {
				if err := s.c.data.live.Close(); err != nil {
					t.Fatal(err)
				}
			},
			parts:   []string{partData, partSettings, partAccounts},
			wantErr: bolttable.ErrClosed,
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f, s := exportFixture(t)
			c.edit(t, s)
			var b bytes.Buffer
			err := s.Export(t.Context(), c.parts, &b)
			if !errors.Is(err, c.wantErr) {
				t.Errorf("Export = %v, want %v", err, c.wantErr)
			}
			if b.Len() != 0 {
				t.Errorf("Export wrote %d bytes before failing", b.Len())
			}
			assertNoExportDirs(t, f.spool)
		})
	}
}

func TestExportRefusesParts(t *testing.T) {
	for name, parts := range map[string][]string{
		"none":    nil,
		"unknown": {"sealing"},
		"twice":   {partData, partData},
	} {
		t.Run(name, func(t *testing.T) {
			f, s := exportFixture(t)
			var b bytes.Buffer
			err := s.Export(t.Context(), parts, &b)
			if err == nil || errors.As(err, new(*refusal)) {
				t.Errorf("Export(%q) = %v, want the caller's error", parts, err)
			}
			if b.Len() != 0 {
				t.Errorf("Export wrote %d bytes", b.Len())
			}
			assertNoExportDirs(t, f.spool)
		})
	}
}

// blockingCopy makes backupLive's next call block until its context ends,
// then take hold before it returns; entered is closed when the copy starts
// and returned set when it has returned.
type blockingCopy struct {
	entered  chan struct{}
	release  chan struct{}
	returned atomic.Bool
	once     sync.Once
	// ignoreCtx keeps the copy running after its context ends, until
	// release is closed.
	ignoreCtx bool
}

func (b *blockingCopy) install(t *testing.T) {
	t.Helper()
	b.entered, b.release = make(chan struct{}), make(chan struct{})
	orig := backupLive
	t.Cleanup(func() { backupLive = orig })
	backupLive = func(l *bolttable.Live, ctx context.Context, path string) error {
		first := false
		b.once.Do(func() { first = true })
		if !first {
			return orig(l, ctx, path)
		}
		close(b.entered)
		if b.ignoreCtx {
			<-b.release
		} else {
			<-ctx.Done()
			time.Sleep(50 * time.Millisecond) // the copy's last keys after the cancel
		}
		b.returned.Store(true)
		return ctx.Err()
	}
}

// waitClosed fails t unless ch closes within 10 s.
func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("waited 10 s for %s", what)
	}
}

func TestExportCancelledWaitsForCopy(t *testing.T) {
	f, s := exportFixture(t)
	var bc blockingCopy
	bc.install(t)
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- s.Export(context.WithoutCancel(t.Context()), []string{partData}, &out) }()
	waitClosed(t, bc.entered, "the export's copy to start")
	hctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	resume, err := s.exports.hold(hctx)
	if err != nil {
		t.Fatalf("hold = %v", err)
	}
	if !bc.returned.Load() {
		t.Error("hold returned while the export's copy was still reading the file")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("the cancelled export answered %v, want context.Canceled", err)
	}
	if out.Len() != 0 {
		t.Errorf("the cancelled export wrote %d bytes", out.Len())
	}
	var b bytes.Buffer
	err = s.Export(t.Context(), []string{partData}, &b)
	r := wantRefusal(t, err, codeBusy)
	if r.Retry != busyRetry {
		t.Errorf("retry = %v, want %v", r.Retry, busyRetry)
	}
	if b.Len() != 0 {
		t.Errorf("a refused export wrote %d bytes", b.Len())
	}
	resume()
	if archive := exportBytes(t, s, partData); len(archive) == 0 {
		t.Error("an export after resume wrote nothing")
	}
	assertNoExportDirs(t, f.spool)
}

func TestExportHoldBoundedByContext(t *testing.T) {
	_, s := exportFixture(t)
	bc := blockingCopy{ignoreCtx: true}
	bc.install(t)
	done := make(chan error, 1)
	go func() { done <- s.Export(context.WithoutCancel(t.Context()), []string{partData}, io.Discard) }()
	waitClosed(t, bc.entered, "the export's copy to start")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	resume, err := s.exports.hold(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("hold past its context = %v, want DeadlineExceeded", err)
	}
	close(bc.release)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("the export answered %v, want context.Canceled", err)
	}
	if resume == nil {
		t.Fatal("hold answered no resume")
	}
	resume()
	if archive := exportBytes(t, s, partData); len(archive) == 0 {
		t.Error("an export after resume wrote nothing")
	}
}

// holdOnWrite holds s's exports at its first write, as an import's swap
// cutting an export short while it writes its archive.
type holdOnWrite struct {
	s      *Snapshot
	resume func()
	err    error
	n      int
}

func (h *holdOnWrite) Write(p []byte) (int, error) {
	if h.resume == nil {
		h.resume, h.err = h.s.exports.hold(context.Background())
	}
	h.n += len(p)
	return len(p), nil
}

func TestExportCancelledWhileWriting(t *testing.T) {
	f, s := exportFixture(t)
	w := &holdOnWrite{s: s}
	err := s.Export(t.Context(), []string{partData, partSettings, partAccounts}, w)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Export cut short while writing = %v, want context.Canceled", err)
	}
	if w.err != nil {
		t.Errorf("hold = %v", w.err)
	}
	if w.resume != nil {
		w.resume()
	}
	assertNoExportDirs(t, f.spool)
}

// cliFixture is a Snapshot of a process that opens no handle, as the CLI
// against a stopped app: Recover's locks, no Live, the rows written by an
// earlier run of the app.
func cliFixture(t *testing.T) (*fixture, *Snapshot, *Files) {
	t.Helper()
	f := newFixture(t)
	f.writeSettingsSecret(t)
	files := recoverFixture(t, f.paths)
	var lives []*bolttable.Live
	for _, part := range partOrder {
		l, err := bolttable.NewLive(f.paths.live(part), schemaOf(part), bolttable.Options{Lock: files.Lock(part)})
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Open(); err != nil {
			t.Fatal(err)
		}
		lives = append(lives, l)
	}
	f.writeRows(t, lives[2], lives[0])
	for _, l := range lives {
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	}
	c := &engineConfig{
		paths:          f.paths,
		files:          files,
		keys:           fakeKeys{},
		app:            "media_app",
		appVersion:     "3.2.0",
		spoolDir:       f.spool,
		accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	}
	for _, part := range partOrder {
		*c.part(part) = file{schema: schemaOf(part), version: 1}
	}
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	return f, s, files
}

func TestExportWithoutHandle(t *testing.T) {
	f, s, files := cliFixture(t)
	before := map[string]map[string]string{}
	for _, part := range partOrder {
		before[part] = walkFile(t, f.paths.live(part))
	}
	all := []string{partData, partSettings, partAccounts}
	archive := exportBytes(t, s, all...)
	v, err := s.readArchive(t.Context(), bytes.NewReader(archive), int64(len(archive)), all)
	if err != nil {
		t.Fatalf("readArchive = %v", err)
	}
	for _, part := range partOrder {
		if got := walkFile(t, spanFile(t, archive, v, part)); !maps.Equal(got, before[part]) {
			t.Errorf("%s part differs from its file", part)
		}
		assertLocked(t, f.paths.live(part))
		l, err := bolttable.NewLive(f.paths.live(part), schemaOf(part), bolttable.Options{Lock: files.Lock(part)})
		if err != nil {
			t.Errorf("a handle under the %s lock after the export: %v", part, err)
			continue
		}
		_ = l.Close()
	}
}

func TestExportWithoutHandleOfAbsentFile(t *testing.T) {
	f, s, _ := cliFixture(t)
	if err := os.Remove(f.paths.Data); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := s.Export(t.Context(), []string{partData}, &b); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Export of an absent data file = %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Lstat(f.paths.Data); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the export made the absent file: %v", err)
	}
	if b.Len() != 0 {
		t.Errorf("Export wrote %d bytes", b.Len())
	}
}

func TestExportRefusedWhileBlocked(t *testing.T) {
	f, s, files := cliFixture(t)
	files.outcome.Blocked = &Blocked{State: stateFinishFailed, Paths: []string{f.paths.Data}, Err: errors.New("rename failed")}
	before := scanTree(t, f.dir)
	var b bytes.Buffer
	err := s.Export(t.Context(), []string{partSettings}, &b)
	r := wantRefusal(t, err, codeBlocked)
	if r.Detail["state"] != stateFinishFailed {
		t.Errorf("detail = %v, want the state named", r.Detail)
	}
	if b.Len() != 0 {
		t.Errorf("Export wrote %d bytes", b.Len())
	}
	if after := scanTree(t, f.dir); !maps.Equal(before, after) {
		t.Error("a refused export changed the tree")
	}
}
