package snapshot

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
)

// entrySpan is where a part's bytes lie in the archive.
type entrySpan struct {
	offset, size int64
}

// verified is an archive the reader admitted for the chosen parts: each
// chosen part's bytes lie at its span and hash to the manifest's sha256.
type verified struct {
	manifest *manifest
	spans    map[string]entrySpan
	// parts are the chosen parts in swap order.
	parts []string
}

// memberApp names the manifest's app member, and the field an archive of
// another app is refused at.
const memberApp = "app"

// entryName is part's entry in the archive.
func entryName(part string) string { return part + ".db" }

// readArchive admits the archive of size bytes r holds for the chosen
// parts, in the order the format names: the entry rule over every header,
// the manifest and its MAC, the app, each chosen part's schema and
// presence, then each chosen part's hash. A refusal is a *refusal; a
// parts list that names no part, an unknown one or one twice is the
// caller's error. It reads r and writes nothing.
func (s *Snapshot) readArchive(ctx context.Context, r io.ReadSeeker, size int64, parts []string) (*verified, error) {
	chosen, err := swapOrder(parts)
	if err != nil {
		return nil, err
	}
	if _, err = r.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("snapshot: read the archive: %w", err)
	}
	sc, err := s.scanEntries(r, size)
	if err != nil {
		return nil, err
	}
	raw, spans := sc.raw, sc.spans
	m, err := parseManifest(raw)
	if err != nil {
		return nil, invalidRefusal(entryManifest, err.Error())
	}
	if err := listedEntries(m, spans); err != nil {
		return nil, err
	}
	if err := verifyMAC(s.c.keys, m, raw); err != nil {
		return nil, err
	}
	if err := s.matches(m, chosen); err != nil {
		return nil, err
	}
	v := &verified{manifest: m, parts: chosen, spans: make(map[string]entrySpan, len(chosen))}
	for _, part := range chosen {
		if err := hashSpan(ctx, r, part, spans[part], m.Parts[part].SHA256); err != nil {
			return nil, err
		}
		v.spans[part] = spans[part]
	}
	return v, nil
}

// swapOrder is parts in swap order, refusing an empty list, a name that
// is no part and a part named twice.
func swapOrder(parts []string) ([]string, error) {
	if len(parts) == 0 {
		return nil, errors.New("snapshot: no parts chosen")
	}
	for i, p := range parts {
		if !slices.Contains(partOrder[:], p) {
			return nil, fmt.Errorf("snapshot: %q is not a part", p)
		}
		if slices.Contains(parts[:i], p) {
			return nil, fmt.Errorf("snapshot: part %s chosen twice", p)
		}
	}
	out := make([]string, 0, len(parts))
	for _, p := range partOrder {
		if slices.Contains(parts, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

// archiveRefusal is snapshot_invalid for an archive the entry rule
// refuses.
func archiveRefusal(format string, a ...any) *refusal {
	return invalidRefusal("archive", fmt.Sprintf(format, a...))
}

// entryScan is the header pass's state.
type entryScan struct {
	spans map[string]entrySpan
	pr    *posReader
	raw   []byte
	// sum is every entry's size so far; end is the offset after the last
	// entry's padded body.
	sum, end   int64
	maxArchive int64
}

// scanEntries is the one pass over the archive's headers, recording
// manifest.json's bytes and each part entry's span and refusing every
// entry the format does not name, before anything is checked against the
// manifest's MAC.
func (s *Snapshot) scanEntries(r io.ReadSeeker, size int64) (*entryScan, error) {
	sc := &entryScan{pr: &posReader{r: r}, spans: map[string]entrySpan{}, maxArchive: s.c.maxArchive}
	tr := tar.NewReader(sc.pr)
	for first := true; ; first = false {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, archiveRefusal("not a tar archive the format reads: %v", err)
		}
		if err := sc.entry(hdr, tr, first); err != nil {
			return nil, err
		}
	}
	if sc.raw == nil {
		return nil, archiveRefusal("no %s", entryManifest)
	}
	// Go's reader also ends an archive at the end of its bytes or after
	// one zero block, so only the offset tells the two end blocks from
	// none, one, or bytes beyond them.
	if sc.pr.pos != size || size != sc.end+1024 {
		return nil, archiveRefusal("the archive does not end with exactly two zero blocks after its last entry")
	}
	return sc, nil
}

// entry admits one header, reading manifest.json's body from tr or
// recording a part's span.
func (sc *entryScan) entry(hdr *tar.Header, tr io.Reader, first bool) error {
	name := quoteName(hdr.Name)
	if err := admitHeader(hdr, name); err != nil {
		return err
	}
	switch {
	case first && hdr.Name != entryManifest:
		return archiveRefusal("the first entry is %s, not %s", name, entryManifest)
	case hdr.Name == entryManifest && sc.raw != nil:
		return archiveRefusal("%s given twice", entryManifest)
	case hdr.Name == entryManifest:
		if hdr.Size > maxManifest {
			return archiveRefusal("%s is %d bytes, over 64 KiB", entryManifest, hdr.Size)
		}
		raw, err := io.ReadAll(tr)
		if err != nil {
			return archiveRefusal("read %s: %v", entryManifest, err)
		}
		sc.raw = raw
	default:
		if err := sc.part(hdr, name); err != nil {
			return err
		}
	}
	if sc.sum += hdr.Size; sc.sum > sc.maxArchive {
		return archiveRefusal("the entries sum to %d bytes, over the archive bound of %d", sc.sum, sc.maxArchive)
	}
	sc.end = sc.pr.pos + (hdr.Size+511)/512*512
	return nil
}

// part records the span of a part entry, refusing a name that is no
// part's, a part given twice and an entry over the archive bound.
func (sc *entryScan) part(hdr *tar.Header, name string) error {
	part, ok := strings.CutSuffix(hdr.Name, ".db")
	if !ok || !slices.Contains(partOrder[:], part) {
		return archiveRefusal("%s is not an entry the format names", name)
	}
	if _, dup := sc.spans[part]; dup {
		return archiveRefusal("%s given twice", name)
	}
	if hdr.Size > sc.maxArchive {
		return archiveRefusal("%s is %d bytes, over the archive bound of %d", name, hdr.Size, sc.maxArchive)
	}
	sc.spans[part] = entrySpan{offset: sc.pr.pos, size: hdr.Size}
	return nil
}

// admitHeader refuses an entry that is not a plain regular file: another
// type, a link name, a GNU header, or PAX records carrying a name, a link
// or a sparse layout, since each makes the entry's name or bytes other
// than its own header's.
func admitHeader(hdr *tar.Header, name string) error {
	switch {
	case hdr.Typeflag != tar.TypeReg:
		return archiveRefusal("%s is not a regular file", name)
	case hdr.Linkname != "":
		return archiveRefusal("%s has a link name", name)
	case hdr.Format != tar.FormatUSTAR && hdr.Format != tar.FormatPAX:
		return archiveRefusal("%s is in the %v format, not USTAR or PAX", name, hdr.Format)
	}
	for key := range hdr.PAXRecords {
		if key == "path" || key == "linkpath" || strings.HasPrefix(key, "GNU.sparse.") {
			return archiveRefusal("%s carries the PAX record %s", name, quoteName(key))
		}
	}
	return nil
}

// quoteName is an entry's name as a message quotes it, cut to 64 bytes
// since an archive's names are any bytes.
func quoteName(name string) string {
	if len(name) > 64 {
		return strconv.Quote(name[:64]) + "..."
	}
	return strconv.Quote(name)
}

// listedEntries refuses a part entry the manifest does not list and a
// listed part with no entry.
func listedEntries(m *manifest, spans map[string]entrySpan) error {
	for _, part := range partOrder {
		_, listed := m.Parts[part]
		_, entry := spans[part]
		switch {
		case entry && !listed:
			return archiveRefusal("%s is not listed in the manifest", entryName(part))
		case listed && !entry:
			return archiveRefusal("the manifest lists %s, and the archive has no %s", part, entryName(part))
		}
	}
	return nil
}

// matches refuses an archive of another app, then each chosen part whose
// schema is not this app's, then a chosen part the archive lacks.
func (s *Snapshot) matches(m *manifest, chosen []string) error {
	if m.App != s.c.app {
		return &refusal{Code: codeSchemaMismatch, Fields: []fieldError{{
			Path: memberApp, Code: memberApp, Message: fmt.Sprintf("archive %s, this app %s", m.App, s.c.app),
		}}}
	}
	var mismatched, missing []fieldError
	for _, part := range chosen {
		e, ok := m.Parts[part]
		if !ok {
			missing = append(missing, fieldError{Path: part, Code: fieldMissing, Message: "the archive holds no " + part + " part"})
			continue
		}
		if msg, ok := s.schemaDiffers(part, &e); ok {
			mismatched = append(mismatched, fieldError{Path: part, Code: "schema", Message: msg})
		}
	}
	if len(mismatched) > 0 {
		return &refusal{Code: codeSchemaMismatch, Fields: mismatched}
	}
	if len(missing) > 0 {
		return &refusal{Code: codePartMissing, Fields: missing}
	}
	return nil
}

// schemaDiffers names both schemas when part's line in the manifest is
// not this app's schema.
func (s *Snapshot) schemaDiffers(part string, e *partEntry) (string, bool) {
	if part == partAccounts {
		have, want := e.accounts, s.c.accountsSchema
		return fmt.Sprintf("archive store %d codec %d, this app store %d codec %d", have.Store, have.Codec, want.Store, want.Codec), have != want
	}
	have, want := e.version, s.c.part(part).version
	return fmt.Sprintf("archive %d, this app %d", have, want), have != want
}

// hashSpan refuses part's bytes at sp when their SHA-256 is not want.
func hashSpan(ctx context.Context, r io.ReadSeeker, part string, sp entrySpan, want string) error {
	if _, err := r.Seek(sp.offset, io.SeekStart); err != nil {
		return fmt.Errorf("snapshot: read the archive: %w", err)
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(ctxReader{ctx: ctx, r: r}, sp.size))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("snapshot: read the archive: %w", err)
	}
	if n != sp.size {
		return invalidRefusal(part, fmt.Sprintf("%s ends after %d of its %d bytes", entryName(part), n, sp.size))
	}
	if hex.EncodeToString(h.Sum(nil)) != want {
		return invalidRefusal(part, "its bytes do not match the manifest's sha256")
	}
	return nil
}

// posReader is r with the offset it has reached, which tar's reader moves
// by reading and by seeking over entry bodies.
type posReader struct {
	r   io.ReadSeeker
	pos int64
}

func (p *posReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.pos += int64(n)
	return n, err
}

func (p *posReader) Seek(offset int64, whence int) (int64, error) {
	pos, err := p.r.Seek(offset, whence)
	if err == nil {
		p.pos = pos
	}
	return pos, err
}

// ctxReader stops reading r once ctx ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(b []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(b)
}
