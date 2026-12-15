package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// storeName is the workload's one store, in its directory.
const storeName = "crash.db"

// payloadCodec stores a payload's bytes as given: /v2 ships no bytes
// codec, so the workload defines its own.
type payloadCodec struct{}

func (payloadCodec) Format() string   { return "crashload.payload" }
func (payloadCodec) Revision() string { return "1" }

func (payloadCodec) Append(dst []byte, v *[]byte) ([]byte, error) { return append(dst, *v...), nil }

func (payloadCodec) Decode(b []byte, v *[]byte) error {
	*v = bytes.Clone(b)
	return nil
}

func (payloadCodec) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("crashload.payload"))
}

// scratchCodec is scratch's value codec: payloadCodec under the revision
// rev, which each clearing reopen of the clear phase raises by one.
type scratchCodec struct {
	payloadCodec
	rev int
}

func (c scratchCodec) Revision() string { return strconv.Itoa(c.rev) }

// lastScratch is scratch's revision after the clear phase, which every
// later open and every check declares.
const lastScratch = 3

// rowsTable is the workload's table rows.
type rowsTable = bolttable.Table[uint64, []byte]

// tables are the workload's tables, index and counter: rows, its cascade
// child parts, rows' index by_tag and its counter count, and log, which
// an operation writes, and scratch, which the clear phase fills and
// clears.
type tables struct {
	rows    *rowsTable
	log     *rowsTable
	scratch *rowsTable
	parts   *bolttable.Table[[]byte, []byte]
	blobs   *bolttable.Table[uint64, bolttable.Blob]
	byTag   *bolttable.Index[uint64, []byte]
	count   *bolttable.Counter[uint64, []byte]
}

// workloadSchema is the store's schema with scratch at its revision rev:
// rows with its unique index by_tag, its counter count and its cascade
// children parts and blobs, and log, in the durable namespace crash;
// scratch in the clearable namespace scratch.
func workloadSchema(rev int) (*bolttable.Schema, error) {
	s, _, err := declare(rev)
	return s, err
}

// declare builds the store's schema with scratch at its revision rev and
// answers it with the tables an operation writes.
func declare(rev int) (*bolttable.Schema, *tables, error) {
	s, err := bolttable.NewSchema("crashload")
	if err != nil {
		return nil, nil, err
	}
	crash, err := s.Namespace("crash", bolttable.NamespaceOptions{ID: "crash"})
	if err != nil {
		return nil, nil, err
	}
	scratch, err := s.Namespace(scratchNS, bolttable.NamespaceOptions{ID: scratchNS, Clearable: true})
	if err != nil {
		return nil, nil, err
	}
	var rows, log *rowsTable
	for _, t := range []struct {
		ns       *bolttable.Namespace
		name, id string
		prefix   byte
	}{{crash, "rows", "crash.rows", 'r'}, {crash, "log", "crash.log", 'l'}} {
		tbl, derr := bolttable.DefineTable(t.ns, t.prefix, t.name, bolttable.Uint64Key{}, payloadCodec{}, bolttable.TableOptions{ID: t.id})
		if derr != nil {
			return nil, nil, derr
		}
		switch t.name {
		case "rows":
			rows = tbl
		case "log":
			log = tbl
		}
	}
	t := &tables{rows: rows, log: log}
	if t.scratch, err = bolttable.DefineTable(scratch, 's', "scratch", bolttable.Uint64Key{}, bolttable.Codec[[]byte](scratchCodec{rev: rev}), bolttable.TableOptions{ID: scratchTable}); err != nil {
		return nil, nil, err
	}
	if t.byTag, err = bolttable.DefineIndex(rows, "by_tag", bolttable.IndexOptions{Unique: true, Revision: "1"}, tagOf); err != nil {
		return nil, nil, err
	}
	if t.count, err = bolttable.DefineCounter(rows, "count", bolttable.CounterOptions{Revision: "1"}, oneRow); err != nil {
		return nil, nil, err
	}
	if t.parts, err = bolttable.DefineTable(crash, 'p', "parts", bolttable.BytesKey{}, payloadCodec{}, bolttable.TableOptions{ID: "crash.parts"}); err != nil {
		return nil, nil, err
	}
	if _, err = bolttable.DefineCascadePrefix(rows, t.parts, "parts", rowKey, bolttable.CascadeOptions[uint64, []byte, []byte]{Revision: "1", OwnerKey: partOwner}); err != nil {
		return nil, nil, err
	}
	if t.blobs, err = declareBlobs(crash, rows); err != nil {
		return nil, nil, err
	}
	return s, t, nil
}

// declareBlobs declares blobs, the blob table in crash, as a cascade
// child of rows.
func declareBlobs(crash *bolttable.Namespace, rows *rowsTable) (*bolttable.Table[uint64, bolttable.Blob], error) {
	codec, err := bolttable.Blobs(bolttable.BlobOptions{Layout: "crashload.payload"})
	if err != nil {
		return nil, err
	}
	blobs, err := bolttable.DefineTable(crash, 'b', "blobs", bolttable.Uint64Key{}, codec, bolttable.TableOptions{ID: "crash.blobs"})
	if err != nil {
		return nil, err
	}
	if _, err = bolttable.DefineCascadePrefix(rows, blobs, "blobs", rowKey, bolttable.CascadeOptions[uint64, uint64, bolttable.Blob]{Revision: "1", OwnerKey: blobOwner}); err != nil {
		return nil, err
	}
	return blobs, nil
}

// oneRow is count's weight: each row counts one.
func oneRow(uint64, *[]byte) (int64, error) { return 1, nil }

// rowKey is row i's encoded key, the prefix of its parts' keys.
func rowKey(i uint64) []byte { return binary.BigEndian.AppendUint64(nil, i) }

// partOwner names a part's row from the part key's first eight bytes.
func partOwner(k []byte) (row uint64, ok bool, err error) {
	if len(k) < 8 {
		return 0, false, fmt.Errorf("a part key of %d bytes names no row", len(k))
	}
	return binary.BigEndian.Uint64(k), true, nil
}

// blobOwner names blob i's row: row i.
func blobOwner(i uint64) (row uint64, ok bool, err error) { return i, true, nil }

// partKeys are operation i's two parts: its row key, then one byte.
func partKeys(i uint64) [][]byte {
	return [][]byte{append(rowKey(i), 'a'), append(rowKey(i), 'b')}
}

// tagOf is a row's by_tag entry: its payload's first eight bytes, the
// operation that wrote it, so no two rows share a tag.
func tagOf(_ uint64, p *[]byte) ([]bolttable.Entry, error) {
	if len(*p) < tagSize {
		return nil, fmt.Errorf("a payload of %d bytes holds no tag", len(*p))
	}
	return []bolttable.Entry{{Key: (*p)[:tagSize]}}, nil
}

func storePath(dir string) string { return filepath.Join(dir, storeName) }

// closeStore closes db within a minute, the deadline Close needs.
func closeStore(db *bolttable.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return db.Close(ctx)
}

// closeLive closes l within a minute, the deadline Close needs.
func closeLive(l *bolttable.Live) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return l.Close(ctx)
}

// reopenLive reopens l within a minute, the deadline Reopen needs.
func reopenLive(l *bolttable.Live) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return l.Reopen(ctx)
}

// closeReadDB closes a read-only open within a minute.
func closeReadDB(db *bolttable.ReadDB) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return db.Close(ctx)
}
