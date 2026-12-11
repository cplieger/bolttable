package main

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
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

// rowsTable is the workload's table rows.
type rowsTable = bolttable.Table[uint64, []byte]

// workloadSchema is the store's schema: rows with its unique index by_tag
// and log in the durable namespace crash, scratch in the clearable
// namespace scratch.
func workloadSchema() (*bolttable.Schema, error) {
	s, _, err := declare()
	return s, err
}

// declare builds the store's schema and answers it with its table rows.
func declare() (*bolttable.Schema, *rowsTable, error) {
	s, err := bolttable.NewSchema("crashload")
	if err != nil {
		return nil, nil, err
	}
	crash, err := s.Namespace("crash", bolttable.NamespaceOptions{ID: "crash"})
	if err != nil {
		return nil, nil, err
	}
	scratch, err := s.Namespace("scratch", bolttable.NamespaceOptions{ID: "scratch", Clearable: true})
	if err != nil {
		return nil, nil, err
	}
	var rows *rowsTable
	for _, t := range []struct {
		ns       *bolttable.Namespace
		name, id string
		prefix   byte
	}{{crash, "rows", "crash.rows", 'r'}, {crash, "log", "crash.log", 'l'}, {scratch, "scratch", "scratch.scratch", 's'}} {
		tbl, err := bolttable.DefineTable(t.ns, t.prefix, t.name, bolttable.Uint64Key{}, payloadCodec{}, bolttable.TableOptions{ID: t.id})
		if err != nil {
			return nil, nil, err
		}
		if t.name == "rows" {
			rows = tbl
		}
	}
	if _, err := bolttable.DefineIndex(rows, "by_tag", bolttable.IndexOptions{Unique: true, Revision: "1"}, tagOf); err != nil {
		return nil, nil, err
	}
	return s, rows, nil
}

// tagOf is a row's by_tag entry: its payload's first eight bytes, the
// operation that wrote it, so no two rows share a tag.
func tagOf(_ uint64, p *[]byte) ([]bolttable.Entry, error) {
	if len(*p) < tagSize {
		return nil, fmt.Errorf("a payload of %d bytes holds no tag", len(*p))
	}
	return []bolttable.Entry{{Key: (*p)[:tagSize]}}, nil
}

func storeOptions() bolttable.Options { return bolttable.Options{Name: "crash", Build: "crashload"} }

func storePath(dir string) string { return filepath.Join(dir, storeName) }

// closeStore closes db within a minute, the deadline Close needs.
func closeStore(db *bolttable.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return db.Close(ctx)
}

// closeReadDB closes a read-only open within a minute.
func closeReadDB(db *bolttable.ReadDB) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return db.Close(ctx)
}
