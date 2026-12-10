package main

import (
	"bytes"
	"context"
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

// workloadSchema is the store's schema: rows and log in the durable
// namespace crash, scratch in the clearable namespace scratch.
func workloadSchema() (*bolttable.Schema, error) {
	s, err := bolttable.NewSchema("crashload")
	if err != nil {
		return nil, err
	}
	crash, err := s.Namespace("crash", bolttable.NamespaceOptions{ID: "crash"})
	if err != nil {
		return nil, err
	}
	scratch, err := s.Namespace("scratch", bolttable.NamespaceOptions{ID: "scratch", Clearable: true})
	if err != nil {
		return nil, err
	}
	for _, t := range []struct {
		ns       *bolttable.Namespace
		name, id string
		prefix   byte
	}{{crash, "rows", "crash.rows", 'r'}, {crash, "log", "crash.log", 'l'}, {scratch, "scratch", "scratch.scratch", 's'}} {
		if _, err := bolttable.DefineTable(t.ns, t.prefix, t.name, bolttable.Uint64Key{}, payloadCodec{}, bolttable.TableOptions{ID: t.id}); err != nil {
			return nil, err
		}
	}
	return s, nil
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
