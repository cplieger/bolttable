package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.etcd.io/bbolt"

	"github.com/cplieger/bolttable/v2"
)

// walkFile writes a store of about size bytes of live pages: the library
// bucket and a namespace of four tables, each row valueSize bytes.
func walkFile(b *testing.B, size, valueSize int) string {
	b.Helper()
	path := filepath.Join(b.TempDir(), "x.db")
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{NoSync: true})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}()
	value := bytes.Repeat([]byte{'v'}, valueSize)
	const txBytes = 32 << 20
	written, key := 0, uint64(0)
	for written < size {
		err := db.Update(func(tx *bbolt.Tx) error {
			lib, err := tx.CreateBucketIfNotExists(bolttable.LibraryBucket)
			if err != nil {
				return err
			}
			if err := lib.Put(bolttable.LayoutKeyName, []byte{0, 0, 0, 2}); err != nil {
				return err
			}
			ns, err := tx.CreateBucketIfNotExists([]byte("app"))
			if err != nil {
				return err
			}
			for n := 0; n < txBytes && written < size; n += valueSize {
				table, err := ns.CreateBucketIfNotExists(fmt.Appendf(nil, "table-%d", key%4))
				if err != nil {
					return err
				}
				if err := table.Put(binary.BigEndian.AppendUint64(nil, key), value); err != nil {
					return err
				}
				key++
				written += valueSize
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}
	return path
}

func BenchmarkReachablePageWalk(b *testing.B) {
	for _, size := range []struct {
		name  string
		bytes int
	}{{"64MiB", 64 << 20}, {"1GiB", 1 << 30}, {"4GiB", 4 << 30}} {
		for _, value := range []struct {
			name  string
			bytes int
		}{{"200B", 200}, {"64KiB", 64 << 10}} {
			b.Run(size.name+"/"+value.name, func(b *testing.B) {
				path := walkFile(b, size.bytes, value.bytes)
				f, err := os.Open(path)
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = f.Close() }()
				fi, err := f.Stat()
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				var pages uint64
				for b.Loop() {
					if pages, err = bolttable.CheckPages(f, fi.Size()); err != nil {
						b.Fatal(err)
					}
				}
				perOp := float64(b.Elapsed().Nanoseconds()) / float64(b.N)
				b.ReportMetric(perOp/float64(pages), "ns/page")
				b.ReportMetric(float64(fi.Size())/(1<<20)/(perOp/1e9), "MiB/s")
				b.ReportMetric(float64((pages+7)/8), "bitmap-bytes")
			})
		}
	}
}
