package bolttable_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

func FuzzBlobHeader(f *testing.F) {
	valid := bolttable.EncodeBlobHeader(bolttable.BlobHeader{Base: time.Unix(1_700_000_000, 5).UTC(), Size: 3, SHA256: [32]byte{1, 2, 3}})
	f.Add(valid)
	f.Add(append(bytes.Clone(valid), "abc"...))
	f.Add(valid[:48])
	f.Add(append([]byte{2}, valid[1:]...))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		h, err := bolttable.ParseBlobHeader(b)
		if err != nil {
			return
		}
		if got := bolttable.EncodeBlobHeader(h); !bytes.Equal(got, b[:bolttable.BlobHeaderSize]) {
			t.Fatalf("header %x re-encodes to %x", b[:bolttable.BlobHeaderSize], got)
		}
	})
}
