package bolttable_test

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func TestBlobsOptionsValidated(t *testing.T) {
	for _, c := range []struct {
		name string
		o    bolttable.BlobOptions
	}{
		{"an empty Layout", bolttable.BlobOptions{}},
		{"a Layout with an upper-case letter", bolttable.BlobOptions{Layout: "Test.payload"}},
		{"a Revision holding a plus", bolttable.BlobOptions{Revision: "a+b", Layout: "test.payload"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := bolttable.Blobs(c.o); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("Blobs(%+v) = %v, want ErrMisuse", c.o, err)
			}
		})
	}
	c, err := bolttable.Blobs(bolttable.BlobOptions{Revision: "a", Layout: "test.payload"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Revision() != "a+b1" || c.Format() != "bolttable.blob" {
		t.Errorf("Revision, Format = %q, %q, want a+b1, bolttable.blob", c.Revision(), c.Format())
	}
	want, err := bolttable.OpaqueDescriptor("test.payload")
	if err != nil {
		t.Fatal(err)
	}
	if c.Schema() != want {
		t.Errorf("Schema = %v, want the opaque descriptor %v", c.Schema(), want)
	}
	first, err := bolttable.Blobs(bolttable.BlobOptions{Layout: "test.payload"})
	if err != nil {
		t.Fatal(err)
	}
	if first.Revision() != "+b1" {
		t.Errorf("an empty Revision reports %q, want +b1", first.Revision())
	}
}
