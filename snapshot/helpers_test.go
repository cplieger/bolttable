package snapshot

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/settingstore"
)

// item is a product row.
type item struct {
	Name string `json:"name"`
}

// account is an accounts row.
type account struct {
	Login string `json:"login"`
}

// The product file's and the accounts file's schemas, one table each.
var (
	productSchema  = bolttable.NewSchema("product")
	productItems   = bolttable.Must(bolttable.Define(bolttable.Must(productSchema.Namespace("product")), 1, "items", bolttable.Uint64Key{}, bolttable.JSON[item](1), bolttable.TableOptions{}))
	accountsSchema = bolttable.NewSchema("accounts")
	accountRows    = bolttable.Must(bolttable.Define(bolttable.Must(accountsSchema.Namespace("accounts")), 1, "users", bolttable.Uint64Key{}, bolttable.JSON[account](1), bolttable.TableOptions{}))
)

// errNoKey is the keyless fake's answer, as sealed's ErrNoKey.
var errNoKey = errors.New("fake keys: no key")

// errInvalidMAC is the fake's answer for an unknown id or a differing tag,
// as sealed's ErrInvalid.
var errInvalidMAC = errors.New("fake keys: invalid")

// fakeKeys is HMAC-SHA256 under a fixed test key, with a previous key it
// still verifies under, answering current false.
type fakeKeys struct {
	keyless bool
	// previous MACs under the previous key, as a sealer did before a
	// rotation.
	previous bool
}

var _ keys = fakeKeys{}

// fakeKey derives a fake key and its id from seed.
func fakeKey(seed string) (key []byte, id string) {
	sum := sha256.Sum256([]byte("test-key " + seed))
	idSum := sha256.Sum256(sum[:])
	return sum[:], hex.EncodeToString(idSum[:16])
}

func (k fakeKeys) MAC(label string, msg []byte) (string, []byte, error) {
	if k.keyless {
		return "", nil, errNoKey
	}
	seed := "current"
	if k.previous {
		seed = "previous"
	}
	key, id := fakeKey(seed)
	return id, macUnder(key, label, msg), nil
}

func (k fakeKeys) VerifyMAC(label string, msg []byte, keyID string, tag []byte) (bool, error) {
	if k.keyless {
		return false, errNoKey
	}
	for _, seed := range []string{"current", "previous"} {
		key, id := fakeKey(seed)
		if id != keyID {
			continue
		}
		if !hmac.Equal(tag, macUnder(key, label, msg)) {
			return false, errInvalidMAC
		}
		return seed == "current", nil
	}
	return false, errInvalidMAC
}

// macUnder is HMAC-SHA256 under key of label, a zero byte, and msg.
func macUnder(key []byte, label string, msg []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(label))
	h.Write([]byte{0})
	h.Write(msg)
	return h.Sum(nil)
}

// fixture is three live files' paths in two directories of a fresh tree,
// and a private spool directory.
type fixture struct {
	paths Paths
	spool string
	dir   string
}

func newFixture(t testing.TB) *fixture {
	t.Helper()
	dir := t.TempDir()
	f := &fixture{
		dir:   dir,
		spool: filepath.Join(dir, "spool"),
		paths: Paths{
			Data:     filepath.Join(dir, "data", "product.db"),
			Accounts: filepath.Join(dir, "config", "accounts.db"),
			Settings: filepath.Join(dir, "config", "settings.db"),
		},
	}
	for _, d := range []string{f.spool, filepath.Join(dir, "data"), filepath.Join(dir, "config")} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// schemaOf is part's schema in the fixture.
func schemaOf(part string) *bolttable.Schema {
	switch part {
	case partData:
		return productSchema
	case partAccounts:
		return accountsSchema
	}
	return settingstore.FileSchema()
}

// newLive is a handle on part's live file, closed at cleanup.
func (f *fixture) newLive(t testing.TB, part string) *bolttable.Live {
	t.Helper()
	l, err := bolttable.NewLive(f.paths.live(part), schemaOf(part), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

// config is a valid engineConfig over the fixture, a handle on each part.
func (f *fixture) config(t testing.TB) *engineConfig {
	t.Helper()
	resolved, err := f.paths.resolve()
	if err != nil {
		t.Fatal(err)
	}
	c := &engineConfig{
		paths:          f.paths,
		files:          &Files{paths: resolved},
		keys:           fakeKeys{},
		app:            "media_app",
		appVersion:     "3.2.0",
		spoolDir:       f.spool,
		accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	}
	for _, part := range partOrder {
		*c.part(part) = file{live: f.newLive(t, part), schema: schemaOf(part), version: 1}
	}
	return c
}

// quiescerFunc is a Quiescer of one function.
type quiescerFunc func(ctx context.Context, q quiet) (func(), error)

func (q quiescerFunc) Quiesce(ctx context.Context, level quiet) (func(), error) { return q(ctx, level) }
