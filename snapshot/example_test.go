package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/settingstore"
)

// The shop's product file and accounts file, one table each.
var (
	shopSchema   = bolttable.NewSchema("shop")
	shopItems    = bolttable.Must(bolttable.Define(bolttable.Must(shopSchema.Namespace("shop")), 1, "items", bolttable.Uint64Key{}, bolttable.JSON[item](1), bolttable.TableOptions{}))
	shopAccounts = bolttable.NewSchema("shop_accounts")
	_            = bolttable.Must(bolttable.Define(bolttable.Must(shopAccounts.Namespace("accounts")), 1, "users", bolttable.Uint64Key{}, bolttable.JSON[account](1), bolttable.TableOptions{}))
)

func Example() {
	dir, err := os.MkdirTemp("", "snapshot-example")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	spool := filepath.Join(dir, "spool")
	if err := os.Mkdir(spool, 0o700); err != nil {
		log.Fatal(err)
	}
	paths := Paths{
		Data:     filepath.Join(dir, "data", "shop.db"),
		Accounts: filepath.Join(dir, "config", "accounts.db"),
		Settings: filepath.Join(dir, "config", "settings.db"),
	}

	// Recover is the start's first call: it makes the missing directories,
	// takes the three locks and finishes or discards what a crash left.
	files, err := Recover(paths)
	if errors.Is(err, bolttable.ErrLocked) {
		log.Fatal("another process runs the app: ", err)
	}
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = files.Close() }() // after every handle has closed
	fmt.Printf("recovered: %q\n", files.Outcome().Op)

	// Each part's one handle adopts its path's lock, so a swap's close
	// never releases it.
	handles := map[string]*bolttable.Live{}
	for _, p := range []struct {
		part, path string
		schema     *bolttable.Schema
	}{
		{"data", paths.Data, shopSchema},
		{"accounts", paths.Accounts, shopAccounts},
		{"settings", paths.Settings, settingstore.FileSchema()},
	} {
		l, err := bolttable.NewLive(p.path, p.schema, bolttable.Options{Lock: files.Lock(p.part)})
		if err != nil {
			log.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		if err := l.Open(); err != nil {
			log.Fatal(err)
		}
		handles[p.part] = l
	}
	ctx := context.Background()
	putItem := func(id uint64, name string) {
		if err := handles["data"].Update(ctx, func(tx *bolttable.Tx) error {
			return shopItems.Put(tx, id, &item{Name: name})
		}); err != nil {
			log.Fatal(err)
		}
	}
	putItem(1, "lamp")

	s, err := newSnapshot(&engineConfig{
		paths: paths, files: files, keys: fakeKeys{},
		app: "shop", appVersion: "1.4.0", spoolDir: spool,
		data:           file{live: handles["data"], schema: shopSchema, version: 1},
		accounts:       file{live: handles["accounts"], schema: shopAccounts},
		settings:       file{live: handles["settings"], schema: settingstore.FileSchema(), version: 1},
		accountsSchema: AccountsSchema{Store: 4, Codec: 1},
	})
	if err != nil {
		log.Fatal(err)
	}

	// An export of two parts: the manifest first, then each whole file.
	var archive bytes.Buffer
	if err := s.Export(ctx, []string{"data", "settings"}, &archive); err != nil {
		log.Fatal(err)
	}
	tr := tar.NewReader(bytes.NewReader(archive.Bytes()))
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("entry:", hdr.Name)
	}

	// Importing the data part replaces the product file whole, so a row
	// written after the export is gone, and the replaced file is kept for
	// one keep or revert.
	putItem(2, "chair")
	if _, err := s.importArchive(ctx, &importRequest{
		archive: bytes.NewReader(archive.Bytes()), size: int64(archive.Len()), parts: []string{"data"},
	}); err != nil {
		log.Fatal(err)
	}
	if err := handles["data"].View(ctx, func(tx *bolttable.ReadTx) error {
		return shopItems.Scan(tx, bolttable.Range{}, func(_ uint64, it *item) (bool, error) {
			fmt.Println("item:", it.Name)
			return true, nil
		})
	}); err != nil {
		log.Fatal(err)
	}
	if k, ok := files.Kept(); ok {
		fmt.Printf("kept: %s of %v\n", k.Op, k.Parts)
	}
	// Output:
	// recovered: ""
	// entry: manifest.json
	// entry: settings.db
	// entry: data.db
	// item: lamp
	// kept: import of [data]
}
