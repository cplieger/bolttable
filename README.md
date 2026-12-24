# bolttable

[![Go Reference](https://pkg.go.dev/badge/github.com/cplieger/bolttable/v2.svg)](https://pkg.go.dev/github.com/cplieger/bolttable/v2) [![Go version](https://img.shields.io/github/go-mod/go-version/cplieger/bolttable)](https://github.com/cplieger/bolttable/blob/main/go.mod) [![Mutation](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cplieger/bolttable/badges/mutation.json)](https://github.com/cplieger/bolttable/issues?q=label%3Agremlins-tracker)

bolttable keeps the data of a Go program in one file, as typed tables on [bbolt](https://github.com/etcd-io/bbolt). It keeps indexes and counters in step with the records, brings the file along when a new version of the program stores something else, and makes and restores copies. It needs Linux and nothing but bbolt.

**Early test version: names and the file format still change with every release.**

## A first program

```go
type User struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

var (
	schema  = bolttable.Must(bolttable.NewSchema("shop"))
	kept    = bolttable.Must(schema.Namespace("kept", bolttable.NamespaceOptions{ID: "shop"}))
	users   = bolttable.Must(bolttable.DefineTable(kept, "users", bolttable.Uint64Key{}, bolttable.JSON[User](),
		bolttable.TableOptions{ID: "shop.users"}))
	byEmail = bolttable.Must(bolttable.DefineIndex(users, "email", bolttable.IndexOptions{Unique: true},
		func(_ uint64, u *User) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(strings.ToLower(u.Email))}}, nil
		}))
)

func run(ctx context.Context) error {
	db, err := bolttable.Open(ctx, "/data/shop.db", schema, bolttable.Options{Name: "shop"}) // made when it is missing
	if err != nil {
		return err
	}
	defer db.Close(context.Background())

	err = db.Update(ctx, func(tx *bolttable.Tx) error { // one save: all of it or nothing
		id, err := users.NextID(tx)
		if err != nil {
			return err
		}
		return users.Put(tx, id, &User{Name: "Ada", Email: "ada@example.com"})
	})
	if errors.Is(err, bolttable.ErrConflict) {
		return errors.New("this address is taken")
	}
	if err != nil {
		return err
	}
	return db.View(ctx, func(r *bolttable.ReadTx) error {
		hit, found, err := byEmail.Lookup(r, []byte("ada@example.com"))
		if err != nil || !found {
			return err
		}
		u, _, err := users.Get(r, hit.RowKey)
		fmt.Println(u.Name)
		return err
	})
}
```

The declarations may stand at the top of a package, as here. `Open` ends them; one schema serves any number of files.

## What there is

### Declare

| Name | What it is |
| --- | --- |
| `Schema.Namespace` | a group of tables. `Clearable` says its records can be fetched again, so an update may empty it; `NotCopied` keeps them out of copies |
| `DefineTable` | a table with a key and a value. Keys: `Uint64Key`, `Int64Key`, `StringKey`, `BytesKey`, or several parts with `OrderedKey` and package `ordkey`. Values: `JSON`, or a `Codec` of your own |
| `DefineIndex` | a list in another order, unique or not. The function names the keys of a record |
| `DefineCounter` | a total over all records that is always ready |
| `DefineCascadeIndex`, `DefineCascadePrefix` | what is deleted with a record |
| `DefineEnd` | when a record ends by itself, and what goes with it |
| `DefineStep`, `DefineMerge` | how records of an earlier version become today's: [Updates](docs/updates.md) |

### Read and write

- `DB.View` reads one moment of the store. `DB.Update` writes one save; reads inside it go through `tx.Read()`. `DB.Batch` does the same for many small saves at once, which then share one trip to the disk; its function may run twice.
- `Table`: `Get`, `Scan`, `Put`, `Insert` (only a new key), `UpdateExisting`, `Delete`, `NextID`, `KeepNewest`. `Index`: `Lookup`, `Scan`, `Row`, `DeleteBefore`. A `Range` walks from a key on, forwards or backwards.
- `Options.OnCommit` hears after each save which records it changed; `Table.ParseKey` reads their keys. `Tx.AfterCommit` runs something once this save is on the disk.

### Keep it safe

- `Report` says after `Open` what happened: new, updated, restored, emptied.
- Copies, restore and going back after a bad update: [Copies](docs/copies.md).
- The app's settings in the same file, with history and secrets: [Settings](docs/settings.md).
- What to do about a damaged file: [When the file is damaged](docs/damage.md).
- Lists by date, pages, records that end, small programs: [Recipes](docs/recipes.md).
- Which files lie beside the store, and what a power cut can do: [Files](docs/files.md).

## Errors

A failed call names what is wrong in its text and matches one of the package's errors with `errors.Is`. These ask for something:

| Error | What to do |
| --- | --- |
| `ErrConflict`, `ErrExists`, `ErrNotFound` | an answer for the person: nothing was written, and the transaction may go on |
| `ErrCommit` | nothing was written; a full disk heals by itself |
| `ErrCommitUnknown`, then `ErrWriteFenced` | the disk failed at the last step. End the program and let it start again: only a new `Open` knows what is stored. Tell the caller "not sure", never "failed" |
| `ErrNewerBuild` | an older program meets a newer file. Start the newer one, or go back |
| `ErrUpgradeBlocked` | the update cannot be done as declared; the file is untouched and the text says why |
| `ErrCorrupt`, `ErrInvalidFile` | the file is damaged: [restore a copy, or go on without the damaged records](docs/damage.md) |

`DB.Err` fits a health check: it is nil while the store can be written. No error text holds a stored key or value, so logs can be shown.

## Rules worth knowing

- **One program at a time has the file.** A second one gets `ErrLocked`. The file belongs on a local disk.
- A function you pass runs under a transaction: keep it short, and do not call `View`, `Update` or `Close` of the same store in it.
- An index or counter function answers the same for the same record. When you change what it answers, change its `Revision`; the next start builds it anew.
- A value is stored whole. Large files belong beside the store, and `copies.Set` takes them along.
- A field that is renamed or removed needs a step. If you forget it, the start is refused before anything is changed.

Package `bolttabletest` gives your tests a store in a temporary folder, a restart, a kill at any moment, and saves that fail.

## Contributing

Issues and pull requests are welcome. The [shared contributing rules](https://github.com/cplieger/.github/blob/main/CONTRIBUTING.md) apply.

## Disclaimer

This project is built with care and follows security best practices, but it is intended for personal / self-hosted use. No guarantees of fitness for production environments. Use at your own risk.

This project was built with AI assistance. The human maintainer defines architecture, supervises implementation, and makes all final decisions.

## License

Apache-2.0. See [LICENSE](LICENSE).
