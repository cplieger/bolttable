# bolttable

[![Go Reference](https://pkg.go.dev/badge/github.com/cplieger/bolttable/v2.svg)](https://pkg.go.dev/github.com/cplieger/bolttable/v2) [![Go version](https://img.shields.io/github/go-mod/go-version/cplieger/bolttable)](https://github.com/cplieger/bolttable/blob/main/go.mod) [![Mutation](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/cplieger/bolttable/badges/mutation.json)](https://github.com/cplieger/bolttable/issues?q=label%3Agremlins-tracker)

bolttable gives your Go code typed tables, declared indexes, counters and cascades over one bbolt file, written through one pipeline that keeps them in step.

It replaces the hand-written bucket code and index upkeep that grow around a bbolt store. It depends on bbolt, `golang.org/x/sys`, the standard library, `github.com/cplieger/go/filesafe` and `github.com/cplieger/go/slogx`, and is licensed under Apache-2.0. It opens stores on Linux only. On another system the module compiles, and every open answers an error matching `errors.ErrUnsupported`. A big-endian build's opens answer the same error.

## Why use it

- Tables are generic over key and value types. A key codec you choose sets the byte layout and the scan order, without reflection.
- Every write goes through one pipeline. The row, its index entries, its counter totals and the rows its cascades reach change in one transaction or not at all.
- One writer orders commits, so revisions and IDs become durable in commit order. An acknowledged commit survives a process kill, and power loss on a device that honours `fsync`.
- Errors match a fixed catalogue of sentinels, and `OutageClass` and `WriteOutcome` class them for an outage page or a write helper. No message holds stored keys or values.

Consider bbolt alone if you need a few buckets and no declared layout.

## Install

```sh
go get github.com/cplieger/bolttable/v2@latest
```

## Usage

```go
s := bolttable.Must(bolttable.NewSchema("app"))
ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
users := bolttable.Must(bolttable.DefineTable(ns, 'u', "users", bolttable.Uint64Key{},
    bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.users"}))

db, err := bolttable.Create(ctx, path, s, bolttable.Options{Name: "app"}, nil)
if err != nil {
    return err
}
err = db.Update(ctx, func(tx *bolttable.Tx) error {
    id, err := users.NextID(tx)
    if err != nil {
        return err
    }
    return users.Put(tx, id, &user{Email: "ada@example.com"})
})
```

`Create` makes a new store, and `Open` opens one that exists. `DB.Close` takes a context that bounds its wait for running calls. The package examples on pkg.go.dev show a compare-and-set, and `go test` keeps them true.

## API

- `NewSchema`, `Schema.Namespace`, `DefineTable`, `DefineIndex`, `DefineCounter`, `DefineCascadePrefix` and `DefineCascadeIndex` declare the layout.
- `Open`, `Create`, `OpenReadOnly` and `NewLive` open a store, and `LockPath` and `TryLockPath` take its lease.
- `DB.Update`, `DB.Batch` and `DB.View` run transactions, and `Table`, `Index` and `Counter` read and write in them.
- `OutageClass`, `WriteOutcome` and the `Err` sentinels class every error.
- Package `ordkey` builds ordered tuple keys, and package `bolttabletest` holds test helpers and golden checks.

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/cplieger/bolttable/v2).

## Status

`/v2` is in development: each development tag may change the API and the file format. [docs/migrating.md](docs/migrating.md) lists what each change asks of an app.

It serves:

- the declarations, the opens, the `Live` handle, and `Update` and `Batch` through one writer
- the write pipeline with indexes, counters and cascades, IDs and sequences, conditional writes, `DeleteDamaged`, the commit stamp, commit callbacks, the write fence, the lock and the durability contract
- events on the app's logger: an open writes to its `Options.Logger`, a `Lock`'s calls to the logger `LockPath` or `TryLockPath` took, and `Copies` to its own
- clears: `Tx.Clear`, `TableGeneration`, the reset journal an app reads with `ReadTx.PendingResets` and acknowledges with `Tx.AckClear`, the copy an open takes before it deletes rows (`Options.Reset`), and the background deletion of a cleared table's old rows
- the change log's reads: `ReadTx.Since`, bounded by `Options.Retention`
- space: `ReadTx.Space`, `DiskFree` and `FilesystemAt`
- blob tables: the `Blobs` codec, indexes and counters on a blob's header, and deletes that read the header only
- a `*FileError` whose text names no store path: it answers `Path()` relative to the data file's directory; a `*PanicError` carries the panic's `Trace`
- `snapshot.OpenOffline`, the snapshot store's open with the app stopped, which takes the leases of both parts (`accounts` and `product`) and of the key file, and finishes or abandons an interrupted install
- `storecmd.Run`, the frame of the store command an app's main mounts, which answers only its usage until the commands arrive
- `bolthealth`, the condition codes the store owns and `Codes()`, their one list
- the store's name rule: an `Options.Name` is 1 to 64 bytes of lowercase letters, digits, `.`, `-` and `_`, starting with a letter
- a schema that keeps its first refused declaration: every later declaration, `Seal` and open answer that refusal
- canonical JSON values: `JSON[V]` stores one encoding per meaning for a value type that implements `Canonical[V]`, and `bolttabletest.CheckCanonical` tests such a type
- `Table.Corrupt`, which reports damage an app finds in a row the core decodes, naming the row as the core names a row it cannot decode
- `Report.Reach`, a writable open's list of the private directory, the lock file and the data file whose reach is wider than its owner's or unproven, with health's `data_reach_wide` grant (`PathReach`)

Schema evolution, `Verify`, backups, compaction, the snapshot exports and restores, the running app's snapshot half and the store commands are not served yet.

**Warning:** a development tag gives no migration or restore guarantee. This build writes layout 3 and refuses a file of an earlier layout, one written by `v2.0.0-dev.1` or `v2.0.0-dev.2` included, with `ErrFormat`. Build on a development tag only with a store your app can reseed, and reseed it when you upgrade.

## Files beside a store

A store at `/d/x.db` keeps its lock file `/d/x.db.lock` and a private directory `/d/.x.db.bolttable/` beside it. Everything under the private directory's `work/` is disposable while no install mark stands, and may then be deleted while the store is closed; a standing mark's staged files are what finishes the install ([Publishing a restore](docs/app-store.md#publishing-a-restore)). `copies/` holds the operator's copies. Leases need a local filesystem. A store has one name, and renaming or linking its paths while it is open is outside the contract. [Files beside a store](docs/files.md) lists every file with its mode and who removes it.

## Durability

An `Update` or `Batch` call that returned nil survives a process kill, and power loss on a filesystem and device that honour `fsync`. `ErrCommit` means nothing of the commit is visible. `ErrCommitUnknown` means it may be, and the handle refuses writes until it is reopened. The claim does not hold on network filesystems, on filesystems mounted with barriers off or on ext4 with `fast_commit` on an affected kernel. [Durability](docs/durability.md) states the whole contract, the fixed engine settings and what the tests prove.

## Documentation

- [Files beside a store](docs/files.md) lists the lock file, the private directory and the copies.
- [Durability](docs/durability.md) states what an acknowledged commit survives.
- [Writes and errors](docs/writes-and-errors.md) covers the write rules, the error catalogue and the nesting rules.
- [Migrating](docs/migrating.md) lists what each change to the API or the file format asks of an app.
- The app guides design an app's [store](docs/app-store.md), [settings](docs/settings.md), [change feed](docs/changefeed.md) and [job records](docs/jobs.md) on bolttable.

## Contributing

Issues and pull requests are welcome. The [shared contributing rules](https://github.com/cplieger/.github/blob/main/CONTRIBUTING.md) apply.

## Disclaimer

This project is built with care and follows security best practices, but it is intended for personal / self-hosted use. No guarantees of fitness for production environments. Use at your own risk.

This project was built with AI assistance. The human maintainer defines architecture, supervises implementation, and makes all final decisions.

## License

Apache-2.0. See [LICENSE](LICENSE).
