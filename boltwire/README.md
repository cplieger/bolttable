# boltwire

[![Go Reference](https://pkg.go.dev/badge/github.com/cplieger/bolttable/boltwire.svg)](https://pkg.go.dev/github.com/cplieger/bolttable/boltwire) [![Go version](https://img.shields.io/github/go-mod/go-version/cplieger/bolttable?filename=boltwire%2Fgo.mod)](https://github.com/cplieger/bolttable/blob/main/boltwire/go.mod)

boltwire answers your HTTP API's [bolttable](../README.md) errors: one [`httpwire`](https://pkg.go.dev/github.com/cplieger/go/httpwire) adapter that maps each error the store returns to a declared error code, with its status, retry advice and remediation. Its Keyed records store keeps the answers of httpwire's Keyed rows in your own bolttable store, committed with each write's effect.

It is licensed under Apache-2.0.

## Why use it

boltwire is built for apps that serve a bolttable store through httpwire rows and want every store error to reach the client as a code it can act on.

- Every sentinel and error type bolttable exports has an answer. A store outage answers its class's code (`damaged`, `unwritable` and the rest) as a 503 that committed nothing, a commit callback's error answers `callback`, and a programming error answers `internal_error`. A read that a pending upgrade refuses answers `upgrade_pending`, a 503 that changed nothing, as `locked` is: the file waits for the operator's upgrade, which no change to the request clears, so a retry after the upgrade is safe.
- `ErrCommitUnknown` answers `outcome_unknown`, so the client reads the write's result before it sends the write again.
- A closed store answers `503 store_unavailable` with `Retry-After: 5` and a `StoreUnavailable` detail naming the store and why it does not serve, never a path or error text.
- Each outage class code is one `httpserver.OutagePage` accepts, so an outage page and an API answer name the same class.
- A Keyed write's answer commits in the transaction of its effect, so a resend after a crash or an unknown commit replays the answer that committed and never runs the effect twice. Expired records drain as new ones are written, with no sweeper.
- The tests run against the bolttable tag `go.mod` requires, and fail when that tag exports an error the owner does not map.

## Install

```sh
go get github.com/cplieger/bolttable/boltwire@latest
```

## Usage

List the adapter once on each table that serves a row answering bolttable's errors, and list the owner on each such row. Its class and refusal codes are NoEffect, so a handler returns a core error unchanged only from its first write; after a write has committed, it answers its own code.

```go
table := &httpwire.Table{
    // Prefix, Catalog, Areas and the rest of your table
    Endpoints: []httpwire.Endpoint{{
        Name: "items.status", Method: http.MethodGet, Path: "/items/status",
        // Summary, Response, Access and the rest of your row
        Owners: []*httpwire.Owner{boltwire.Owner()},
    }},
    Adapters: []httpwire.AdapterUse{{Adapter: boltwire.Adapter()}},
}
```

The table's fold brings in `CodeSpecs()`, so your catalog holds only your own codes and your guard's. A row listing `Owner()` holds every code the owner answers in its union.

### Keyed rows

Declare the records store in your schema beside your own tables, at a prefix byte none of them uses, then pass it to httpwire once the store is open:

```go
schema := bolttable.Must(bolttable.NewSchema("app"))
keyed, err := boltwire.DeclareKeyed(schema, boltwire.KeyedOptions{Prefix: 1})
// declare your own namespaces and tables in schema, then open it
live, err := bolttable.NewLive(ctx, path, schema, bolttable.Options{Name: "app"})
// a first run makes the file with bolttable.Create before this
err = live.Open(ctx)
api, err := httpwire.New(table, bindings,
    httpwire.WithIdempotency(httpwire.IdempotencyOptions{Store: keyed.Store(live, nil)}))
```

A Keyed row's handler commits its kept answer in the transaction of its effect:

```go
err := live.Update(ctx, func(tx *bolttable.Tx) error {
    // bind your Op and write the effect
    kept, ok, tooLarge := httpwire.KeepAnswer(tx.Context(), answer, nil)
    if tooLarge != nil {
        return tooLarge
    }
    if !ok {
        return nil
    }
    return keyed.Insert(tx, kept)
})
```

`Insert` judges expiry by the transaction's `Op`, so the write binds one first. `Store`'s second argument supplies the `Op` each of the store's own write transactions binds; `nil` uses the wall clock.

## API

- `Adapter` answers the owner and the code specs as one `httpwire.Adapter` with no rows.
- `Owner` maps bolttable's errors to their codes.
- `CodeSpecs` declares the codes the owner answers that httpwire does not give, and restates `store_unavailable` with its detail.
- `StoreUnavailable` is `store_unavailable`'s detail: the store's name and its outage class.
- `DeclareKeyed` declares the Keyed records store, `Keyed`, in your schema: the durable namespace `boltwire` holding the table `boltwire.keyed`. `KeyedOptions` picks the table's prefix.
- `Keyed.Insert` writes a Keyed row's kept answer in the transaction of its effect, deleting up to 16 expired records first.
- `Keyed.Store` binds the records to an open store as a `KeyedStore`, the `httpwire.IdempotencyStore` you pass to `httpwire.WithIdempotency`.

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/cplieger/bolttable/boltwire).

## Status

boltwire carries the core's mapping (`Adapter`, `Owner`, `CodeSpecs` and `StoreUnavailable`) and the Keyed records store (`DeclareKeyed`, `Keyed` and `KeyedStore`), which serves httpwire's Keyed rows from a bolttable store.

The adapters of bolttable's other packages come next, each after its package's bolttable tag. Each boltwire release requires the newest bolttable tag in its `go.mod`, the one its tests ran on. The API can change between development tags, and [Upgrading](docs/migrating.md) lists what each release asks you to change.

## Documentation

- [Upgrading](docs/migrating.md) says where each release's bolttable tag is recorded and lists what each release asks an app to change.
- bolttable's [writes and errors](../docs/writes-and-errors.md) covers the error catalogue the owner maps.

## Contributing

Issues and pull requests are welcome. The [shared contributing rules](https://github.com/cplieger/.github/blob/main/CONTRIBUTING.md) apply.

## Disclaimer

This project is built with care and follows security best practices, but it is intended for personal / self-hosted use. No guarantees of fitness for production environments. Use at your own risk.

This project was built with AI assistance. The human maintainer defines architecture, supervises implementation, and makes all final decisions.

## License

Apache-2.0. See [LICENSE](LICENSE).
