# boltwire

[![Go Reference](https://pkg.go.dev/badge/github.com/cplieger/bolttable/boltwire.svg)](https://pkg.go.dev/github.com/cplieger/bolttable/boltwire) [![Go version](https://img.shields.io/github/go-mod/go-version/cplieger/bolttable?filename=boltwire%2Fgo.mod)](https://github.com/cplieger/bolttable/blob/main/boltwire/go.mod)

boltwire answers your HTTP API's [bolttable](../README.md) errors: one [`httpwire`](https://pkg.go.dev/github.com/cplieger/go/httpwire) adapter that maps each error the store returns to a declared error code, with its status, retry advice and remediation.

It is licensed under Apache-2.0.

## Why use it

boltwire is built for apps that serve a bolttable store through httpwire rows and want every store error to reach the client as a code it can act on.

- Every sentinel and error type bolttable exports has an answer. A store outage answers its class's code (`damaged`, `unwritable` and the rest) as a 503 that committed nothing, a commit callback's error answers `callback`, and a programming error answers `internal_error`.
- `ErrCommitUnknown` answers `outcome_unknown`, so the client reads the write's result before it sends the write again.
- A closed store answers `503 store_unavailable` with `Retry-After: 5` and a `StoreUnavailable` detail naming the store and why it does not serve, never a path or error text.
- Each outage class code is one `httpserver.OutagePage` accepts, so an outage page and an API answer name the same class.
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

## API

- `Adapter` answers the owner and the code specs as one `httpwire.Adapter` with no rows.
- `Owner` maps bolttable's errors to their codes.
- `CodeSpecs` declares the codes the owner answers that httpwire does not give, and restates `store_unavailable` with its detail.
- `StoreUnavailable` is `store_unavailable`'s detail: the store's name and its outage class.

The full reference is on [pkg.go.dev](https://pkg.go.dev/github.com/cplieger/bolttable/boltwire).

## Status

boltwire carries the core's mapping: `Adapter`, `Owner`, `CodeSpecs` and `StoreUnavailable`.

The Keyed records store, which serves httpwire's Keyed rows from a bolttable store, comes next. The adapters of bolttable's other packages follow, each after its package's bolttable tag. Each boltwire release requires the newest bolttable tag in its `go.mod`, the one its tests ran on. The API can change between development tags, and [Upgrading](docs/migrating.md) lists what each release asks you to change.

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
