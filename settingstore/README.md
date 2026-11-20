# settingstore

Package `settingstore` keeps an app's settings in a bolttable file. The settings are one JSON document whose top-level members are its sections, and each section saves alone under its own revision. Secrets are sealed at rest, values can be set in the environment, a change can wait for a restart or for one component to take it, an import replaces the whole file, an upgrade chain carries the document across releases, and product state is derived from the committed document in the product's own file.

There is no settings file to edit and no seed file. A first run starts from the schema's defaults and the environment, or from a one-time migration of a previous major's files, or from an imported archive.

## One file per part

The product's settings document lives in its own bolttable file, the settings file, beside the product file and the accounts file. `FileSchema()` is its schema: the namespace `settings` with the document table (prefix 1) and its audit table (prefix 2), nothing else. Open the settings file's `Live` with it. A table is bound to the schema instance it was declared in, so every settings file opens with this one schema.

Since each part is one whole file, a copy of the settings file leaves no table behind, restoring the product file never touches settings, and every import, restore, reset or revert of the settings part is a replace of the settings file through its `Live`.

The same store can run over another file's table: an accounts file's Security document, for instance, with its own audit function writing into that file's log. Two stores in one app, each with its own name, change kind and feed source, never collide.

## The stored row

The document table holds one row under the key `document`, a JSON object read strictly:

```json
{"schema": 1, "revision": 7, "sections": {"arr": 3, "library": 4}, "changed": {"arr": "2026-11-01T08:00:00Z", "library": "2026-11-19T18:02:11Z"}, "marks": {"library.port": "process", "library.ceiling": "host:h1"}, "components": {"host:h1": {"label": "h1", "kind": "host"}}, "document": {"arr": {}, "library": {}}}
```

- `schema` is the schema version of the build that wrote the row, written by every write.
- `revision` is the document's own revision. Every save moves it, and it is what the change kind and an archive carry.
- `sections` holds each section's revision. A save moves only its own section's.
- `changed` holds each section's last write time in UTC. Every save of a section moves that section's time, one that changes no value included, an import and an upgrade keep the times they find (a section an upgrade adds starts at the upgrade's time), and the first write of the file sets every section's. `Snapshot.Changed` answers it, and a derive run receives it, so derived state can tell when a value last changed from the store alone.
- `marks` maps each changed path that is not yet in effect to the component it waits for ("Restart pending", below), and `components` describes each component the marks name but `"process"`. A row whose marks name a component it does not describe is `format`.
- `document` is the document, every secret in it sealed.

Each write also appends one `Entry` to the audit table in the same transaction: when, by which credential, the operation (`save`, `import`, `upgrade`, `migration` or `defaults`), the section, the revision, the changed paths and, for an upgrade, the two schema versions. An entry never holds a value. The audit table is `Silent`, so it makes no change in the feed. A store over another file's table writes its entries through its own audit function instead, `func(ctx, tx, Entry) error`, which gets the save's request context (so it can record the actor the request carries), and the import's or the opening context for the other operations.

## Sections and their tags

A section's tag is its revision bound to the open of the file it lives in: `<16 hex>.<decimal>`, the first 8 bytes of SHA-256 over `"httpwire tag\x00"` and the file's `Epoch`, then the section's revision. Every open of the file has a new epoch, so a restart, an import, a restore and a revert each change every section's tag, and a form loaded before any of them is stale. A save of one section never changes another section's tag, so two tabs saving different sections never conflict.

## Each open of the file

The store registers an `OnOpen` hook on the settings file's `Live`, so it must be built before the handle's first `Open`. At every open, the first and each `Swap`'s reopen, the hook reads the document row afresh before any call is admitted:

- **No row:** the store writes the migration's document, when there is one and it finds files to read, or the defaults, at the build's schema version, revision 1 and every section at 1, with one audit entry, in one transaction. A migrated document goes through every section's validator first, in a read transaction of the opening file, with the defaults as the previous document. A refused migrated document, or a first document over 1 MiB encoded, fails the open as `format`, and nothing is written.
- **The build's schema:** the document is decoded strictly with `encoding/json/v2` and `RejectUnknownMembers`. An unknown member, a duplicate member, a case variant of a known member and a stored section list other than the schema's each fail the open as `format`, and nothing is written.
- **A lower schema:** the upgrade chain runs ("A release that changes the settings", below).
- **A higher schema:** the open fails wrapping `bolttable.ErrNewerBuild`, which `bolttable.OpenFailure` answers as `newer`. A row with no `schema` or no `document` member is `format`.

Every stored secret is then opened with the store's sealer ("Secrets", below). The process's first open of the handle drops the marks waiting on `"process"`, writing the row only when one was dropped; a swap's reopen keeps the marks the opened file holds.

`Current()` answers the document as the last open or write left it, lock-free, as the caller's own copy: the document with the environment's values applied, its revision, the paths set elsewhere and the restart marks. While the handle is closed it answers the defaults with the environment applied and revision 0, which nothing should serve. `Changed()` answers a channel closed at the next replace of that document, by an open or a write's commit. `Unreadable()` answers the secret paths that did not open at the last open. `Kind()` is the `changefeed.Signal` kind of the document table under the store's kind name, which the settings file's feed source declares; every write of the row is one change of it.

## The save and its refusals

A save replaces one section whole. Its body is the section's value and a list of the secret paths it clears (`clear`), with the tag of that section its read answered. A form sent back exactly as the read answered it leaves every value and secret as it was; it still writes the section's and the document's next revisions, the section's changed time and an audit entry naming no paths, so a second send of that form answers `stale_version`. In one transaction of the settings file, the save:

1. decodes the value strictly into a copy of the stored document;
2. fills each kept secret and each echoed environment value from the stored document;
3. compares the tag with the section's tag read inside the transaction, then asks for a person when a kept secret's address changed ("Secrets", below);
4. runs the section's validator with the request's context, the save's own transaction (read-only), the new document as `next` and the stored one as `prev`;
5. seals every new secret, and seals again every one whose open answered "sealed under an earlier key";
6. writes the row with the section's next revision and the document's next revision, marks every changed path that waits for a restart or a component, and appends its audit entry.

`Current()` answers the committed document before the save returns, and `Changed()` closes. The save answers the read's shape at the committed revision, the stored document as a read shows it rather than the body sent back. A validator runs inside the write transaction. It may read its own file's tables through the transaction it is given (the accounts file's accounts, for a Security store), the app's in-memory live state, or another store's state through that store's own read-only calls (a `View` on another file). It never reads or writes the settings store's own row, never writes, and never waits on the network. The caller and its sign-in state reach it through the context. The tag is compared before the person check and before any validator runs, so a stale save is answered stale whoever sends it.

A refused save writes nothing and answers one of these codes:

| Code | When |
| --- | --- |
| `not_found` | the section is not one the schema names |
| `stale_version` | the tag is another open's, or an older revision of the section |
| `settings_invalid` | a field error: the value does not decode (`malformed`), a member the section does not know (`unknown`), a secret sent as an empty string (`malformed`; a secret is cleared through `clear`), a path in `clear` that is not a secret of the saved section (`not_secret`), a secret both cleared and entered (`clear_and_set`), a kept secret that no longer opens (`secret_unreadable`), a kept secret in a list element whose `id` is not once in each list (`required`), a change to a path set in the environment (`set_elsewhere`), a validator's own codes, or a document over 1 MiB encoded (`range` at path `""`) |
| `store_unavailable` | a secret did not seal; logged at ERROR naming the path, never a value |

A field error names its path in the document: members joined by dots and list indexes in brackets, `arr.indexers[0].key`. One answer carries at most 100 field errors. A save on a closed handle answers `bolttable.ErrClosed`.

## Secrets

A `Secret` field holds a value sealed at rest. The store keeps its sealed text and the plaintext it opened at the handle's last open, masked in memory. `Value()` answers the plaintext as a `masked.Secret`, revealed only where the service sends it, and false when the secret is unset or did not open, so a service treats both as unset. `String`, `GoString`, `Format` and `LogValue` answer `[redacted]`, and `MarshalJSON` writes `null`, so a document printed, logged or marshalled anywhere outside the store never carries the plaintext. `NewSecret` hands the store a plaintext in the defaults or a migration's document, sealed at the first write of an empty file.

A secret has three encodings:

- **In the stored row** a set secret is its sealed text, a JSON string, and an unset one is `null`. A plaintext with no sealed text is refused before it reaches the file.
- **In a read** every secret is `null` in `document`, and its state is in `secrets`: `"set"` or `"unreadable"`, an unset one absent (`{"arr.api_key": "set"}`).
- **In a save body** a string is a new plaintext. `null` or an absent member keeps the stored value, so a form sent back as read keeps every secret. A path listed in `clear` is cleared; an empty string is refused.

Every secret of a store seals under one purpose, `bolttable/settingstore/<name>`. A sealed value is bound to its store, not to its field, so an upgrade may move a path and its sealed value still opens. The sealer's interface is the at-rest half of `github.com/cplieger/go/sealed`: seal a payload under a purpose, and open a value answering whether it was sealed under the current key.

- **A secret that does not open is never shown as set.** After a lost or replaced key, a stored secret reads `"unreadable"`, its `Value()` answers false, and the store logs the paths once per open at WARN, never a value. A save of its section that keeps it answers `secret_unreadable` on its path, so the person enters it again or clears it; a save of another section keeps it as it is. A sealer with no key answers an error at every open, which reads the same way.
- **A value sealed under an earlier key** opens, and the next save of any section seals it again under the current key.
- **A secret's address:** a struct tag `settings:"address=<member>"` names the sibling member holding the address the secret is sent to, such as its URL. A save that keeps the secret while changing that member asks for a person before anything is written, so an API key alone can never point a stored secret at a new host. The same holds for a secret the environment sets, stored or not: its value would go to the new address. A save that enters a new secret beside a new address, or clears it, asks nothing.
- **A list holding secrets:** its element type needs an `id` member, and a kept secret in an element is taken from the stored element with the same `id`. An element whose `id` no stored element holds is new and keeps nothing; one whose `id` appears more than once in either list cannot keep a secret (`required`). Deleting or reordering elements never moves a secret. A secret reachable through a map is refused when the store is built.

## Set elsewhere

The store maps document paths to environment variables. A variable that is set, an empty value included, gives its path the environment's value on every read and lists the path in `set_elsewhere` with the variable that sets it (`{"arr.api_key": "MEDIA_ARR_API_KEY"}`), so a screen can say where to change it; a variable name is never a secret, and the stored value is kept for when the variable goes. A string or `Secret` member takes the text verbatim, and any other member decodes the text as JSON. A secret from the environment is never sealed or stored. A set variable whose text does not decode refuses to build the store, in one joined error naming each variable, never its text.

A read shows the environment's value at that path, so a save body equal to it keeps the stored value, and a form sent back as read saves. A body that differs there, or a `clear` of such a secret, answers `set_elsewhere`.

## Restart pending

A section names the paths that take effect only at the next start and, optionally, a function mapping a changed path to the `Component` that takes it: its name (`"host:h1"`), a label and a kind, `restart` or `host`. A save marks each changed path: a boot-only one on `"process"`, cleared by the process's next start, and a mapped one on its component. A read answers `restart_pending` as `{<path>: <component>}` and `components` as `{<component>: {"label", "kind"}}` for every component it names, `"process"` labelled with the app's name and kind `restart`, so a screen writes "Restart Media to apply" or "Waiting for h1" with no app code. A component with no name, the name `"process"`, no label or another kind fails the save with an error naming its path, since the declaration is the app's fault. A section with neither has no marks.

`ClearPending(component)` deletes that component's marks in one commit once it has taken its values, and `Current()` answers the marks left before it returns. The document and its revisions do not move. A clear that cannot commit, on a closed handle included, is logged at WARN and keeps the marks, so the component's next report clears them.

## Imports are file swaps

An imported settings part replaces the settings file whole through its `Live`: the archive's file is staged beside the live one, checked by the store's `Stage(ctx, staged)`, and renamed over it by `Live.Swap`, which the `snapshot` package runs. `Stage`:

- refuses a staged row at another schema version as `snapshot_schema_mismatch` (an import never runs the upgrade chain), and a staged file with no row, with a row or document that does not decode at the build's schema, or with a document over 1 MiB encoded, as `snapshot_invalid`;
- runs every section's validator, then every section's warning check, in a read transaction of the staged file, with the staged document as `next` and the running one as `prev` (the defaults while the settings handle is closed). A validator's refusal answers `settings_invalid` and leaves the staged file as it was; the warnings, which `Stage` answers, are what the person confirms before the swap;
- on success, writes into the staged file in one transaction the marks of every path whose served value differs from the running document, with the components they name, replacing the marks the archive carried, which described another deployment's components, and one `import` audit entry.

A refusal is an error carrying its code and its field errors (path, code and message). Any other error, a closed staged file's `bolttable.ErrClosed` among them, is answered as it is.

Nothing after the swap runs a validator or writes the document, so no settings write can fail past it. The revisions come from the archive as they are, and the swap's open changes every section's tag, so a form loaded before the import, at the archive's revision or the running one, answers `stale_version`. A stored secret the staged file cannot open is kept and reads `"unreadable"` after the swap. The reopen's hook serves the imported document at once, with no restart.

A reset replaces the settings file by one holding the schema's defaults, through the same swap. The `snapshot` package stages a new empty file and calls the store's `StageDefaults(ctx, staged)` in place of `Stage`, which writes into it in one transaction the defaults at the build's schema version with the document and every section at revision 1, the marks of every path whose served value differs from the running document (none while the settings handle is closed, since its document is then the defaults), and one `reset` audit entry naming the paths whose stored value changes. A staged file that already holds a row is refused and left as it was, so `StageDefaults` never overwrites a document. The reopen serves the defaults and writes nothing, and the open recomputes the product state derived from settings, as after an import.

While an import runs, `Quiesce(ctx, level)` holds `ClearPending` calls as a set of components. At the last resume they are applied in one commit only when the settings file did not reopen meanwhile (an import of another part alone), and dropped otherwise, since the imported marks describe the imported values. A quiesce also releases every save waiting for its derived state, and answers every save that commits until the resume at once, so an import never waits out a save's wait. A quiesce that holds every request, for the swap itself, also holds the derive runner, cancelling the run in flight, and returns once that run has returned; its resume wakes it. A level other than writes or every request is refused, and a context that ends first answers its error, holding nothing. The resume `Quiesce` answers may be called more than once and acts once. The store is the first quiescer an import enters, so a save waiting for its derived state is released before the APIs wait for their writes in flight.

`Stage`'s field errors and `Quiesce`'s level are typed by a package internal to this module that holds `httpwire`'s `FieldError` and `Quiet` under their names, until the module requires `github.com/cplieger/go/httpwire`, whose types take their place.

## A release that changes the settings

When the stored `schema` is below the build's version, the open hook:

1. runs the upgrade steps over the stored JSON in memory, step `v` taking version `v` to `v+1`, keeping each section's revision (a section the schema adds starts at 1) and dropping marks on paths the schema no longer has;
2. decodes the result strictly and runs every section's validator, in a read transaction of the opening file, with the upgraded document as `next` and the defaults as `prev`. A missing step, a step's error, a failed decode, a refusal and an upgraded document over 1 MiB encoded each fail the open as `format`, writing nothing;
3. writes the **upgrade copy**: `DB.Backup` of the file as it stands to `<file>.v<stored>.next`, after removing any leftover of that name, renamed over `<file>.v<stored>`, every other `<file>.v<n>` copy removed, and the directory synced. An earlier copy at the same version is replaced only by a complete one. A copy that fails refuses the open as `unreadable`, and nothing is written;
4. writes the document at the build's version with one `upgrade` audit entry in one transaction, and logs one INFO line naming both versions and the copy's path.

An older build started on an upgraded file finds a newer schema and refuses the open as `newer`. The copy is how that build gets its settings back: a `Backup` of the copy, opened read-only, staged and swapped in as an import is.

A one-time `Migration` reads a previous major's files at the first open of an empty store, names the release it reads (`From`) and the release that drops it (`RemoveIn`, required), and is never read again.

## Derived state

Product state that depends on the settings is derived in the product file, never written in the settings save's transaction, since no transaction spans two files. The store is given the product file's `Live` and a run function:

- **A run receives the document, `prev`, the tag and each section's changed time, and answers a result.** The result's type is the app's (a plan, say); an app with none uses `struct{}`.
- **A run recomputes from the document in one product transaction, keyed by the document's tag** (the document's revision bound to the settings file's open): it reads the tag the product file recorded, writes nothing when it equals the run's, and otherwise recomputes and records the tag in the same transaction. A run twice on one tag writes once, and a crash leaves both the state and its tag or neither.
- **`prev` is a hint, never a source.** On a save's own run it is the document that save replaced, when the last run that committed in this process was at that document's tag. On every other run (at start, after a swap of either file, on a retry, and on a run that coalesced several saves) it is nil, so the result must be correct from the document and the product file alone.
- **When it runs:** a run is due after every save and every open of either handle. One runner goroutine per store makes the runs one at a time, coalescing what is due into one run with the newest document, and only while both handles are open: a run never computes from the defaults a closed settings handle answers. A crash between the settings commit and the product commit is caught up at the next start.
- **Failure:** a run answering `bolttable.ErrClosed` because the product handle closed under it stays due until that handle's next open, with no log. Any other error is logged at ERROR, answered by `Derived()`, and retried every 30 s and at the next trigger until a run commits. `DerivePending()` is true from a commit or an open until a run at the current tag commits, and false for a store with no derived state.
- **The save waits** for the first run that read its commit, the store numbering its commits in memory, since tags have no order across opens. The wait is bounded by the store's wait (10 s by default) and by the request's deadline less 1 s. It has four exits, each answering the read at the committed revision: that run commits (`derive_pending: false`); it fails; the bound passes or a quiesce releases the save; or the request's context ends (each `derive_pending: true`, never the context's error). The settings stay committed in every pending exit, and the runner catches up later. A store with no derived state answers at once with `derive_pending: false`. When that run commits within the wait, the save also carries its result. That run may cover saves made after this one, so its result answers for the newest document it read, which includes this save; a pending save carries none, and a `struct{}` result is never carried.
- `Close(ctx)` stops the runner, cancelling the run in flight, and waits for it until `ctx` ends. Every save after it answers `derive_pending: true` at once.

An app's `/healthz` reports `settings_derive_failed` (degraded) while `Derived()` answers an error, and `settings_secrets_unreadable` (degraded) while `Unreadable()` is not empty.

## Bounds

One document per store, at most 1 MiB encoded on every write (a save, the first write, an upgrade and a staged import), at most 64 sections and 1,024 fields, and at most 100 field errors per answer. The store refuses to build, in one joined error, a configuration it cannot run: no app name (it labels the restart a boot-only change waits for), a name outside the code grammar (lowercase letters, digits and underscores), a change kind or feed source outside `feedwire`'s grammar, a schema version below 1, an upgrade step outside 1 to the version less one, no defaults, no handle, a migration with no `RemoveIn` or no `Read`, a document holding a secret with no sealer, another file's table with no audit function, a derive with no handle, with the settings handle or with no run, no section or more than 64, a section name outside the code grammar, repeated, or not a top-level member, a top-level member no section names, a boot-only or environment path naming no member, an environment path inside another, more than 1,024 fields, a `settings` tag that is not `address=<member>` or names no sibling, a secret reachable through a map, and a list holding secrets whose element has no `id` member.

## What arrives with the HTTP layer

The store's constructor and its configuration (`Open`, `Config`, `Schema`, `Section`, `Derive`, `Sealer`), the read and save rows, the save answer carrying the derive result as `derived` (`Endpoints`: `GET <prefix><route>` and `PATCH <prefix><route>/{section}` with `If-Match` on the section's tag), `Stage` and `Quiesce` typed by `httpwire`'s own types, the document's tag for the product file's recorded tag (`Tag`, `Behind`), `TableKind`, and `Snapshot.Tags` are built on `github.com/cplieger/go/httpwire` and `github.com/cplieger/go/sealed`, and arrive with that layer. The package example shows a store with derived state, its read and its save.
