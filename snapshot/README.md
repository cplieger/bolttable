# snapshot

Package `snapshot` exports an app's parts as one archive and imports them by replacing each chosen file whole. An app has three parts, each one whole bolttable file: **data** (the product file), **settings** (the settings file `settingstore` keeps) and **accounts** (the accounts file). The person chooses the parts. The same mechanism restores or resets one part, puts a replaced file back, and finishes or discards whatever a crash left at the next start.

Nothing is ever half done. An operation either has not committed, and changes no live file, or has committed and only rolls forward. A state the package can neither finish nor discard starts the app blocked until a person runs the one repair, `Resolve`, which never deletes or overwrites a database file.

## The archive

An archive is one uncompressed tar: `manifest.json` first, then `settings.db`, `data.db` and `accounts.db` for the parts it holds. Each part is a consistent copy of its whole file, so a data part holds no settings row, a settings part holds no product row, and no table is ever left out. The key file is never a part.

```json
{"format":1,"app":"media","app_version":"3.2.0","created":"2026-11-20T08:00:00Z","parts":{"settings":{"schema":4,"sha256":"…"},"data":{"schema":12,"sha256":"…"},"accounts":{"schema":{"store":3,"codec":1},"sha256":"…"}},"key_id":"…","mac":"…"}
```

- `app` is the app's name in the code grammar (lowercase letters, digits and underscores), and an import refuses an archive of another app as `snapshot_schema_mismatch` on the field `app`. `app_version` is written and never compared.
- `created` is the export's time in UTC, to the second.
- Each part's `schema` is the running build's schema version of that file. The accounts part's is two numbers: `store`, the account store's contract number, and `codec`, the encoding version of the account store the app links (`AccountsSchema`). An import runs only when each chosen part's schema equals the running build's exactly. Since `AccountsSchema` describes the accounts file whole, that file holds the account store and nothing else: an app's own rows there would be compared by no schema number.
- `sha256` is the lowercase hex SHA-256 of the part's bytes.
- `key_id` and `mac` are the app's key's id and the lowercase hex MAC, under the label `bolttable/snapshot/manifest`, of one byte string: the manifest with `key_id` and `mac` removed and every other member kept, encoded as `encoding/json`'s `Marshal` writes a `map[string]any` (object keys sorted at every depth, no whitespace, Go's escaping). An import decodes the archive's own `manifest.json` strictly (an unknown member is refused, as is one over 64 KiB) and re-encodes it the same way, so a member order or whitespace change made outside the library still verifies.

Secrets stay sealed in their files, so an import needs the same key, read from the running app's key file and never from the archive. An unknown key id, a differing MAC and an app with no key each answer `snapshot_key_mismatch`. A MAC made under the previous key, which the key file still holds after a rotation, verifies.

## The reader admits only the entries the format names

The MAC is the only proof that an archive came from this app under this key, so nothing may split the bytes it covers from the bytes swapped in. Before any MAC or hash check, one pass over the archive's headers refuses as `snapshot_invalid`:

- an entry that is not a regular file: a symlink, a hard link, a directory, a device, any entry with a link name;
- a header in neither the USTAR nor the PAX format, since Go's reader folds GNU long names and links into the name and cannot tell them from other GNU fields, and a PAX header carrying a `path`, `linkpath` or `GNU.sparse.*` record (a PAX `mtime` or `size` record is admitted);
- a first entry other than `manifest.json`, or a `manifest.json` over 64 KiB;
- any other entry whose name is not exactly `settings.db`, `data.db` or `accounts.db` (so `../sealing.key`, `./data.db` and `data.db/` are refused), a name given twice, a part entry the manifest does not list, or a part the manifest lists with no entry;
- a part entry over the archive bound (1 GiB by default), or entries whose sizes sum above it;
- any byte after the end-of-archive blocks.

An entry's name is only compared with those four names, never joined to a path: every path the package writes is built from `Paths`. The manifest is checked next (its MAC, then `app`), then each chosen part's schema (`snapshot_schema_mismatch`, one field per part naming both versions, such as `archive 11, this app 12`, or for the accounts part `archive store 3 codec 1, this app store 4 codec 1`), then a chosen part the archive lacks (`snapshot_part_missing`), then each part's hash (`snapshot_invalid`). Verifying writes nothing.

## Export

`(*Snapshot).Export(ctx, parts, w)` writes an archive of the named parts, each named once. It copies each part through its handle's `Live.Backup`, one read transaction per file, into a private directory of the spool directory (`snapshot-export-*`), hashes each copy, MACs the manifest, and only then writes the tar to `w` (USTAR entries at mode 0600; a part over 8 GiB takes a PAX `size` record). So a failure before the first byte, a missing key included, writes nothing, and a server can still answer it as an error. An import's swap cancelling the export, or a failing `w`, after the first byte leaves a truncated archive on `w` and answers the error, so a caller writing to a file deletes it on error. The directory is removed when the export returns, and one a crash left is removed when the next `Snapshot` is built, with nothing else in the spool directory touched.

A running app exports only through its handles: an `OpenReadOnly` of its own live file is refused by its own lock. An export runs beside other operations, a scheduled backup's included. An import's swap cancels every running export and waits until none still reads a file, so the swap never waits on a copy's read transaction; until the import resumes, a new export answers `snapshot_busy`. A blocked start answers `snapshot_blocked`.

## Replacing a file

Every operation that replaces a file runs the same steps: an import naming any part, settings alone included, a restore, a reset, and the revert of a kept generation. Each part is staged as a new file beside its live one and renamed over it, so no part is ever written inside its live file and a data-only import leaves the settings file untouched. The fsyncs are named S1 to S5 for the state table below.

1. **Admit:** one operation at a time (`snapshot_busy`, retry after 5 s); a kept generation answers `snapshot_kept` with its time and parts; a blocked state answers `snapshot_blocked` naming the state, which a screen words with its own repair text.
2. **Verify** the spooled archive, as above. Nothing on disk changes.
3. **Maintenance:** each quiescer is quiesced at `QuietWrites`, in order (the settings store first, so a save waiting for its derived state is released before the APIs wait for their writes in flight). A dry run skips this step.
4. **Stage:** each chosen part is copied from its entry to `<live>.import` in one pass that hashes the bytes it writes and compares them with the manifest before the file is fsynced, so the bytes checked are the bytes staged; then each directory is fsynced (**S1**). A mismatch deletes every staged file and answers `snapshot_invalid`.
5. **Validate:** each staged file is opened under its own lock, `<live>.import.lock`, as the part's handle would open it: the handle's `Options.Inspect` runs, so a file the swapped handle would refuse (one a newer build stamped, `newer`) refuses as `snapshot_invalid` before the commit point, and a format change in a namespace the handle's `ResetPolicy.Allow` accepts (a derived namespace the app rebuilds) is reset inside the staged file, with no copy kept and nothing forced, while any other format change refuses as `snapshot_invalid`. A part with no handle uses the reset policy and the inspect its `File` carries. A staged file no marker names, which a failed discard or a resolve left, is deleted first. The file is then checked by its part's validator (for the settings part, the settings store's `Stage`), which may answer warnings beside its refusals. The validator, or a reset's reset function, runs with the request's context and may write the staged file in its own transaction, as `Stage` writes its audit entry, so the imported file can record who replaced it. A validator's error wrapping `ErrKeyMismatch` (a staged accounts file recording another key id) answers `snapshot_key_mismatch`, as the manifest's MAC does. A refusal, or warnings without `confirm`, which answer `snapshot_confirm_required` with the warnings as fields, deletes every staged file and its lock and leaves maintenance. A dry run does the same and answers the warnings. No live file has changed.
6. **Commit:** the marker is written through a temporary file, fsync and rename, then its directory is fsynced (**S2**). It names the operation, a 16-byte id, the time, the parts and, per file, its live, staged and `.pre-import` paths and `live_absent` (no live file existed at step 4). The marker is the commit point: from here every step runs on `context.WithoutCancel` of the caller's context, so a client that leaves never fails the swap. Steps 1 to 5 keep the caller's context, so a cancellation there commits nothing.
7. **Swap:** `QuietAll` on each quiescer, bounded by 15 s, and every running export cancelled. Then for the accounts file, the settings file and the product file, each chosen one, the handle's `Live.Swap` under a 10 s bound on its wait for calls in flight, with a rename that sets the live file aside as `<live>.pre-import` (skipped for a `live_absent` file), fsyncs the directory (**S2a**, without which a crash could persist the second rename and lose the first) and renames the staged file to the live path. A finish that makes only the second rename, over a set-aside rename it found, fsyncs the directory first for the same reason. The swap reopens the file and runs its `OnOpen` hooks. Then each directory a rename touched is fsynced (**S3**). Nothing writes into a file after its rename.
8. **Keep:** the kept record, the marker's content, is written through a temporary file and its directory fsynced (**S4**); then every `.import.lock` and the marker are removed and the marker's directory fsynced (**S5**).
9. **Resume:** `QuietAll` ends, the after-import push runs (best effort, before any write is admitted), `QuietWrites` ends in reverse order, and the import answers. The push is handed the operation's `Outcome`: its parts and, in `Reset`, the namespaces step 5's open reset in each staged file, which the marker records, since the swapped file's own open finds nothing to reset. The import's answer carries `Reset` too.

A failure in steps 1 to 5 changes no live file, and a resend runs again. A failure after step 6 in a live process (a rename, a reopen, a hook, or a wait past its bound) never rolls back. The operation is committed and not finished: the process keeps its maintenance, `Files.Outcome()` names a live `finish_failed` (`Blocked.Live`, the step's error), every other operation answers `snapshot_blocked`, and the failed one answers `snapshot_unfinished` naming the step that failed; its paths stay on `Blocked.Paths` and in the ERROR log line. `Resolve` then finishes it in place; a restart does the same through `Recover`.

## Nothing from the old file crosses the swap

Once a file is replaced, nothing commits into it what was read from the file it replaced. Every store of a file reaches it through its one `bolttable.Live` and never holds a `*DB` across a swap, and each store's `OnOpen` hook rebuilds what it keeps in memory from the new file.

- **Reads** go on from the old file until its swap. At `QuietAll` the quiescers hold every request, and a read already running returns before the rename.
- **An internal writer** (a poller, a host report, an activity write) is not an API row and is not quiesced. A commit it makes before its part's swap lands in the old file and is replaced with the rest of the part. A call during the swap answers `bolttable.ErrClosed` at once, which the writer counts as a skipped tick, never as a write failure, so no failure counter fires on an import. A call still running when the swap's 10 s bound passes makes the import a live `finish_failed`, which `Resolve` retries.
- **Pinned work:** a tick or a job whose writes derive from what it read in an earlier transaction takes `Live.Pin()` at its start and runs every call on that `*DB`. After a swap that `*DB` is closed, so its next write answers `ErrClosed` instead of carrying the old file's state into the new one. A swap's close waits for the pinned `*DB`'s transactions in flight. Work inside one `Update` needs no pin.
- **Jobs:** an app's job runner is a quiescer, and its `OnOpen` hook gives every job record still running in the opened file the state an interrupted job gets at a restart.

## What a crash leaves

File operations go through one unexported interface, so the package's crash tests stop at every operation, drop every rename, create and delete no directory fsync covered (as a power loss would), and may persist a later uncovered rename while dropping an earlier one (as a file system that reorders directory operations would). `Recover` at the next start does what this table says, and each row has its crash test:

| Crash point | Last fsync | `Recover` does | `Outcome` |
| --- | --- | --- | --- |
| Before staging | none of this operation's | nothing | none |
| Mid-staging or mid-validation | none, or S1 | deletes every `.import` and `.import.lock` and fsyncs their directories | `import`, not committed |
| While the marker is written | S1 | deletes the temporary marker, then as above; a marker S2 did not cover may vanish, and the commit with it | `import`, not committed |
| After the marker, before any rename | S2 | per file both renames, S2a between them; then S3, S4 and S5 | `import`, committed |
| Between a file's first rename and its S2a | S2, or another file's S2a | finishes each file from its own state | `import`, committed |
| Between a file's S2a and S3 | S2a | renames each remaining `.import` to live, then S3, S4 and S5 | `import`, committed |
| After the renames | S3 | S4 and S5 | `import`, committed |
| After the kept record | S4 | removes the staged locks and the marker (S5) | `import`, committed |
| After the marker's removal | S5 | nothing | none; `Kept()` names the generation |
| During a revert | the revert's S2 | renames each remaining `.pre-import` over its live path, S3, removes the kept record (S4), then S5 | `revert`, committed |
| During a keep | the keep's S2 | deletes the remaining `.pre-import` files and their locks, S3, S4, then S5 | `keep`, committed |
| A revert or keep before its marker | the import's S5 | nothing | none |

`Recover` logs a committed finish at WARN and a discarded import at ERROR, since the person's import did not happen. A committed finish other than a keep never reached step 9's push, so building the `Snapshot` hands its `Outcome`, `Reset` included, to the after-import push, once the handles are open: one handler serves the live import and the one a start finished. The app reports `Outcome` and `Kept` on `/healthz` and on its recovery screen.

## The kept generation

The files an operation replaced stay as `<live>.pre-import`, named by the kept record, until a person decides. While one is kept, a new import, restore or reset answers `snapshot_kept`, so no step ever renames over an existing `.pre-import`. `Files.Kept()` answers it: when it began, the kind of operation that set the files aside (`import`, `restore`, `reset` or `resolve`), the parts a revert puts back, and in `Missing` each part whose `.pre-import` the record names and is gone, by part name, never a path.

- **Revert** puts the kept files back: admit, `QuietWrites`, a marker naming `revert` (S2), then on the detached context with the import's bounds `QuietAll` and each kept file's swap renaming its `.pre-import` over the live path (S3), the kept record removed (S4), the marker removed (S5), and resume with the after-import push. A file the import found absent has no `.pre-import`, so a revert leaves its imported file in place. A revert while a kept file is gone answers `snapshot_kept_missing`, one field per gone part; keeping is then the way to clear the record.
- **Keep** deletes the kept files: a marker naming `keep` (S2), then each `.pre-import` and its lock deleted (S3), the kept record removed (S4), the marker removed (S5). It touches no live file, so it takes no maintenance.

With nothing kept, either answers `snapshot_not_kept`. Discarding a committed import is a revert; no other verb undoes one.

## A blocked start and `Resolve`

Four states are never guessed at:

- `stray_pre_import`: a `.pre-import` file with neither a kept record nor a marker;
- `marker_unreadable`: a marker or kept record that does not parse;
- `marker_mismatch`: a marker whose files match no row of the table (a live file not marked `live_absent` with neither a `.pre-import` nor an `.import` beside it, a path outside `Paths`, a finish that would rename over an existing file);
- `finish_failed`: a roll-forward step that fails (`EACCES`, `EROFS`, `EIO`), with its error, or a live path's parent directory `Recover` cannot make, whose lock it then leaves untaken.

For each, `Recover` holds the locks it took, touches nothing more (a `finish_failed` stops at the failed step, every step before it a row of the table), logs at ERROR and answers `Files` whose `Outcome().Blocked` names the state, its paths and the error. It never fails the start for a file state. Building the `Snapshot` then has each part's handle answer the blocked state through `Live.Refuse`, so `Live.Err`, the API's outage check and `bolttable.OpenFailure` read it, and the app opens no handle. The app serves its static page naming the state and the repair command, `<app> import resolve`, and every other operation answers `snapshot_blocked` with the state alone: `Blocked.Paths` is for the logs, the admin socket and the CLI, never a refusal or `/healthz`.

`Files.Resolve()` is the one repair, run by the person's explicit choice:

- `finish_failed` runs the roll-forward again from the files' states, after the person fixed the cause; a failure again stays blocked with the new error. A live `finish_failed` is resolved in place under the maintenance the process already holds: each file not yet finished goes through its handle's `Swap` with only its remaining renames (a closed handle skips the close and opens), then S4 and S5, then the maintenance ends.
- `marker_unreadable` finishes each file with an `.import` beside it by its two renames, since a marker exists only after every staged file was complete and validated; every other file stays as it is.
- `marker_mismatch` finishes every file whose state is a row of the table and leaves the unmatched file at its live path. A finish that would rename over an existing file is not made, and the state stays blocked naming the file the person must move aside. A staged file a commit may name that is no row of the table (its live file gone with nothing set aside, or a marker naming other paths) is not finished either, and the state stays blocked naming it, since removing the marker would have the next start delete it: rename it to its live path, when no live file is there, to keep the committed file, or move it aside to drop it, then run `Resolve` again.
- `stray_pre_import` finishes nothing.

Then `Resolve` leaves one kept record. For the three states whose marker cannot be trusted it writes one naming every `.pre-import` present (`Op` `resolve`, `Started` the newest such file's modification time); a `finish_failed` finishes through its marker's own S4, so its record keeps the operation's kind. It removes the marker and every `.import.lock` and `.pre-import.lock` whose file is gone, fsyncs as S3 to S5 do, and answers the `Outcome` it leaves. Over a `Snapshot` it then opens every handle, whose `OnOpen` hooks bring every row back with no restart; against a stopped app the next start opens normally. It answers `snapshot_busy` while an operation runs.

## Restore and reset

A restore and a reset replace one part through the same steps, and the replaced file, often one that could not open, becomes the kept generation.

- **A restore** stages the part's entry of an archive, or the part's upgrade copy, `<live>.v<version>` (the copy the settings store takes before an upgrade writes), copied through `Backup` of the copy opened read-only. The data part has no upgrade copy and answers `not_found`, as does an upgrade copy that is not there.
- **A reset** stages the empty file `bolttable.Open` makes under the staged lock, written by the part's reset function where it has one (the settings store's `StageDefaults` writes the schema's defaults) in place of its validator. A reset never leaves an empty file for a hook to fill after the renames.
- **A restore into an absent file** (a new host's empty volume, or a broken file the person deleted) is `live_absent`: nothing is set aside, and a later revert leaves the restored file in place.

The app's recovery screen reads, per part, why its file cannot open (`bolttable.OpenFailure`'s class, never the error), the file's size and the free bytes of its directory while it cannot open, the upgrade copy present beside it, the newest backup the app keeps (its base name, never a path), this start's `Outcome` and the kept generation.

## `Recover` and the locks

`Recover(paths)` is a start's first call, before any handle opens. It checks `paths`, makes each live path's missing parent directory at 0700, and takes `bolttable.LockPath(path, 0)` on the three live paths. A lock another process holds (a running app, a second CLI) answers `bolttable.ErrLocked` naming the path and asking whether the app is running, with every lock it took released and nothing touched. A path whose directory exists is locked before any directory is made, so a held lock refuses with nothing made.

The process keeps the three locks for its life. Each part's `Live` adopts its own with `Options.Lock: files.Lock(part)`, so a swap's close never releases it, and no other process can open, recover or restore the file between a swap's close and its reopen. A lock is `<live>.lock`, which bolttable never renames or removes, so a rename moves a data file but not its lock. A staged file takes its own `<live>.import.lock`; every operation's last step, `Recover` and `Resolve` delete each `.import.lock` and `.pre-import.lock` with the file it belongs to, and never `<live>.lock`. `Files.Close` releases the locks once every handle on them has closed; before that it fails and every lock stays held.

## `Paths`

`Paths` names the three live files and the two records: `Marker`, the commit point (default `import.marker` beside `Accounts`), and `Kept`, the kept generation's record (default `import.kept` beside `Accounts`). Every path is made absolute. `Recover` refuses, before touching anything, a path that names no file (empty, `.`, `..`, or ending in a separator) and two names on one file, counting the live files, their `.import`, `.pre-import` and lock names and the two records, since a rename to one would replace the other. Building a `Snapshot` refuses a part's handle whose `Live.Path` is not that part's path, and `Files` taken for other paths.

## A process that opens nothing

When no app server answers (a process that cannot start), the CLI runs a repair in its own process: `Recover`, then the same steps with no handle for each part and no quiescer, so each swap is a plain call of its rename. Each part there carries its own reset policy and inspect, the ones its handle would have, so a staged file is opened and accepted as the next start would open it. An export there opens each part's file under its `Files.Lock` and those checks for the copy alone and closes it; an absent file is not opened, since the open would create it, and answers an error wrapping `fs.ErrNotExist`. An in-process repair against a running app is refused by the lock before it reads a file.

## Refusals

| Code | When |
| --- | --- |
| `snapshot_invalid` | an entry the reader does not admit, a malformed or oversize manifest, a part whose hash differs from the manifest, or a staged file this build cannot open (`damaged`, `format` or `newer`) |
| `snapshot_key_mismatch` | the manifest's MAC does not verify under the app's key, the app has no key, or a part's validator or reset answered an error wrapping `ErrKeyMismatch` |
| `snapshot_schema_mismatch` | another app, or a chosen part at another schema, one field per part naming both versions |
| `snapshot_part_missing` | a chosen part the archive does not hold |
| `snapshot_confirm_required` | the checks answered warnings and the request did not confirm them; the warnings are its fields |
| `snapshot_busy` | another operation runs, or an export starts while an import's swap holds exports; retry after 5 s |
| `snapshot_kept` | a kept generation waits for a keep or a revert; names its time and parts |
| `snapshot_blocked` | a blocked state stands; names the state |
| `snapshot_not_kept` | a keep or a revert with nothing kept |
| `snapshot_kept_missing` | a revert while a kept file is gone; one field per gone part |
| `snapshot_unfinished` | an operation committed and could not finish; names the step that failed |

A part's validator answers its own refusals with their own codes and field errors, the settings store's `settings_invalid` among them. Every refusal but `snapshot_unfinished` changed no live file.

## What arrives with the HTTP layer

The exported constructor and its configuration (`New`, `Config`, `File` with its `Validate`, `Reset` and the `ResetPolicy` and `Inspect` of a part with no handle, `Keys` over `github.com/cplieger/go/sealed`), the rows (`Endpoints`: `snapshot.export`, `snapshot.import`, `snapshot.kept`, `snapshot.keep`, `snapshot.revert` and `snapshot.resolve`; `RecoveryEndpoints`: `recovery.status`, `recovery.restore` and `recovery.reset`), each code's status and remediation, the person check on the accounts part, and the `snapshottest` package with a fixture manifest, its MAC and an archive builder for an app's restore test, are built on `github.com/cplieger/go/httpwire` and arrive with that layer. Until then a `Snapshot` is built inside the package, which the package example shows: `Recover`, the three handles under `Files.Lock`, an export, and an import of one part leaving its kept generation.
