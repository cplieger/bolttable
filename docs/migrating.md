# Migrating

This page lists each change to `/v2`'s API, file format or supported systems that asks an app to change, newest first: what changed, then what to edit. To see what changed between the tag you build on and a newer one, run `git diff <old-tag>..<new-tag> -- docs/migrating.md`. The [app guides](app-store.md) describe the current API.

## The module builds for Linux only

The maintainer now builds every library for Linux only, so this module no longer builds for another system: the stubs and fallbacks that let it compile there are removed. Nothing changes on Linux, and an open on a big-endian host still answers an error matching `errors.ErrUnsupported`.

1. Build the app for Linux only.
2. Run its tests on Linux, and remove any other system from its CI.

## bolthealth no longer declares `export_folder_exposed`

`bolthealth` removes `CodeExportFolderExposed` and its `export_folder_exposed` entry from `Codes()`, so an app's condition family no longer seeds that code's series. Under the [Export](app-store.md#export) guide, a kept export's reach is the shared `data_reach_wide` condition with the id `exports:data`, and the export folder's own access is never judged.

1. If your app references the constant or the code, remove those references from its conditions code, status words, alert rules, dashboards and tests.

## A refused declaration poisons its schema

A `*Schema` keeps the first declaration it refuses before it is sealed: every later declaration on it and `Seal` answer that declaration's error, which wraps `ErrMisuse`, and the schema takes no more declarations. So an open of a schema with a refused declaration now answers that declaration's `ErrMisuse`.

1. Handle the error of every declaration: `Schema.Namespace`, `DefineTable`, `DefineIndex`, `DefineCounter`, `DefineIndexOnHeader`, `DefineCounterOnHeader`, `DefineCascadePrefix`, `DefineCascadeIndex` and `Table.Remove`.
2. To try again after a refusal the schema kept, build a new schema.
3. Where a test makes several refused declarations, give each its own schema.

## `Options.Name` follows a grammar

An `Options.Name` is now 1 to 64 bytes of lowercase ASCII letters, digits, `.`, `-` and `_`, and starts with a letter. `Open`, `Create`, `NewLive` and `DeleteUnparsableRows` refuse any other name with an error that wraps `ErrMisuse` and names the field. An empty `Name` was refused before.

1. Replace each `Options.Name` that breaks the rule, in your tests too.
2. Where you match a store's name in a `*ClosedError`'s `Store`, a `store_unavailable` detail or a log line's `part`, match the new name.

## The offline key file reports who else can reach it

`snapshot.OpenOffline` no longer refuses a key file that another user, a group or everyone can reach. The sealing library logs a `sealed.file.reachable` warning instead, with `file` (`key_file` or `key_dir`) and `reach`, and no path. That line, and every other line of the key file's open, goes to `OfflineConfig.Logger`, as snapshot's and the core's lines do; a nil `Logger` is `slog.Default`. A symlink, an object of the wrong kind and a key file another user owns are still refused with `sealed.ErrUnsafeKeyFile`. This tag builds on sealed/v2 v2.0.0-dev.13 and filesafe v1.3.0-dev.16, whose own migrating notes apply.

1. Where an alert or a test waited for `sealed.ErrUnsafeKeyFile` from a key file others can reach, watch for the `sealed.file.reachable` warning instead.
2. Where a log matcher read the key file's lines on `slog.Default`, read them on the logger you pass in `OfflineConfig.Logger`.

## LockPath, TryLockPath and Copies take a logger

`LockPath`, `TryLockPath` and `Copies` take the logger their events go to. The calls of a `Lock` write to the logger it was taken with. That covers `WorkFile`, `Install`, `MarkInstall`, `InstallMark`, `ClearInstall`, `ClearWork`, `TakeCopy` and `PruneCopies`, and the engine opens they make. An open that adopts the `Lock` still writes to its own `Options.Logger`. snapshot's `OfflineConfig.Logger` now also receives the events of the parts' leases.

1. Add the logger argument: `bolttable.LockPath(ctx, path, logger)`, `bolttable.TryLockPath(path, logger)` and `bolttable.Copies(livePath, logger)`. The returned `Lock`'s calls, or the listing, write their events to that logger. Pass the logger your `Options.Logger` holds, or nil for `slog.Default`.

## The private directory and the data file report who else can reach them

No call refuses a store's files or folders any more because another user, a group or everyone can reach them. No call refuses them because who can reach them cannot be read, either. Each call logs a `bolttable.file.reachable` warning instead, once for each file or folder it opened that someone else can reach:

- `file` is `data` (the data file), `install_mark`, `private_dir` (the private directory `.<name>.bolttable/`), `work` or `copies`.
- `reach` names the classes of principal that can reach it: named users, named groups, the owning group, everyone, or the mode's group and other bits. It starts `reach unproven` when the access list could not be read or decoded, and when the filesystem did not store the owner-only mode bolttable set or answered its chmod with EPERM.

The calls that log it are every writable open (`Open`, `Create`, `Live.Open`), `OpenReadOnly`, a copy's read of the live file (`Lock.TakeCopy`) and the install mark's write (`Lock.MarkInstall`) and read (`Lock.InstallMark`). So do `Lock.WorkFile`, `Lock.Install`, the layout rewrite of the test kit, `Copies`, `Lock.PruneCopies`, `Lock.ClearWork` and `Lock.ClearInstall`. `Create` and `Lock.MarkInstall` still request mode 0600 for the file they create. The private directory, `work/` and `copies/` are still created with mode 0700, with the access-control entries they inherit dropped where the filesystem allows. On a filesystem where that mode makes an inherited grant apply only to what is created later, such as OpenZFS with `aclmode=passthrough`, a new store under a folder with an inherited group grant logs no warning. snapshot's offline commands create a part's missing parent folder the same way and log filesafe's private directory warning through `OfflineConfig.Logger`.

A symlink, an object of the wrong kind and one another user owns are still refused. So is a private directory, `work/` or `copies/` that changed between its check and its open. A principal you let change entries in the private directory can change what the store publishes, installs and restores. bolttable reports that grant and does not defend against it.

1. Where an alert or a test waited for a `FilePrivateDir`, `FileData` or `FileInstall` refusal of a file or folder others can reach, watch for the `bolttable.file.reachable` warning instead, with `file` set to `private_dir`, `work`, `copies`, `data` or `install_mark`.
2. Where a log matcher waited for filesafe's private directory warning from a store's open, match `bolttable.file.reachable` instead.

Access-control entries you removed from a store's folders for an earlier tag can stay removed or be restored: bolttable needs neither.

## A commit the engine did not finish fences writes, and a rollback panic reaches its call

A memory fault or a panic can end a commit inside the engine. When the meta pages show that the commit did not land, it still answers `ErrCommit`, and it now also fences the open's writes until `Live.Reopen` or a new open, as an unknown commit does. The fence's `Cause` wraps that `ErrCommit`, and the `bolttable.fence.cause_dropped` log line can name the code `commit_interrupted`.

A call whose engine rollback panicked now answers that `*PanicError` joined with its own error.

A `Batch` attempt whose rollback after a failed member panicked now ends at once, and no member runs again or alone. Its members answered `ErrWriteFenced`; now each answers `ErrCommit` joined with the panic. A member whose context ended answers its context's error joined with it. A member whose function panicked also carries that panic's `*PanicError`. A member that called `runtime.Goexit` keeps its own `*PanicError`, now joined with the panic.

1. Where you retry a write after `ErrCommit`, handle a later `ErrWriteFenced` as you do after `ErrCommitUnknown`: reopen with `Live.Reopen`, or restart.
2. Where you compare a write's answer with `==` or switch on its type, match it with `errors.Is` or `errors.As`: the answer can now be a joined error.
3. Where a `Batch` caller matched `ErrWriteFenced` on a member's answer to learn that its group met a rollback panic, match `ErrCommit` or the context's error, and find the `*PanicError` with `errors.As`. The next call still answers `ErrWriteFenced`.
4. Where your `Batch` function panics and you read its `*PanicError` from the answer, recover it inside the function instead. The answer can hold two, your function's and the rollback's, in no fixed order, and one `errors.As` match finds only one of them.

## The work and mark calls refuse a Lock an open holds

`Lock.WorkFile`, `Lock.MarkInstall`, `Lock.ClearInstall` and `Lock.ClearWork` answer `ErrMisuse` while an open `DB` or a `Live` has adopted the `Lock`, as `Install` and `TakeCopy` do. The refusal comes before they open, create, sync or remove anything. An open under the `Lock` holds it while the open runs and serves, a staged open or a repair included. A `Live` holds it from `NewLive` to its terminal `Close`, whether or not its `Open` succeeded. `InstallMark` and `PruneCopies` still run.

1. Where your code calls one of the four with a `Lock` that a `DB` or a `Live` of your own has adopted, make the call before that adoption or after it ends: after `DB.Close`, or after the `Live`'s terminal `Close`.

## A page the store file cannot read answers `ErrReadFault`

A page of the store file that cannot be read answers the new `ErrReadFault`, class `unreadable`, where it answered `ErrInvalidFile`, class `damaged`. That covers a read of the open's page check or of the engine's open that fails, and a memory fault while the engine reads the file in an open, a read, a mutation or a commit. `ErrInvalidFile` now means only bytes that failed a check (an empty file, the meta pages, the length, a page the engine would misread) or an engine panic that is no memory fault. `WriteOutcome` answers `OutcomeWriteFault` for a read fault, where it answered `OutcomeCorruptRow` outside a commit, and a commit that met one is `ErrCommit` or `ErrCommitUnknown`, class `unwritable`, where a known one was class `damaged`.

1. Where you match `ErrInvalidFile` or `ClassDamaged` to ask for a restore from a backup, handle `ErrReadFault` and `ClassUnreadable` apart: the bytes were not read, so check the log and the disk, then reopen (`Live.Reopen` or a restart), which reads the file again.
2. Where a write helper treats `OutcomeCorruptRow` as a damaged row, send a read fault, now `OutcomeWriteFault`, down its storage-failure branch and keep the row.

## A journal entry's findings name what the reading build declares

The reset journal stores what each finding names, not its text. A journal entry's `Findings`, read through `PendingResets`, `Report.PendingResets` or `UpgradeReport.Cleared`, name a stored index, counter, cascade or codec, and its revision, only where the reading build declares it at that place, as errors do, and read `[*]` elsewhere; a member name the reading build does not declare there reads as its fingerprint, and a descriptor format reads as stored. So one entry can read differently under two builds. Each finding's `Reason` and `Keys`, and the entry's `Namespace`, `Table`, `Cause` and `At`, read as stored. An entry an earlier tag wrote stored each finding's `Declaration` as text, which now reads `[*]`. An earlier tag does not read an entry this one writes: its `PendingResets` answers a `*CorruptError` for it.

1. Choose how to handle each finding of a journal entry by its `Reason`, never by the text of its `Declaration`, and handle every finding: two can share a `Reason`, and many hold no `Keys`.
2. Where you show a pending entry's findings, expect the reading build's name, a fingerprint or `[*]` in a `Declaration`, and `[*]` in each one of an entry an earlier tag wrote.
3. Before you run an earlier tag on a file this one opened, acknowledge every pending entry with `AckClear`.

## `Options.Build` is removed

`Options` has no `Build` field, and the library no longer writes a build record into the file. An open leaves the record an earlier build wrote as it is and never reads it.

1. Delete `Build` from every `bolttable.Options` you set, `bolttabletest`'s included.

## `Report.UndeclaredSealed` is a count

`Report.UndeclaredSealed` is an `int`: the number of tables the file stores as Sealed that the build does not declare, whether or not they hold rows. It no longer lists their names.

1. Replace `len(r.UndeclaredSealed)` with `r.UndeclaredSealed`. A table that holds no rows now counts too.
2. Where you printed the names, print the count, and drop any handling of each listed table: the report names none.

## The lease takes a lock file others can read

The lock file's mode is no longer checked: an open leases a lock file whose mode grants a group or others access, which it refused with `FileLock` before.

1. Delete any handling that expects a `FileLock` refusal for a lock file whose mode grants group or other access.
2. Where nobody else may hold the lease, keep the lock file closed to other users, or deny them access to its directory.

## Errors name a stored identity only as the build declares it

An error or log line names a namespace, table, index, counter, cascade, clear group, feature section, codec format or revision read from the file only where this build declares that name at that place, and reads `[*]` elsewhere; a JSON member only the file holds reads as its fingerprint. At that place means a table in its stored namespace, an index or counter of its own kind on its table, a codec on its table's same side, and a cascade anywhere in its stored namespace. A name the build declares only through a `Removal` counts too: a unique index's on its table, a cascade's in its namespace. A feature section this build does not know always reads `section [*]`. This covers `*ContractError` findings, `*CorruptError`, `ErrUpgradeBlocked`, `*ClearRefusedError` blocks and the `bolttable.reset.pending` line. A stored cascade reads its name where the build declares a cascade of that name in its stored namespace, a `Removal` included, and its revision where that declaration has it too, whatever its tables: one whose name the namespace no longer declares reads `cascade [*] (revision [*])`, and one whose name it declares only under another revision `cascade owns (revision [*])`. Reads of stored data, such as a journal entry's `Namespace`, `Table` and `Cause`, and `Declarations`, still answer the stored names; a journal entry's `Findings` follow this rule, as the build that reads them declares.

1. Match a finding by its `Reason`, not by the text of its `Declaration`.
2. Two stored identities that read alike, such as two cascades the build does not declare, or two unknown sections, are two findings. A `*ContractError`'s findings sort by reason, then by what each names, compared before a name reads `[*]`, so the same findings always come in the same order. A journal entry's findings sort by the clear's trigger order instead (codec, descriptor-format, member-kind, constraint, reserved, descriptor), then the same way.
3. The stored-as-kept `clear-blocked` finding no longer lists the stored codecs; a `codec` finding beside it names a codec that differs.
4. `ContractError.StoredBuild` is removed: the error no longer names the build that wrote the file. Take the build you ran before from your own release records.
5. `AckClear` and `DeleteUnparsableRows` refuse a table the build does not declare without quoting the names you passed.

## A no-write `Update` whose rollback panicked answers `ErrCommit`

An `Update` that wrote nothing, whose rollback panicked, still answers the `*PanicError`, now under `ErrCommit`, with `WriteOutcome` `OutcomeWriteFault`; the open is fenced. `AfterCommit` of a no-write `Update` runs only once its rollback returned. Test for `ErrCommit` or the outcome if you handled that panic apart from failed commits.

## Files of an earlier layout are refused

This build writes layout 3. An open of a file written by `v2.0.0-dev.1` or `v2.0.0-dev.2`, which hold layout 2, answers `ErrFormat`. Reseed the store: remove the data file with the app stopped, and let `Create` build a new one.

## Errors hold no file name

Errors about files beside a store, and errors of a failed commit, close, copy or space reading, no longer hold an `*fs.PathError`, `*os.LinkError` or `*os.SyscallError`, and no filesafe error that answers a name through `Name()`. They keep the errno and the sentinels of bolttable, filesafe, `context` and `io/fs`. Another package's error is replaced by those parts, and its own text, which can name a file, is not kept: a cause that keeps no part reads `cause withheld`. A `*FileError`'s own text names only its check and a fixed reason, so that cause shows through `FileError.Err`, not in the message. An error your own callback or `Faults` hook returns comes back as you built it.

1. Replace `errors.As` with one of those types by `errors.Is`: `fs.ErrNotExist`, `fs.ErrPermission`, a `syscall.Errno` and filesafe's sentinels still match.
2. To name the file in your own log line, read `FileError.Path()` for a file bolttable derived. For the data file, or an error that is not a `*FileError`, such as a failed `Update` or `Close`, use the path you passed to `Open` or `Create`.

A failure to grow the data file, which the engine reports with no errno, reads `cause withheld` after `ErrCommit`'s text.

## `SpaceError.Dir` is removed

`SpaceError` names `Op`, `Need` and `Free` only, and its text never includes `Err`. Use the path you passed to `Open` or `Create` if you report which store ran out of space.

## `FileError.Path` is a method

`FileError` has no `Path` field. Call `Path()`, which answers the refused file relative to the data file's directory, such as `x.db.lock` or `.x.db.bolttable/work`. It is empty for the data file and its directory, which the caller named. A lock taken in a missing directory, by `LockPath`, `TryLockPath` or `Open`, names the lock file, `x.db.lock`; `OpenReadOnly` takes no lease on that file, only a shared lock on the data file, so its `Path()` stays empty. Join it to the directory you opened the store in if you need the full name.

A failed prune of a copy is now a `*FileError` whose check is `FilePrivateDir`, with `Path()` naming the copy.

## `PanicError.Stack` is removed

Read `PanicError.Trace`: one `function file:line` line per frame, the function package-qualified and the file its base name, with no argument values and no frame of package `runtime`. Its first line is the function that panicked.

## A writable open clears a clearable table whose format changed

A table whose namespace is clearable in both the stored kind and the build's, and whose codec, descriptor format, member kinds or constraints changed, is cleared by a writable open at its commit point. Before, such an open answered `ErrUpgradeBlocked`. The open first takes a copy of the file into `copies/` and keeps the `Options.Reset.Keep` newest copies, one when it is zero. Each clear writes a reset-journal entry. A clear group or cascade that the stored contract blocks still refuses the open with a `*ContractError`, and a read-only open answers `ErrUpgradePending` for a table that a writable open would clear.

1. Review each namespace you declare `Clearable`: an upgrade's first writable open can now empty its tables.
2. After each writable open, read `ReadTx.PendingResets`, and refetch or rebuild what each cleared table held.
3. Once a cleared table is rebuilt, acknowledge its entry with `Tx.AckClear`, passing the entry's `Namespace`, `Table` and `Generation` in the same open.
4. Set `Options.Reset.Keep` to the number of copies you want kept.
