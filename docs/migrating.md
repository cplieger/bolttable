# Migrating

This page lists each change to `/v2`'s API or file format that asks an app to change, newest first: what changed, then what to edit. To see what changed between the tag you build on and a newer one, run `git diff <old-tag>..<new-tag> -- docs/migrating.md`. The [app guides](app-store.md) describe the current API.

## The private directory refuses access-control grants

bolttable builds on filesafe v1.3.0-dev.7. A writable open refuses the private directory `.<name>.bolttable/`, its `work/` and its `copies/` with a `*FileError` whose check is `FilePrivateDir` when an access-control entry grants another user, a group or everyone more than reading its attributes and its list, and when the filesystem's access-control list cannot be read, besides the mode checks it made before. The lock file's mode is no longer checked: a lock file others can read is leased.

1. Before upgrading, list the access-control entries of each store's private directory, its `work/` and `copies/`, and the directory that holds the store (`getfacl`, or `nfs4xdr_getfacl` on OpenZFS). Remove every entry that grants another user, a group or everyone more than read-attributes, read-named-attributes, read-ACL and synchronize, and every inheritable one on the store's directory, so a private directory created there inherits none.
2. Keep each store on a local filesystem whose access-control list can be read.
3. Delete any handling that expects a `FileLock` refusal for a lock file whose mode grants group or other access. When nobody else may hold the lease, keep the lock file closed to other users, or deny them access to its directory.

## Errors name a stored identity only as the build declares it

An error or log line names a namespace, table, index, counter, cascade, clear group, feature section, codec format or revision read from the file only where this build declares that name at that place, and reads `[*]` elsewhere; a JSON member only the file holds reads as its fingerprint. At that place means a table in its stored namespace, an index or counter of its own kind on its table, a codec on its table's same side, and a cascade anywhere in its stored namespace. A name the build declares only through a `Removal` counts too: a unique index's on its table, a cascade's in its namespace. A feature section this build does not know always reads `section [*]`. This covers `*ContractError` findings, `*CorruptError`, `ErrUpgradeBlocked`, `*ClearRefusedError` blocks and the `bolttable.reset.pending` line. A stored cascade reads its name where the build declares a cascade of that name in its stored namespace, a `Removal` included, and its revision where that declaration has it too, whatever its tables: one whose name the namespace no longer declares reads `cascade [*] (revision [*])`, and one whose name it declares only under another revision `cascade owns (revision [*])`. Reads of stored data, such as `PendingResets` and `Declarations`, still answer the stored names; a journal entry's `Findings` hold the text of the build that cleared the table.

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
