# Files beside a store

This page lists every file bolttable keeps beside a store, with its mode and who removes it. Read it before you back up, clean up or move a store's directory.

## The files

For a store at `/d/x.db`:

| Path | What it is | Mode | Made by | Removed by |
| --- | --- | --- | --- | --- |
| `/d/x.db` | the data file | 0600 | `Create` of an absent path, built in `work/` and linked whole | never, though `(*Lock).Install` replaces it by rename |
| `/d/x.db.lock` | the lock file | 0600 when bolttable creates it; never refused for its mode | the first `Open`, `Create`, `LockPath` or `TryLockPath` | never |
| `/d/.x.db.bolttable/` | the private directory | 0700 | the first writable open, or the first `Lock` method that needs it | never |
| `/d/.x.db.bolttable/work/` | disposable files only | 0700, files 0600 | each writable open | its contents, at every writable open and by `(*Lock).ClearWork` |
| `/d/.x.db.bolttable/copies/` | the operator's copies of this store | 0700 | each writable open | never |
| `/d/.x.db.bolttable/copies/old-<n>-<generation>` | the copy of the live file an install replaces | 0600 | `(*Lock).TakeCopy` | the open's pruning to `Options.Reset.Keep`, and `(*Lock).PruneCopies` |
| `/d/.x.db.bolttable/copies/old-<n>` | a copy an open takes before it deletes or rewrites rows | 0600 | a writable open, before it applies a clear or retires a table | the open's pruning to `Options.Reset.Keep`, and `(*Lock).PruneCopies` |
| `/d/.x.db.bolttable/install.mark` | an install's mark | 0600 | `(*Lock).MarkInstall`, before the install's first rename | `(*Lock).ClearInstall`, once every rename is durable |

Every path in the table keeps the app's own data, which the app's documentation says, as the [store guide](app-store.md#files) asks. Everything under `work/` is disposable while no install mark stands, and nothing else is. You may then delete `work/`'s contents and filesafe's temporary files while the store is closed. A writable open removes them itself. A standing install mark refuses every `Open` and `Create` of the store, and its staged files in `work/` are what finishes the install ([Publishing a restore](app-store.md#publishing-a-restore)).

## Copies

A copy is a whole store file. Open it with `OpenReadOnly` to read its rows. `Copies` lists a store's copies newest first, and needs no lease. `PruneCopies`, and a writable open right after it takes a copy, keep the highest numbers of either kind, `Options.Reset.Keep` of them at an open, and never remove a name that does not parse as a copy's. An install's copy is pruned with the open's copies, so an app that wants to keep one through later opens sets `Keep` high enough. To free disk, prune the copies, or remove one by hand with the app stopped.

## The lease

`Open`, `Create`, `LockPath` and `TryLockPath` take an exclusive lease on the lock file. It excludes every other writable open and `LockPath` of the same path, in this process and in others. A read-only open takes no lease. It holds the data file's shared engine lock instead, so a writer that starts beside one answers `ErrLocked` at once.

After a process ends with the store open, by a crash for example, its engine lock on the data file can take a short time to be released. An open in that time answers `ErrLocked`: wait briefly and retry.

The lease refuses a lock file that is a symlink, not a regular file or owned by another user. It does not refuse the lock file for its mode: a writable open logs a reach of the lock file wider than its owner's, or unproven, and lists it in `Report.Reach`. Another user who can open the lock file can lock it and hold the lease, and a writable open then answers `ErrLocked` once its `LockWait` passes. When nobody else may hold the lease, keep the lock file closed to other users, or deny them access to its directory.

Leases need a local filesystem. A program holding several stores takes their locks in a fixed order, by path.

While an install mark stands, every `Open` and `Create` of the path refuses with a `*FileError` whose check is `FileInstall`. The mark stays until the program that started the install finishes it with `ClearInstall`. A read-only open is not refused.

## Errors about these files

A `*FileError` names the file it refused through `Path()`, relative to the data file's directory, such as `x.db.lock` or `.x.db.bolttable/work`. `Path()` is empty for the data file and its directory, which the caller named; a lock taken in a missing directory names the lock file, except under `OpenReadOnly`, which takes no lease on it, only a shared lock on the data file. Neither its text nor the errors below it hold a file name: an operating system error is reduced to its errno, and another package's error is replaced by the errnos and sentinels it holds, filesafe's among them, without its own text (a cause that keeps none reads `cause withheld` in `FileError.Err`; the error's own text names only its check and a fixed reason), so `errors.Is` still matches `fs.ErrNotExist`, the errno and filesafe's sentinels. The same holds for a failed commit, close, copy or space reading.

## What is outside the contract

- A store has one name. Renaming, linking or retargeting its paths while it is open is outside the contract, and bolttable does not detect a file replaced outside its API.
- No store may be placed inside a private directory. A writable open, `LockPath` and `TryLockPath` refuse a path with a component of the form `.<name>.bolttable`, and a base name ending in `.lock`, with `ErrMisuse`.
- A path is made absolute once, at the call, so a later `os.Chdir` does not move the store.
