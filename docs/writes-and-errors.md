# Writes and errors

This page covers the rules an app's write code relies on. It says which errors poison a transaction, how `Batch` reruns, what an error can be and where detection stops. Read it before you write the helper an app wraps around `Update` and `Batch`.

## Poisoned transactions and clean refusals

A mutation is a call that can change rows or table state: `Put`, `Insert`, `UpdateExisting`, `Delete`, `DeleteDamaged`, `NextID`, `RaiseSequence`, `Stamp` and each cascade a delete starts. Every error a mutation returns is one of three kinds.

- A clean refusal is a domain answer decided before the mutation writes anything. It is a `*ConflictError`, `ErrExists` or `ErrNotFound`. It leaves no trace, `Tx.Err` stays nil, and the transaction commits its other writes.
- A fault is every other error, a codec's error, a `*CallbackError`, a `*CorruptError` and `ErrTooLarge` among them. A fault poisons the transaction. Every later mutation does nothing and answers the same error, reads keep working, and the transaction never commits.
- `ErrTxDone` reports a transaction that has already ended.

Decide your own refusals before the first write. A transaction that has written and then finds the input unacceptable must return an error, which rolls everything back. A fault poisons even when it is decided before any write, so bound what a person sends at your own trust boundary rather than relying on `ErrTooLarge`.

## The `Batch` rerun contract

`Batch` groups concurrent calls into one physical commit, at 1,000 calls or 10 ms after the first joined. Each call keeps its own answer.

1. `fn` may run more than once. Each run starts with a fresh `Tx`.
2. Only the committed run's writes, `NextID` values, stamp, marks and `AfterCommit` functions stay.
3. `fn` has no effect outside the transaction except through `AfterCommit`. A write on another file from a `Batch` member answers `ErrMisuse`, so a call that writes two files uses `Update`.
4. A member whose `fn` fails, panics or poisons its `Tx` leaves the group. The rest run again, and it then runs alone.
5. A commit failure is never rerun.
6. When the engine's rollback after a failed member panics, no member of that attempt runs again or alone, and none answers its own error, since its run read writes of members that never committed. Each answers `ErrCommit` joined with the rollback's `*PanicError`. A member whose context ended answers its context's error joined with it instead, and a member that called `runtime.Goexit` its own `*PanicError` joined with it. A member whose `fn` panicked also carries that panic's `*PanicError`. The open is fenced.

An ID from `NextID` is provisional until its transaction commits. Quote it outside the transaction only from `AfterCommit`. On a `Uint64Key` table, an explicit key above the sequence raises it, so `NextID` never returns a stored key. Only `Uint64Key` itself does this. An app codec that embeds it raises nothing, and must declare its own format.

## What an error can be

Every error the module returns is one of these:

- your own error, returned as is from a function you passed at the call site
- a context error
- an error matching a sentinel of the package through `errors.Is`.

A declared function's failure, an index extractor's error or panic for instance, is a `*CallbackError`. It matches `ErrCallback` and unwraps to the function's error or its panic's `*PanicError`. No engine error reaches you unless a function you passed returned it. No message the package builds holds stored keys or values.

`OutageClass` names why a file does not serve, for a recovery page or a log line. `WriteOutcome` classes a write's answer for an app's write helper.

`ErrInvalidFile`, class `damaged`, means the engine cannot use the file's bytes: they failed a check, or the engine panicked on a page it cannot use, so a backup is the way back.

`ErrReadFault`, class `unreadable`, means a page of the file could not be read, so its bytes were never judged. An open store stays open, and a retried call may meet the same fault. A reopen, by `Live.Reopen` or a restart, runs the page check again and answers `ErrInvalidFile` only if the bytes it then reads fail a check. A write that met a read fault is `OutcomeWriteFault`, and a commit that met one is `ErrCommit` or `ErrCommitUnknown`, class `unwritable`.

In a test, a read hook fails a chosen read. For `Open` or `Create`, pass the options returned by `bolttabletest.WithFaults(opts, bolttabletest.Faults{Read: hook})`. For `OpenReadOnly`, pass the options returned by `bolttabletest.WithReadFault(readOpts, hook)`. The failed read's error matches both `ErrReadFault` and the error your hook returned through `errors.Is`, so you can check that your code passes it on and never reads it as a missing row. Return an error of your own from the hook, since one that matches `ErrNotFound` makes the failed read match `ErrNotFound` too.

An open whose library read meets a read fault returns no handle. When that read follows an upgrade or a new store's birth that committed, the next open finds the committed file.

Two engine steps end the process on a read fault instead of answering `ErrReadFault`. The first is the engine's begin of a transaction this library makes. It reads the meta pages while it holds the engine's own locks, and recovered there, the fault would leave later calls and the close waiting forever. The second is the page walk of the engine's scan for free pages, which runs in a goroutine of its own. The engine scans while it opens a file that stores no freelist, and again when a commit fails while the newest valid meta page stores none.

This library always stores a freelist, and a writable open stores one for a file that had none. So only a file another tool wrote meets the scan: at its open, or after a failed commit once the meta page that open wrote is damaged. After the restart, the open's checks read the file again: a page they still cannot read answers `ErrReadFault`.

The engine's begin of a transaction also panics, with no fault, when neither meta page of the file is valid. That takes both to go bad while the file is open. If the engine panics while beginning a transaction, it can leave its locks held. The panic can reach the caller or end the process, a close or a clean-up can wait forever, and a failed commit's check can answer `ErrCommitUnknown` with the engine blocked. Restart the process.

`ErrClosed` is matched by a `*ClosedError` and nothing else. The failure that closed a `Live` is read through `Live.Err`, never wrapped into the call's answer. A writer that runs on its own schedule reads `ErrClosed` as a skipped write.

`ErrCommit` and `ErrCommitUnknown` are two outcomes, and neither ever matches the other. `ErrCommit` means nothing is visible. `ErrCommitUnknown` means the commit may be visible and durable. A failed remap of the file's mapping inside a commit is an unknown commit.

## Damaged rows

A row that does not decode, or an index entry or counter total that does not match its rows, answers a `*CorruptError`. Its `What` field holds a `CorruptWhat` constant, which an app may switch on. Reads never turn such an error into absence.

`Table.DeleteDamaged` deletes the row a `*CorruptError` reported, only when its stored value does not decode or a nested bucket stands at its key. Its index entries and cascades go with it. `DeleteUnparsableRows` deletes every row whose key does not parse, run with the app stopped.

A package that decodes a row's value further after the core, and finds damage in a row the core codec decodes, returns `table.Corrupt(r, k)` from inside the read that found it. That error names the row as the core's own errors do, fingerprint included. The package repairs the row itself: `Table.Key` reads the row's key back from the error's `Subject`, and `Table.Delete` in a write transaction removes the row.

## The write pipeline

Every row write runs through one pipeline, which keeps every index, counter and cascade in the row's transaction. A `Put` whose encoding equals the stored bytes is skipped, so nothing is written and no subject is recorded. A transaction whose writes were all skipped commits nothing. A codec whose value has several encodings of one meaning defeats the skip.

The library writes rows outside the pipeline in two classes only. Derived-only maintenance rebuilds indexes and counters and changes no row. Row changes such as `DeleteUnparsableRows` record what they change. No engine handle, transaction, bucket or cursor leaves the library.

## Nesting and contexts

Inside a transaction or a callback, pass on the context bolttable gave you. That is `tx.Context()`, a read's `Context()` or a callback's context. bolttable reads its marker and refuses, with `ErrReentrant`, a call that would deadlock or begin a second transaction of the same handle.

Detection is only as good as the context passed. A fresh `context.Background()` inside a transaction is not detected, and a call that waits for that transaction deadlocks. A goroutine started inside a transaction without its context must not call a waiting call of the same handle while the transaction waits for it. Declared functions receive no context and must not call the store.

On another file, a read inside a write is allowed. A write inside a write is allowed only when the inner path sorts after the outer one. Any transaction on another file inside a read of a writable handle is refused.

## The write fence

Three failures fence an open. A commit answered `ErrCommitUnknown` fences it. A commit answered `ErrCommit` fences it when a memory fault or a panic ended the commit inside the engine and the meta pages show that it did not land. An engine rollback that panicked fences it too, and the call it belonged to answers that `*PanicError` joined with its own error.

Every later call that would begin a write answers a `*WriteFenceError`, which matches `ErrWriteFenced`. Its `Cause` holds the failure that fenced the open. After a failed remap reads are refused too. `DB.Err` and `Live.Err` report the fence, and `Live.Reopen` lifts it. `WriteHealth.Healthy` satisfies `health/v2`'s `Signal`, so register it once at start-up.

`bolttabletest.Faults.Commit` fails one run of a call, never a whole `Batch` group.

## Codecs and revisions

- Declared functions, such as index extractors and counter weights, must be pure. A codec value is shared by every transaction, so it must be safe for concurrent use.
- A codec's revision is compared for equality only, and carries no order. A revision freezes the forms a codec emits, so a change to them takes a new revision.
- `bolttabletest`'s golden helpers check stored forms against files in `testdata/`. Run the tests with `UPDATE_GOLDEN=1` to rewrite a file under a changed revision.
- Every table holding a sealed value declares `TableOptions.Sealed`.
- Never hand-write a sortable key encoder. Use `OrderedKey` or package `ordkey`.

## Reads

Keep read transactions short. A commit that must grow the file's mapping waits until every open read ends, and every new read waits behind that commit.

Inside a write transaction, `Scan` seeks again after each call of `fn`, so `fn` may write. A row `fn` deletes ahead of the scan is not visited, and a row it inserts ahead is. An index scan whose `fn` moves an entry ahead in the scan's direction meets that entry again. Collect the hits first, or scan against the direction of the move.

## Defaults and dependencies

| Setting | Default |
| --- | --- |
| `Options.Logger` | `slog.Default()` |
| `Options.LockWait` | zero: the open tries the lease once |
| `Options.Name` | required: 1 to 64 bytes of lowercase ASCII letters, digits, `.`, `-` and `_`, starting with a letter |
| `Batch` group | 1,000 calls or 10 ms |
| `Scan`'s context check | before the first row and every 256 rows |

At run time the module depends on `go.etcd.io/bbolt`, `golang.org/x/sys`, `github.com/cplieger/go/filesafe` and `github.com/cplieger/go/slogx`. Its own tests also use `github.com/cplieger/go/apptest`, which an app's build never links.
