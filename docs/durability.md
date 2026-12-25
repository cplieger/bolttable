# Durability

This page states what an acknowledged commit survives, where that claim holds, the engine settings bolttable fixes and which test proves each part. Read it before you choose a filesystem for a store or handle a failed write.

## The contract

1. An acknowledged commit, an `Update` or `Batch` call that returned nil, survives a process kill. With a filesystem and device that honour `fsync`, it also survives power loss.
2. Commits become durable in commit order. One writer orders them, so revisions and `NextID` values are durable in that order. After a crash, the commits a file holds are a prefix of commit order. That prefix holds every acknowledged commit, and perhaps commits answered `ErrCommitUnknown` and the last commits not yet answered. Concurrent callers' returns are not ordered.
3. A commit is atomic. After a crash it is wholly present or wholly absent.
4. `ErrCommit` means nothing of the commit is visible, and the next commit may succeed. A full disk before the meta write is this case and heals by itself. A failed remap inside the commit is not, so it answers `ErrCommitUnknown` and fences the open. A memory fault or a panic can also end a commit inside the engine. If the meta pages then show that the commit did not land, it answers `ErrCommit` and fences the open, because the engine's in-memory list of free pages misses the pages that commit took. A reopen reads that list from the file again.
5. `ErrCommitUnknown` means the commit may be visible and may be durable. It never matches `ErrCommit`, and a failing call answers exactly one of the two. The library never replays it. The open is fenced, and every later call that would begin a transaction answers its `*WriteFenceError`, until a reopen. A reopen makes the meta it chose durable before any page is reused.
6. `OnCommit` and `AfterCommit` run only after their commit is durable. A transaction that wrote nothing ends in a rollback and still runs its `AfterCommit` functions after it.
7. `Close` answers nil only after the engine's close has succeeded. A failed engine close answers `ErrCloseFailed`, and the next open opens the file as any open does.
8. Every new name and every rename bolttable makes, the data file's included, is durable before the call that made it returns.
9. Process-kill tests prove recovery from a process crash only. The crash-image suite proves the power-loss claim.

## Where the claim holds

The claim holds on Linux with ext4 (default `data=ordered`), XFS or btrfs, on a device that honours cache flushes. It does not hold on network filesystems such as NFS or SMB. It does not hold on filesystems mounted with barriers off (`nobarrier`), or on devices whose volatile cache acknowledges flushes it has not done.

**Warning:** it does not hold on ext4 with `fast_commit` on a kernel that lacks either of the two upstream fixes bbolt's README lists under "Known Issues". There an unclean shutdown can damage a memory-mapped file. Turn the feature off with `tune2fs -O ^fast_commit <device>` while the filesystem is unmounted.

## Fixed engine settings

Every engine open bolttable makes uses one set of bbolt options, and no `Options` field reaches them:

| Option | Value |
| --- | --- |
| `NoSync`, `NoGrowSync`, `NoFreelistSync` | false |
| `PreLoadFreelist` | true |
| `FreelistType` | hashmap |
| `InitialMmapSize` | 1 GiB |
| `Timeout` | 1 ns, since bolttable's lease does the waiting |
| `OpenFile` | a single-use function that hands back the descriptor bolttable opened and checked |
| `MaxSize` | 0 |
| `Mlock` | false |
| `PageSize` | the engine's default |
| `ReadOnly` | true for `OpenReadOnly` only |

They cover a writable open, every `Live` reopen, `OpenReadOnly`, a new store's build and the read-only open `TakeCopy` copies from. No engine writes a copy with `NoSync`. A copy is written to a pending file in `work/` and synced before it is published.

## What the crash-image suite cannot cover

The suite replays a block-device log of a real workload to every entry and checks each image. It cannot cover these cases.

- Torn or reordered writes inside one flush epoch, because no point is replayed torn or reordered.
- Short writes by the engine, because bbolt keeps no count bolttable can read.
- A device whose volatile cache acknowledges flushes it has not done.
- Filesystems other than ext4, whose claims rest on `fsync` semantics.

## Which test proves which claim

| Claim | Test |
| --- | --- |
| Points 1 to 3 and 8, power loss | the crash-image suite, `crashload suite`, with its red control `crashload run -red` failing first; in CI each seed runs as one `crashload record` and parallel `crashload replay -shard i/n` jobs, which together check every point of the record once |
| Point 2 | `TestDeliveryOrderMatchesCommitOrder` and the suite's ordered-presence check |
| Points 4 and 5 | `TestMetaCheckClassifies`, `TestSyncFailureOutcomes` and the suite's meta-fault phase |
| Point 5, the reopen | `TestDurableMetaStep`, `TestTornMetaFallsBack` and `TestMetaWritebackFailureReopen` |
| Point 6 | `TestCallbacksRunInCommitOrder` |
| Point 7 | `TestDescriptorClosedOnce` |
| Point 8 | `TestSyncFailureOutcomes` and `TestReplaceSyncsBothDirectories` |
| The fixed settings | `TestEngineOptionsAreDurable` |
