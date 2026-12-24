# When the file is damaged

A disk, a cable or a memory chip changes a byte now and then. A power cut or a kill does not damage the store.

## How it shows

- **At the start.** `Open` reads every page. A page that is not what it should be answers `ErrInvalidFile`. Where keys are out of order, a search could miss a record without a word, so `Open` writes the store anew: a damaged index is whole again after it, and a record whose key is damaged refuses the start, as in an update.
- **At a read.** Every record has a checksum over its table, key and value. A damaged one answers `ErrCorrupt` wherever it is met: `Get`, `Scan`, and also `Put` and `Delete` of the same key, since the lists that name it can no longer be put right. The other records go on working.
- **In a copy.** `CopyTo` and `copies.Set.Make` answer `ErrCorrupt` and keep the older copies. So a daily copy finds damage within a day; show `Set.Failed` to a person.
- **In an update.** `ErrUpgradeBlocked`, with the table and the number of damaged records. The file stays as it was.

A counter answers `ErrCorrupt` for a damaged total, and so does a write that would change it. Indexes have no checksum of their own. `Index.Row` compares each entry with its record and answers `ErrCorrupt` when they do not fit; an index that is read without its records can answer something wrong.

`bolttable.Look(ctx, path)` counts it all while the program is stopped: `Damaged` per table, and `BadLists`, the indexes and counters that do not fit.

Which record it is:

```go
if ce, ok := errors.AsType[*bolttable.CorruptError](err); ok && ce.RowKey != nil {
	id, err := users.ParseKey(ce.RowKey) // the text of the error never holds a key
}
```

**The last save.** When the newest of the file's two head pages is damaged, the store opens as it was one save earlier. A power cut in the middle of a save looks the same and loses nothing that was confirmed. The log says `bolttable.meta.damaged`.

## What to do

**Restore a copy** when you have a good one and can do without what was written since: [Copies](copies.md#restoring). When the store does not open at all, `bolttable.Restore` works without it. The damaged file is kept as `replaced-<n>`.

**Or go on without the damaged records:** start once with `Options.DropDamaged`. The library writes the store anew from the records that are whole, and builds every index and counter from them. `Report.Damaged` says how many are missing, and `Report.DamagedFile` keeps them, one a line:

```json
{"table":"shop.users","key":"AAAAAAAAAAU=","value":"eyJuYW1lIjoiQW5uYSJ9","text":"{\"name\":\"Anna\"}"}
```

`key` and `value` are the stored bytes in base64, `text` is the value where it is readable. One of these bytes is wrong, so look before you enter something again by hand. The library never removes this file.

`DropDamaged` cannot help when whole pages are broken (`ErrInvalidFile` again). Then only a copy does.

Records that can be fetched again need nothing of this: a damaged record in a `Clearable` namespace empties the group at the next update, and `DropDamaged` or a restore does it at once.
