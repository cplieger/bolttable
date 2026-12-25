# Files

For a store at `/data/shop.db`:

| Path | What it is | Who removes it |
| --- | --- | --- |
| `/data/shop.db` | the store | nobody |
| `/data/shop.db.lock` | its lock; always empty | nobody. Do not remove it while a program runs |
| `/data/.shop.db.bolttable/copies/old-<n>-<time>` | the store from before an update | the library: the newest stays, two more for seven days |
| `/data/.shop.db.bolttable/copies/replaced-<n>-<time>` | the store that a restore, a going back or a repair replaced | the library: the newest three, for seven days |
| `/data/.shop.db.bolttable/copies/damaged-*.jsonl` | records `Options.DropDamaged` left out, one JSON object a line | you |
| `/data/.shop.db.bolttable/restore.db`, `restore.json` | a copy laid ready, and how the last restore ended | the library |
| `/data/.shop.db.bolttable/work/` | files being written | the library, at every start |

The library makes its files and folders for their owner alone (0600, 0700). It uses a file of another user, or one that others can read, all the same; a store that every user of the machine can read is warned of in the log. The store itself must not be a symbolic link, since an update puts a new file in its place. For the same reason a container needs the folder mounted, not the single file.

The file grows in steps of 1 MB, so an almost empty store shows a little more than that; a copy has just the size of its content. A store that is more than half empty, from 64 MB of empty space on, is written anew at a start, if there is room.

The log lines carry the store's `Name`, and never a stored key or value.

## What a power cut or a kill can do

- A save that was answered with nil is on the disk, whole.
- A save that was not answered yet is there whole or not at all.
- An update or a restore leaves the whole old or the whole new file.
- A full disk refuses a save, a copy, an update or a restore (`ErrCommit`, `ErrNoSpace`) and changes nothing. With room again the next save works by itself. The store opens on a full disk too, as long as it needs no update.

This holds on Linux with a local disk that does what it says when it is asked to sync (ext4, XFS, btrfs, ZFS), and not on network folders. On ext4 with `fast_commit`, see "Known Issues" in bbolt's README.

`internal/powercut` tests it: it records the writes and syncs of a real update and a real restore and simulates power cuts from them, with the later writes partly missing or torn and the later names partly missing. It runs every week and for every change; 9,000 cuts in a row left no broken store.

Every record carries a checksum over its table, key and value. A changed byte is noticed at the next read of that record, in every update and in every copy: [When the file is damaged](damage.md).
