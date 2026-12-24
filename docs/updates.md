# Updates

When a new version of your program stores something else, `Open` brings the file along. It writes a second file beside the first, checks every record on the way, and puts it in the first one's place. The first one stays as it was: it is the copy from before the update. The program is not running yet meanwhile. 600,000 records take about ten seconds.

A power cut or a kill at any moment leaves the whole old or the whole new file, and the next start goes on.

## What needs nothing

A new table, index, counter, cascade or field. A field that older records lack reads as its zero value. An index whose `Revision` changed is built anew. An older program would build it back; if it must not, as with a new rule for what is unique, raise the `Form` too, with a step that answers the record as it is.

A new unique index meets the records that are there. If two of them have the same key, the update is refused with their number.

## What needs a step

A field that is removed or renamed, changes its kind or its meaning, or a key that changes. Raise the table's `Form` by one and say how a record of the old form becomes one of the new:

```go
type UserV1 struct { // stays in the program for as long as such a file may turn up
	Name  string `json:"name"`
	Email string `json:"email"`
}

type User struct {
	First string `json:"first"`
	Last  string `json:"last"`
	Email string `json:"email"`
}

users := bolttable.Must(bolttable.DefineTable(kept, "users", bolttable.Uint64Key{}, bolttable.JSON[User](),
	bolttable.TableOptions{ID: "shop.users", Form: 2}))

err := bolttable.DefineStep(users, 1, bolttable.Uint64Key{}, bolttable.JSON[UserV1](),
	func(id uint64, old *UserV1) (uint64, *User, error) {
		first, last, _ := strings.Cut(old.Name, " ")
		return id, &User{First: first, Last: last, Email: old.Email}, nil
	})
```

- A file of form 1 runs through every step up to today's form in one start, so nobody has to install the versions between.
- `ErrDrop` as the step's answer removes a record. When steps bring two records to one key, `DefineMerge` says how they become one; without it the update is refused.
- **A forgotten step is noticed.** The file knows which fields its records have. A stored field the program has no place for refuses the start, before anything is changed.

## Records that can be fetched again

A namespace with `Clearable: true` holds what a scan or another server can give again. Its tables need no steps: when their form changes, or a record in them is damaged, the whole group is emptied and the start goes on. `Report.ToFill` names the group, over restarts too, until the program says `tx.Filled(ns)`. Until then "no records" means "not fetched yet".

## When it does not work

- **A damaged record** among those that are kept refuses the update. Restore a copy, or go on without it: [When the file is damaged](damage.md#what-to-do).
- **An older program** refuses a file a newer one wrote (`ErrNewerBuild`) before it writes anything. To go back, see [Copies](copies.md#going-back-after-an-update).
- **No room:** the disk needs space for the store twice. It is checked before the update begins.

The newest file from before an update always stays, up to two more for seven days. `Copies` lists them.
