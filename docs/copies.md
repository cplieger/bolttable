# Copies

A copy is an ordinary store file with a mark that says so, readable by its owner alone and not encrypted. It holds the records that cannot be fetched again; `Clearable` and `NotCopied` namespaces are empty in it.

## Every day, all files of the app

```go
set := &copies.Set{
	App: "shop", Version: version, Folder: "/data/copies",
	Stores: []copies.Store{{DB: db, Name: "shop.db"}, {DB: accounts, Name: "accounts.db", ByCommand: true}},
	Files:  func(ctx context.Context, dir string) error { return copyPictures(dir) }, // may be left out
}
made, err := set.Make(ctx) // call it once a day
```

Each copy is a folder named by its time, with `copy.json` written last: a folder without it does not count. `Make` keeps the newest copy of each of seven days and every one of the last 24 hours. It removes nothing that is not provably a copy of this app, and nothing at all when the new one failed. `List` names them, `Check` reads one whole, or only the files you name, `Failed` tells of the last failure.

An app on [go/api](https://github.com/cplieger/go/tree/dev/api) has the calls to list, check, restore and take back ready in [go/parts/copies](https://github.com/cplieger/go/tree/dev/parts).

## Restoring

**While the program runs:** `set.Place(ctx, name)` checks the copy and lays it ready; damage in a store it does not take is no reason against it. Then end the program and start it again: `Open` brings the copy into today's form, however old it is, and puts it in the store's place. A copy that waits longer than 15 minutes is not applied. `DB.LastRestore` and `Report.Restore` say how it ended. A store marked `ByCommand` is left alone. Each store applies its copy on its own; if the program is killed while `Place` runs, call `TakeBack` at the next start or look at `Report.Restore` of each.

**While it does not run,** or when its file is lost: `bolttable.Restore(ctx, path, from, schema, options)`.

The file that was there stays among `Copies(path)`, marked `Replaced`. Numbers from `NextID` go on above both files, so none is given out twice.

**Only a part of it:** `db.ReadCopy(ctx, path, tables, fn)` shows some tables of a copy in today's form while the program runs, and `fn` may write what it wants into the store. The settings have it ready: [Settings](settings.md).

```go
c, err := set.Check(ctx, name)
if err == nil {
	_, err = all.FromCopy(ctx, db, who, filepath.Join(set.Path(c.Name), "shop.db"), false)
}
```

**By hand:** stop the program, put the copy in the file's place, start. The mark makes `Open` treat it the same way.

`Options.Restored` runs in the restored file before it takes the store's place, and in what `ReadCopy` shows. End there what must not come back to life, such as sessions. If it fails, the old file stays.

## Sealed fields

A field the app seals with a key file stays sealed in a copy, and the copy is worth nothing without that key. An app that wants its copies to work on a new machine opens the fields in `Copied` and seals them in `Restored`:

```go
Options{
	Key:      bolttable.Key{ID: keys.Current(), Has: keys.Has},
	Copied:   func(ctx context.Context, tx *bolttable.Tx) error { return openSecrets(tx, keys) },
	Restored: func(ctx context.Context, tx *bolttable.Tx) error { return sealSecrets(tx, keys) },
}
```

`Copied` changes the copy alone, never the store. The copy is written once more after it, and the store once more after `Restored`, so nothing of what they replaced is left in empty pages. Such a copy holds the secrets in the open: keep it where the key file could lie too.

## Going back after an update

`bolttable.GoBack(ctx, path, nil)`, with the program stopped, puts the file from before the last update back, for the older program. What was written since is not in it; that file stays too, as `Replaced`. A restore in between does not matter: `GoBack` always takes the newest file from before an update.

An app with several stores goes back with those its last update changed, and leaves the others: `Copies(path)` says of each older file when it was put aside (`Kept`), and the stores one start updated have times close together. Else a store the update did not touch would be set back to an update of long ago.

## Looking into a file

`bolttable.Look(ctx, path)` reads a store or a copy whole and says what is in it: when it was made, by which version, how many records per table, how many are damaged. It needs no schema and changes nothing.

## A lost file

When the store's file is gone but files from before an update still lie beside it, `Open` refuses instead of beginning with an empty store.
