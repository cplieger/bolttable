# Settings

Package `settings` keeps an app's settings in its store file. A section is a Go struct, and everything known about a field stands on it once: its name, limits, words, whether it is a secret and where that secret is sent.

```go
type Site struct {
	ID  string          `json:"id"`
	URL string          `json:"url" form:"address"`
	Key settings.Secret `json:"key,omitempty" for:"url"`
}

type Search struct {
	Every int    `json:"every" min:"5" max:"1440" form:"minutes"`
	Sites []Site `json:"sites" max:"20"`
}

all, err := settings.New(ns, "app.settings") // ns keeps its records
search, err := settings.Define(all, "search", settings.Options[Search]{
	About: "Where it looks, and how often.", Read: "settings.read", Edit: "settings.edit",
	Default: Search{Every: 60},
	Check:   askTheSites, // before the save, so it may take seconds
})
```

Declare the sections before the store is opened, like tables.

- **Read:** `search.Read(ctx, db)` answers the value with its secrets and a tag. `Current.Shown` is the value for an answer: a secret says only `{"set":true}`.
- **Save:** `search.Save(ctx, db, settings.Save{By: who, Tag: tag}, value)` checks everything, names every faulty field at once (`Faults`) and writes one save with its history entry. Another tag than the stored one is `ErrStale`. The first save counts also when it is the default, so `Current.By` says who decided.
- **Secrets:** a `Secret` carries `omitempty` in its tag, so that it can be left out. Left out, or sent back as they were read, they stay. `{"value":"..."}` sets one, `{"clear":true}` removes it. When a field named in `for` changes, or the entry is new, a stored secret is never used (the field may be a secret itself, such as an address with a key in it): it has to be sent again, unless the caller may decide that (`KeepSecrets`).
- **"Test this connection":** `search.Try` checks a value and fills in the stored secrets under the same rules, and writes nothing. `Options.Try` runs in it and never in a save, for what only a person who presses "try" wants, such as a test message.
- **On the disk** a secret is plain text, like the rest of the file, so a copy brings it along to a new machine. An app that wants one sealed seals the text before `Save` and opens it after `Read`; `Section.Rewrite` changes it with the key.
- **Lists:** an entry with an `id` keeps its secrets when it moves; a new one gets an id.
- **History:** `all.History`, the last 200 saves by field. Of a secret it says only that it changed.
- **Export and import:** `all.Export` is a file a person can read, without the secrets. `all.Import` takes one of any earlier version as one save, and with `dry` says what it would change and which secrets are missing.
- **The settings alone from a copy:** `all.FromCopy(ctx, db, who, path, dry)` brings back every section as it was in that copy, with its secrets, while the app runs, and leaves everything else as it is. A copy holds settings somebody saved when a table `app.settings.<section>` in it has records (`StoreContents`).
- **Fixed by the environment:** `Options.Fix` sets such fields and names them; they are shown and refuse a change.
- **For a form or a description:** `all.Sections()` lists every field with its kind, limits and default, without a file.

## As calls of an app

An app on [go/api](https://github.com/cplieger/go/tree/dev/api) has the calls ready in [go/parts/settings](https://github.com/cplieger/go/tree/dev/parts): read, save and try for each section, and the list of sections, the history, export, import and the settings from a copy for all together.

Whoever writes them by hand turns two errors of `Save`, `Try` and `Import` into answers for the person:

- **`Faults`**, taken out with `errors.As`: the value was refused. Each `Fault` names the field (`Path`), why (`Code`), and the limits or the allowed words. Show them beside the fields. As a status, 400.
- **`ErrStale`:** somebody saved since the caller read. Answer the section as it is now and let the person decide. As a status, 409, or 412 for a call with `If-Match`: `Current.Tag` serves as the ETag.

Any other error is the app's own, or one of the [store's](../README.md#errors).

## A section that changes

A new field needs nothing: it has its default until somebody saves another value. A field that goes, or changes its kind or its meaning, needs the next `Form` and a step from the old one. A file and an export of any earlier version go through the same steps.

```go
search, err := settings.Define(all, "search", settings.Options[Search]{Form: 2, Default: Search{EverySeconds: 3600}})
err = settings.Step(search, 1, SearchV1{Every: 60}, func(old SearchV1) (Search, error) {
	return Search{EverySeconds: old.Every * 60, Sites: old.Sites}, nil
})
```

A forgotten step is refused when the store is opened, before anything is changed.
