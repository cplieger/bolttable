# changefeed

Package `changefeed` announces the commits of bolttable stores to web clients. Each commit names its kinds in one `changed` frame per view of the readers allowed to hear them, and a reader catches up on what those kinds changed through one read of the store's change log.

It builds on bolttable's own change log (`Options.BeforeCommit`, `Options.OnCommit`, `ReadTx.Since`, `Retention`) and on [`github.com/cplieger/go/sse/v2`](https://pkg.go.dev/github.com/cplieger/go/sse/v2), whose hubs serve the streams and whose `feedwire` package writes every frame.

## Sources and kinds

A **source** is one bolttable DB with its own epoch and revisions (a logged source), or one in-memory set of parts (an unlogged source). An app usually has three logged sources, its product store, its settings file and its accounts file, which never share a file. One source's new epoch, at a restore for instance, never resets another's position.

A **kind** is one name the feed announces. Each belongs to exactly one source, and kind names are unique across sources, at most 64 in all.

- `Rows(name, table, key, view)` is a kind whose catch-up answers each changed row of the table through `view`, and each removed row's key as `key` spells it. `view` runs in the catch-up's one read transaction, so rows it joins from other tables come from the same snapshot, and its error fails the catch-up.
- `Roots(name, prefix, key, answer)` is a kind whose catch-up answers each changed `Synthetic` subject whose key starts with `prefix` as a row: `answer` gives the row, or found false for a removal, whose key `key` spells. Both functions get the synthetic key after `prefix`, and `answer` runs in the catch-up's read transaction. A root that collapses many rows, such as an entry over its copies, then answers as data, and the reader needs no re-read of every view it shows.
- `Signal(name, tables...)` is a kind with no row on the wire: a catch-up lists it in `signals`, and the reader re-reads its own row.
- `WithMarks(marks...)` makes a kind claim every commit that carries one of the marks (`Tx.Mark`), and `WithSynthetic(prefixes...)` every `Synthetic` subject whose key starts with one of the prefixes. Such a subject or a mark lists the kind in `signals`, a `Rows` or `Roots` kind included: only a `Roots` kind's own prefix answers rows.
- `Source{Name, Schema, Kinds}` declares a logged source. Its name is a lowercase letter, then at most 31 lowercase letters, digits or underscores, so it can be a key of the `Feed-Position` header.

The feed refuses to start, in one joined error, a source name outside that grammar, a kind name outside the code grammar or above 32 bytes, more than 64 kinds, two kinds of one source on one table prefix, one mark or overlapping synthetic prefixes, and a non-silent table of a source's schema (`Schema.Prefixes`) that no kind claims. A `Silent` table needs no kind.

### Who may receive a Rows kind

A `Rows` kind's catch-up is the data, not a hint: its projected rows go whole to every principal of every view that holds the kind, and `view` takes no principal. The same holds for a `Roots` kind and its `answer`. So one rule covers every case: **use `Rows` only when every principal of every shape that admits the kind may receive every projected row; otherwise split the table by shape, and where rows differ per principal within one shape, mark the read `Personal`, which names no kind outside a `OnePerson` table.**

The rule has two arms:

- An app whose rows differ in who may read them by shape (a scope or a role) splits the rows into two tables, one kind each, which the views then separate.
- A read whose rows differ per principal within one shape ("my keys", "my jobs" in a multi-user app) is `Personal` and names no kind at all. A `Signal` kind would still move the shared view's numbers and send its frame to every session of the role, which tells each person when another's records change. Its screen re-reads after the tab's own write and at each `listening` frame of the source its records live in, so it is fresh after every reconnect and every restore. In a `OnePerson` table every principal is the one person, so a `Personal` read names its kinds as any read does.

### Not in the feed

Rows in frames; history or an audit trail (the log is retention-bounded and names subjects only); push for anything but a commit (a `Signal` is one: it commits a mark) or a `Bump`; agent long-polling; a cross-process unlogged source (one spans one process); and per-row authorization below a kind.

## What a commit announces

- **An unchanged write stays quiet.** `Table.Put` of bytes equal to the stored ones records no subject, and a transaction with no subject and no mark reserves no revision, so a poller that writes what it read announces only the rows that differ. Bookkeeping such as per-repository read times goes in a `Silent` table, and so does session or key activity: a write to a `Silent` table makes no frame. The feed adds no comparison of its own.
- **A deletion is a change.** The catch-up reads each changed row in its one read transaction: a present row is an upsert, an absent row a removal.
- **A parent's kind** is announced through `WithParents`, set as the store's `Options.BeforeCommit`. It returns every touched subject, then each parent subject the function names for it, deduplicated in first-seen order, and a function error fails the transaction. A deleted child still names its parent when the function reads the parent from the subject's key (`Table.Key`). The parent kind claims the result with `WithSynthetic` or `WithMarks`. A `BeforeCommit` that returns only the parent drops the child, whose kind then gets no frame and no catch-up.

## The callbacks the feed hands to bolttable

- `Feed.OnCommit(source)` is the source's `Options.OnCommit`, chained with the app's own. It runs in bolttable's commit order, may `View` and publish (a hub's publish never blocks), and never blocks, writes, or calls `Close`, `Swap`, `Open` or `Refuse` on the `Live` it serves, which would deadlock the writer. An app's own chained callback keeps the same rules.
- `Feed.Start(source, live)` registers the source's open hook before the handle's first `Open`. At every open, the first and each `Swap`'s reopen, the hook gives that source alone a new epoch in every view, with view revision 0 at the head it reads, and publishes a `listening` frame naming only that source before any frame of the new epoch. Commits before the first open are not announced. A replace of the file through `Swap` therefore needs no call to the feed.

## Views and their numbers

A **view** is the set of kinds and app events one shape of reader may hear. The feed never leaks a kind or a revision across views:

- Each view keeps its own revision per source, a counter that moves by one for each commit of the source that touched one of the view's kinds, so a reader learns nothing of commits in kinds it cannot read.
- A view's **wire epoch** for a source is the first 16 bytes, in hex, of HMAC-SHA-256 under a per-process key over the source's DB epoch (or an unlogged source's boot id) and the view's random id. A view change, such as a role change or a narrowed key, shows as a new epoch, and the epoch names nothing shared with another view.
- Each view has its own `sse` hub, served with every event in scope, so a stream's `id:` offsets, its hello `floor` and `head`, and its replay count only that view's frames. A reconnect presenting another view's cursor is answered `epoch_changed`.
- A commit publishes at most one `changed` frame on the hub of each view whose kinds it touched, naming only those kinds. A view's numbers move and its frame is published under one lock, so the frames of one view leave in the order its numbers move.
- A view revision above 999,999,999,999,999 (`feedwire.MaxRev`) is never served: the view logs once at ERROR and answers `internal_error` until the source reopens.

## The stream and its frames

`Feed.Stream()` serves the request's view's hub. Each connection's first frame after the hello and any replay is the view's `listening` frame, which names each started source of the view with its epoch and each kind's floor (the view revision of the newest commit or `Bump` that touched it). A request no view holds, or whose `Wire-Version` the frame cannot carry, answers `internal_error` before the stream starts, logged at ERROR.

Every frame is written by `feedwire`:

```text
event: changed
data: {"source":"store","epoch":"9f2c…","rev":1234,"kinds":["budgets","runs"]}
```

- `Feed.Signal(source, kind)` announces an event of a logged source that makes no commit of its own, such as a session or key passing its expiry. An event that commits a row, such as a sign-in or a key mint, already moves its kind through `OnCommit`, and a `Signal` on top would send a second frame for the same change. `Signal` sets the kind's pending flag and returns at once, so a burst of any size is one flag and no call blocks. The feed's goroutine commits each flag as one transaction carrying only the kind's first mark, which reaches `OnCommit` and the log like any commit, and a failed commit keeps the flag until the source is open again. A `Signal` of a source that is not a logged source of the feed, an undeclared kind, a `Rows` or `Roots` kind or a kind claiming no mark is refused and logged at ERROR.
- `Feed.Bump(source, parts...)` announces that parts of an unlogged source changed. Each call moves the revision of every view holding a named part by one and publishes one `changed` frame per such view, with no timer and no merge; the reader re-reads the part's own row. A part its source does not declare refuses the whole call, logged at ERROR.
- `Feed.Publish(name, data)` writes one of the app's own declared events on the hub of every view whose readers may hear it, and on no other. An undeclared name, data that is not UTF-8 and data whose frame could pass `sse.MaxFrameBytes` are refused before any hub publishes it.
- `Feed.Shutdown(ctx)` stops committing `Signal` flags and shuts every view's hub, so each open stream receives `sse:reset` with reason `shutdown`.

## The catch-up

A reader holding a view position on a logged source asks for what changed since it, with `Query`: `source`, `epoch` (32 lowercase hex), `since` (a decimal with no sign or leading zero) and `kinds` (a comma list of the source's kinds; left out, it asks for every kind of the source the view holds, and an empty value is refused). Each value has one spelling, and a kind the view does not hold is refused. The answer type embeds `Head` beside one `Upserts` and one `Removed` struct, each with one `omitempty` field per `Rows` or `Roots` kind, named by the kind: `[]W` of the kind's view type in `Upserts`, `[]string` in `Removed`.

The catch-up runs in one read transaction of the source. It pages the log 1,000 changes at a time and counts each row subject, a `Roots` kind's synthetic subject included, once however many kinds or changes name it, and reads it once. `rev` is the view revision of the newest commit at or below that transaction's head. It answers `full`, with empty `upserts`, `removed` and `signals` and the view's current epoch, when the reader's epoch is another one, its `since` is no longer in the log or above the head, more distinct rows changed than the subject cap (5,000 by default), or the encoded rows pass the answer cap (4 MiB by default). A reader given `full` re-reads every collection of the source it holds. A namespace recreate touches every subject of its tables, so a catch-up across it answers `full` through the subject cap.

**An unparsable key fails the catch-up.** bolttable wrote every subject in the log, so a `Rows` subject whose key `Table.Key` cannot parse is a corrupt store: the whole catch-up fails with an error matching `bolttable.ErrCorrupt`, logged at ERROR naming the source, the kind and the subject in hex, and no row is skipped. An error from a `view` or an `answer`, and a `key` text that is empty or not UTF-8, which no removal could carry, fail the catch-up the same way, logged alike.

## Retention

A catch-up reaches back as far as the store's `Options.Retention`, which the feed reads at each open through `DB.Retention`. `Start` logs a WARN once when it is 0, because every catch-up then answers `full`. forge-scout sets 10,000 and seadex-scout 20,000.

## Memory

Each view keeps, per logged source, the store revision of every view revision the log still holds: at most `Retention` + 1 entries of 8 bytes. At 64 views of one source, a 20,000-entry retention and every map full, `BenchmarkViewsHeap` measures a live heap of 10.03 MiB for the whole feed, 164,411 bytes per view, with each hub at `sse`'s default of no replay. An app has four to eight views in practice, an eighth of that. Each hub's replay buffer adds the view count times the hub's `WithReplay` and `WithReplayMaxBytes`, and a frame is a few hundred bytes at most.

## The lockstep rule

The `changed` and `listening` frames and the `Feed-Position` header are one wire between this package, which writes them, and `@cplieger/sse/feed`, which reads them. A change to any frame member or to the header changes `feedwire`, its fixtures, `Version` and the TypeScript parser in one pull request of [`cplieger/go`](https://github.com/cplieger/go), and this package adopts that `sse` tag in its next bolttable tag. No member is added inside a version.
