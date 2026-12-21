# Designing an app's store on bolttable

This guide is for the developers and reviewers of a cplieger app that keeps its state in bolttable files. It settles how many store files an app has, which package writes them, how each namespace behaves when its format changes, what the app does when a file will not open, where side effects run, what is worth storing, how the app checks its file for drift, and how the app exports and restores its data. It is methodology, not API reference: the API reference is [bolttable on pkg.go.dev][pkg].

Three companion guides cover the parts of the product file with rules of their own: [settings](settings.md) for the settings document, [changefeed](changefeed.md) for the live stream, and [jobs](jobs.md) for job records. Every security point below cites the [app security standard][std] by rule number and does not restate it.

The words MUST, SHOULD and MAY are used as [RFC 2119][rfc2119] defines them. Each rule names the bolttable API that implements it in the current release, or says that none does yet.

## Files

**An app MUST keep two store files: its product file, holding its product data and its product settings, and the accounts store file that [security standard rule 8.1][std-archives] requires.** Product settings then commit with the rows they change, as the [settings guide](settings.md#where-each-setting-is-stored) requires, and a restore of the product file can never bring back an old security setting. A save is atomic only within one store file, so the app MUST NOT offer one save that writes both files, and the [settings guide](settings.md) says how a page shows both.

**The app MUST NOT encrypt either live store file as a whole.** Each secret in it stays sealed per field as [security standard rule 7.4][std-secrets] requires, and encryption of the disk is the host's.

API: one [`NewLive`][NewLive] handle per file, opened with `Live.Open`, under one [`Schema`][Schema] each, so every open runs the hooks registered with [`Live.OnOpen`][Live.OnOpen]. The accounts store's contract is access's ([Implementing the store][access-storage]).

**Every data file of a store MUST be created and kept as [security standard rule 7.11][std-secrets] requires, on every open of a file the app owns, staged files and copies included.** A creation mode covers only a new file, and a volume remounted with looser modes is found only by a check of each handle as it opens.

API: [`Create`][Create] requests mode 0600 for the data file and reports a wider or unproven access. Every open checks the data file on the handle it opened. It refuses a symlink, a file that is not regular or one another user owns, with a [`*FileError`][FileError]. [`OpenReadOnly`][OpenReadOnly], which opens a copy, checks its file the same way. The private directory, `work/` and `copies/` are refused when one is a symlink, not a directory or owned by another user. They are also refused when one changed between its check and its open. Who else can reach one of them, the lock file or the data file is the user's own setup. For each of them whose reach is wider than its owner's or unproven when a call last checks it, the call logs a `bolttable.file.reachable` warning, and it never refuses it. A writable open checks the lock file through the lease it holds. A writable open also lists in `Report.Reach` each of the private directory, the lock file and the data file whose reach is wider than its owner's or unproven, with health's `data_reach_wide` grant. A principal you let change entries in the private directory can change what the store publishes, installs and restores. bolttable reports that grant and does not defend against it.

[`LockPath`][LockPath] creates `<path>.lock` mode 0600. The lock file holds no data, so its mode refuses nothing: [The lease](files.md#the-lease) says what is refused and who else can hold it.

## One package writes the store

**One store package MUST open every transaction on a file and declare every table prefix in one file. Each table MUST have one owning package, which keeps its handle unexported.** The compiler then shows who writes each table, and a reviewer finds every transaction, and every invariant across tables, from one place.

**The store package's tests MUST list every table the schema declares, wherever it is declared, and compare that list with the declaration file.** A test that checks only the handles the declaration file lists never finds a table declared somewhere else.

API: [`DefineTable`][DefineTable] refuses a prefix byte used twice in a schema. [`Schema.Tables`][Schema.Tables] lists every declared table with its namespace, name, prefix and whether it is silent ([`TableInfo`][TableInfo]). The test compares that list with the declaration file's inventory. [`Schema.Table`][Schema.Table] answers the same for each handle the declaration file lists. Neither needs an open store.

**Every write MUST go through one helper that sorts the result into four outcomes: nil, the app's own refusal passed through unchanged, a write fault, and a corrupt row.** A handler then answers each outcome the same way everywhere: a refusal is the caller's error, a write fault is the store's outage, and a corrupt row names the damage and its remedy.

API: [`WriteOutcome`][WriteOutcome] classes the answer of [`DB.Update`][DB.Update] or [`DB.Batch`][DB.Batch] as `OutcomeCommitted`, `OutcomeRefused`, `OutcomeWriteFault` or `OutcomeCorruptRow`, and the helper switches on it. A write fault ends the process only when it matches [`ErrCommitUnknown`][errors], as [When a file will not open](#when-a-file-will-not-open) says. A writer that runs on its own schedule reads [`ErrClosed`][errors] as a skipped write, never as a fault, as the error's doc says.

## Namespace kinds

**Each namespace MUST be durable unless it is declared clearable.** A durable namespace's format change is refused with its cause before anything is written, so the app's developer writes the migration explicitly, the expand, migrate and contract steps of a [parallel change][fowler-parallel]. [Google's SRE book][sre] reports that the most common user-visible data loss comes from deletion or broken references caused by software bugs, and a refused open keeps a format change from causing either.

**A namespace MAY be declared clearable only when its data is rebuilt wholly from upstreams, or when its owner has ruled the data disposable.** Clearing it on a format change then loses nothing the app cannot fetch again, or nothing anyone needs. The reason MUST be written beside the declaration, so a reviewer can check it.

**Tables that reference each other MUST clear together, in one transaction.** A clear that leaves a row pointing at a row that is gone breaks the app's own invariants on the next read.

API: [`NamespaceOptions`][NamespaceOptions] `Clearable` declares a namespace clearable, and its zero value is durable. The kind is stored in the file. A format change clears a table only when its namespace is clearable in both the stored kind and the build's, and a change of the kind alone opens and records the new kind.

A writable open clears a clearable table whose format changed. It first takes a copy of the file into `copies/` (`Options.Reset`), and each clear leaves a reset-journal entry that the app reads with `ReadTx.PendingResets` and acknowledges with `Tx.AckClear`. [`TableOptions`][TableOptions] `ClearGroup` names tables that always clear together, and sealing the schema refuses a cascade from a clearable namespace's table into a durable one's.

A declaration that the stored contract cannot take, on a table that the open does not clear, fails the open with a [`*ContractError`][ContractError] that names the table and each finding, and leaves the live tables and the stored contract as they were. Dropping a stored unique index from a table that the open keeps takes a `Removal` of kind `RemoveIndex` with the index's stored name and revision.

A unique index added to a stored table that the open does not clear is an upgrade step this development tag lacks, even on an empty table. Such an open fails, with [`ErrUpgradeBlocked`][errors] when nothing else refuses it.

Before it admits a call, a writable open builds each non-unique index and sums each counter that the build adds or declares under a new revision. This covers each stored table that the build still declares and that the open does not clear. It works in transactions of at most 10,000 rows or 8 MiB of index entries each, and a row whose entries alone pass 8 MiB has them written in a transaction of their own.

One commit publishes the indexes and totals. The same commit drops the non-unique indexes and counters that the build no longer declares on those tables, and their unique indexes that a `Removal` removes. A table that the open clears gets empty indexes and zero totals instead.

An index's or counter's function that fails on a row fails the open with a [`*ContractError`][ContractError] whose finding names that index or counter. So does a counter's total outside int64. Either refusal leaves the live tables as they were. The build needs free disk space for the indexes it writes. Until a writable open has built them, a read-only open answers [`ErrUpgradePending`][errors] for a read through such an index, or of such a counter's total, once the table itself admits the read.

A step that fails with a known outcome leaves the live tables as they were. A crash, or a commit whose outcome is unknown, leaves them as they were or with the upgrade finished: open the store again, which finishes the upgrade or finds it done, and read the stored contract and the pending resets before acting on the outcome.

**A namespace a release retires MUST be dropped only after a whole-file copy into `copies/`,** the copy that [Restore is a host command](#restore-is-a-host-command) describes. A retired durable namespace still holds data unique to the app, so the release that drops it keeps a way back.

**A clearable namespace that the app's own check at open finds undecodable MAY be cleared in that open, before any work starts. A durable namespace is never cleared.** A clearable namespace's data is fetched again or was ruled disposable, so a clear loses nothing, and the clear's reset-journal entry records it. A durable row that does not decode answers [`ErrCorrupt`][errors] on read, the daily verify reports it, and the operator runs `store repair` or restores.

**A healthy store clears a group of clearable tables online, in one write transaction, and a store that will not open takes `store reset --part product`.** No offline command clears one group, so the operator's tools stay the ones in the command table.

API: the current release has no online clear of a group, no verify and no clear at open. The check at open runs in a hook registered with [`Live.OnOpen`][Live.OnOpen]. The hook runs at every open before any call is admitted. It calls `Verify` over the clearable tables once a later development tag adds it. Which namespaces an export carries is [Export](#export)'s rule, and what a restore from an older build clears is [What a restore selects](#what-a-restore-selects)'s.

The accounts file's format handling is the security standard's ([rule 8.8][std-archives]), not this guide's.

## When a file will not open

**An app MUST NOT move a store file aside or replace it with an empty one.** A moved-aside file looks to the person like data loss, and it hides the damage that a restore or a repair would fix. bbolt's own `compact` command follows the same rule and leaves the original file untouched ([bbolt CLI][bbolt-cli]).

**An open failure MUST put the app in its recovery state, with `/healthz` and `/metrics` still up.** The accounts file and the product file fail differently, as [security standard rules 12.2 and 12.3][std-outages] say, and `/healthz` reports a fixed reason ([rule 10.6][std-logging]). Boot never fails on a store that will not open.

**Opening a store MUST never create it.** Only three paths create a fresh file: first start creates the accounts store that holds access's setup token, first setup creates the product file with its setup mark, the installation's lifecycle record, and then commits the first owner in the accounts store, so a stop between the two leaves a marked product file beside accounts with no user, which is the accounts setup and resumes setup, and `store reset --part <name>` creates that part, except that `store reset --part product` leaves no product file when setup never completed (the reset row below).

**Only a data folder with no product file, and no accounts store or one that holds no user, is a first start, and it runs behind the setup token of [security standard rule 5.3][std-https]. Every other state MUST put the app in its recovery state, naming the host command that resolves it, apart from the accounts setup below.** access reads an accounts store with no user as one that needs setup ([rule 12.2][std-outages]), and that store holds the setup token, so a restart between printing the token and finishing setup is still a first start. A product file that will not open, or that opens without a setup mark, beside accounts with no user, a product file that is missing or empty beside accounts that hold a user, and an accounts file that is missing, empty or will not open beside a product file are each recovery states, never setup. A lost file then never turns into an empty installation that a neighbour could claim. **An accounts store with no user beside a product file that holds its setup mark MUST be the accounts setup,** behind the same token, and the product data stays. It resumes a first setup stopped before the first owner committed, or follows `store reset --part accounts`, the one way rule 12.2 lets an initialized installation return to first setup. The reset also returns the export settings of [Export](#export) to their defaults, which the command prints and the app's docs name, and the accounts setup records the installed producer ID for the default schedule as Set up fresh does. The decision is the `lifecycle` package's, `github.com/cplieger/bolttable/v2/lifecycle`, which reads the setup mark. That package is planned and not released yet. The app's tests fail each file alone and both together, restart between the token and setup, and check setup, sign-in, the healthy routes, the ops listener and the recovery page each time.

API: [`Open`][Open] never creates a file. A missing data file answers a [`*FileError`][FileError] matching `fs.ErrNotExist`. An empty one answers [`ErrInvalidFile`][errors], which leaves the file as it found it. The opens themselves tell the app which files are missing or empty. [`Create`][Create] makes a new store and refuses a path that exists, so only the three paths above that create a file call it. [`OutageClass`][OutageClass] names the error's class (`newer`, `upgrade_blocked`, `damaged`, `format`, `unwritable` or `unreadable`) for the recovery state and `/healthz`. It reports [`ErrLocked`][errors] as no outage, because another process holds the file.

**The app MUST exit only when a commit's outcome is unknown,** so the restart policy reopens the file and the app reads what it actually wrote. Every other store failure keeps the process up. A process that cannot know what it committed must not keep serving from memory.

API: [`ErrCommit`][errors] means nothing of the commit is visible, so the app keeps running. [`ErrCommitUnknown`][errors] means the commit may have landed, and it is the one store error an app exits on, as [`WriteOutcome`][WriteOutcome] says. Its open is fenced, and every later write on it answers [`ErrWriteFenced`][errors] until the file is reopened. Before it exits, the app answers the failed call as an outcome it cannot confirm, never as a refusal, so a client checks the result before it sends a create again. The exit is a function the app's tests replace, so a test that sets `AfterMeta` in [`bolttabletest.Faults`][Faults] sees it called and the test binary keeps running. **The deployment's restart policy MUST restart with no retry limit,** such as Docker's `unless-stopped` or `always` with the [backoff Docker documents][docker-restart], because a capped policy leaves the app down for good after its last retry.

A fence can also follow a known failure. A commit that a memory fault or a panic ended inside the engine answers [`ErrCommit`][errors] and fences the open, and so does an engine rollback that panicked. Nothing of that commit is visible, so the app need not exit: when a later write answers [`ErrWriteFenced`][errors], it reopens the store with `Live.Reopen`, or restarts, before it writes again.

## Effects after commit

**A side effect of a write MUST run only after the write commits.** An effect that runs inside the transaction can act on a write that then rolls back.

**An effect that must happen at least once MUST be recorded as a row in the same transaction, and a later pass MUST carry it out and record its outcome.** A process can stop between the commit and the effect, and only a committed row survives that. This is the [transactional outbox][outbox]. The pass carries the effect out idempotently, because it may run again after a restart. An external write, such as a call that changes state at an upstream, follows the API layer guide's rule for its intent and outcome ([app API layer][api-guide]). The row that refuses a person's second press of such a write while its outcome is unresolved lives in a durable namespace, and on the store's first open the app turns a row left `pending` into `unknown` before it serves a press, as the [callgate guide][callgate-acts]'s rule 8 says.

**A commit callback MAY carry out an effect that a restart is allowed to drop,** because the state it acts on is read again: waking the live stream, signalling a waiter, publishing prepared components.

API: [`Tx.AfterCommit`][Tx.AfterCommit] runs a function once after its transaction's commit is durable, never after a failed run or a commit that failed or whose outcome is unknown. A transaction that wrote nothing also runs it. `Options.OnCommit` receives each committed change ([`Options`][Options]). Both run in commit order. `OnCommit` must be short and must not block, as its doc says, and both run under its delivery context, so a write or a waiting call of the same handle from either answers [`ErrReentrant`][errors].

## What to store

**A store MUST hold only what the UI shows and the installation records the app needs that no screen shows, such as the setup mark, access's sealing generations and the replay keys of keyed starts, which are durable. Data unique to the app MUST be durable, unless its owner has ruled it disposable, as [Namespace kinds](#namespace-kinds) allows, with that ruling written beside the declaration. Upstream state the app polls MUST live in a namespace declared clearable for that reason. State the process can answer again MUST stay in memory, on the unlogged source of the [changefeed guide](changefeed.md#state-the-process-holds), and MUST NOT be written to the store only to give it a revision.** Each kind of data then gets the guarantees its loss would need and no more: a clear refetches polled state, and a restart recomputes process state, so neither costs a migration.

**Each table's worth MUST be stated before its guarantees are chosen:** whether it is unique to the app, rebuilt from an upstream, or the running process's own. The answer picks the namespace kind, whether the table is in an export, and whether the live stream carries it with a revision. [Google's SRE book][sre] puts it as "replication and redundancy are not recoverability": only data stated as unique gets the guarantees that let it be recovered.

**History an app shows on a statistics page MUST be a durable namespace, or a clearable one its owner ruled disposable, with stated bounds, read from the store, never from `/metrics`.** A metrics series belongs to the operator and lives under the operator's retention, while the product's history is product data. The bound is a row count or an age, stated next to the table.

API: [`DefineCounter`][DefineCounter] keeps a row total, which the insert transaction reads with [`Counter.Total`][Counter.Total] on `tx.Read()`, so the transaction that adds a row also deletes the oldest rows past the bound.

## Facts for conditions

**A store package MUST report plain facts, and the app MUST derive each condition from those facts in one line of its conditions code.** The facts are the open failure's class; for a size ceiling or an attention state the app tracks, whether it is full or not, since when, the bytes used and the maximum; and for [exports](#export), the newest export's time and outcome, whether a scheduled period passed with no export passing, whether the schedule records a producer ID and whether it differs from the installed one, whether a configured export folder is missing or has lost its marker, and whether the folder's custody is wider than the export writes it or cannot be shown, each with the folder path, which only the owner's remediation shows and no condition carries ([security standard rule 8.10][std-archives]). A failed or missed scheduled export then raises a condition until a later export passes. A schedule whose recorded producer ID differs from the installed one skips each scheduled run. Each skip raises a condition until the owner turns the schedule off, or turns it on and a later export passes. A widened folder raises one until it is narrowed. The app owns the words of its own alerts, and the store package imports no health package.

API: [`OutageClass`][OutageClass] for the open's class. The current release has no size ceiling or attention package, and no export facts.

## Regular validation

**An app whose product file holds a durable namespace SHOULD verify that file once a day, on one serialized loop of its own, with no setting for the cadence.** Damage found while the host's copies still hold a good file can be put right by a restore, and damage found later may outlive every good copy. [Google's SRE book][sre] calls for "a system of out-of-band checks and balances" within an application's datastores, and reports that Gmail's validators run daily. An app whose namespaces are all clearable has nothing to verify, since a clear rebuilds or discards them.

**The scheduled verify MUST only report, as [security standard rule 8.5][std-archives] says of verify, and MUST NOT repair on its own.** A repair is the host command `store repair` of [Restore is a host command](#restore-is-a-host-command), run by the operator after reading what the verify found. Only the verify at open may clear a namespace, and only a clearable one, as [Namespace kinds](#namespace-kinds) says.

**A verify that finds a mismatch MUST raise a store-drift condition, and only a later complete scan with no mismatch MUST clear it.** The condition is derived in the app's conditions code as [Facts for conditions](#facts-for-conditions) says. Its facts are each mismatch's table, index or counter and its counts, and what a condition may carry is [security standard rule 10.2][std-logging]'s. A scan that fails or is cut short leaves the condition as it was. The daily verify runs on the store's live handle, and one verify or export runs at a time, in the one maintenance slot of [rule 8.5][std-archives]. The scope that serializes them is the [jobs guide](jobs.md#store-maintenance-jobs)'s.

API: none in the current release. `Verify` arrives in a later development tag. An app with a job executor registers the ready-made verify kind of the [jobs guide](jobs.md#store-maintenance-jobs) once go/jobs has a tag, and that kind also serializes the verify with the export.

## Scope limits

The current release states these limits, and an app design MUST NOT depend on what they exclude.

- **The file does not shrink.** bbolt never shrinks a file in place ([bbolt README][bbolt]), so deleted pages become reusable and the file keeps its size. The current release has no compaction, which arrives in a later development tag. A design that deletes most of its rows does not count on getting the space back.
- **One process writes a file.** bbolt holds an exclusive lock on the file ([bbolt README][bbolt]), and [`Open`][Open] answers [`ErrLocked`][errors] while another process holds it. A host command uses the same lock ([`LockPath`][LockPath]).
- **The lock needs a local filesystem.** [`LockPath`][LockPath] takes a `flock(2)` lease, and its doc limits the lease to a local filesystem. NFS and CIFS emulate `flock` with per-process byte-range locks ([flock(2)][flock]), so the lease's guarantees do not hold there. SQLite reports the same failure on network filesystems ([How to corrupt an SQLite database][sqlite-corrupt]).
- **Read transactions stay short.** bbolt warns against long read transactions ([bbolt README][bbolt]), so a long read is paged and network calls run outside every transaction.

## Export and restore

### Restore is a host command

**Every app MUST carry out restore, rollback and reset of every store file through the host commands below, and MUST NOT offer any of them from the browser or the API, apart from the restore of [Restore at first setup](#restore-at-first-setup).** Replacing the product file is [security standard rule 8.6][std-archives] and installing or resetting accounts data is [rule 8.7][std-archives]. One set of commands then serves both files in every app. A restore that races a live writer cannot be shown correct, which [Google's SRE book][sre] warns of for mixed transactional and non-transactional restores.

**The app's binary MUST offer these store commands, and their names and exit codes are an API that changes only with a breaking release:**

| Command | What it does |
| --- | --- |
| `store restore <archive> [--part <name>]...` | Installs the selected parts of an export, every part by default, as one group behind one marker |
| `store check-archive <archive>` | Checks an export as a restore of every part would, and installs nothing |
| `store restore --from-copy <generation> [--part <name>]...` or `store restore --from-copy --part <name>...` | Rolls back to the copies the named generation took, or to each named part's newest copy whose stored digests match the build, through the same checks, hooks and publication. `--from-copy` with neither a generation nor a `--part` is a usage error |
| `store reset --part <name>`, repeatable like `store restore`'s `--part` | Installs an empty file of the build's schema for each named part, through its install hooks. The parts are named for the files, `product` and `accounts`. `store reset --part product` first opens the accounts part read-only under its held lease and asks access/store whether it holds a user; when the accounts store is present but will not open, it refuses with exit 1 before any copy or change and names the accounts recovery to run first, because it cannot tell which of the two states below it is in. It then takes its pre-install copy. When the accounts store holds a user, the new product file carries the mark, written by the install hook of bolttable `/v2`'s planned `lifecycle` package (which keeps the live producer ID when the old file's mark reads), never by the reset itself, and the next start serves; when it holds none, or no accounts file exists, the reset leaves no product file, so the next start is a first start, with [Restore at first setup](#restore-at-first-setup) offered as on any first start. The command prints which case it took. In the first case the new product file becomes visible to a later start only with its mark: the install publishes it after the hook writes the mark, or unwinds on a hook error, and the pre-install copy lets a failed command run again |
| `store check` | Verifies the closed store and reports, changing nothing |
| `store repair` | Rebuilds index entries and counters on the closed store. With `--delete-unparsable <table>`, it first deletes that table's rows whose key does not parse |
| `store rotate-key` | Rotates the sealing key and re-seals every part, as the sealing library defines the verb, in an app whose owner rotates the key file. It keeps the old key, so a `store restore --from-copy <generation>` of a copy sealed under it still opens; retiring the old key is a separate, later verb of the sealing library, which refuses until [rule 7.5][std-secrets]'s conditions hold |
| `store export <folder>` | Writes an export into the folder with the app stopped, the lossless capture for a move to another host |

| Exit code | Meaning |
| --- | --- |
| 0 | Done |
| 1 | Refused, with its cause, such as no copy that matches the build or a schema that does not match |
| 2 | Usage error |
| 3 | Locked by the running app or another command |
| 4 | The archive or the store failed its checks, a restore hook's refusal included, as did a failed copy, staged file or marker |
| 5 | Did not finish: an I/O failure or a signal stopped the command before the install marker. It prints its error, and [Publishing a restore](#publishing-a-restore) says what it left and which command finishes or removes it |

`store rotate-key` answers the sealing library's own exit codes, which are that library's API and not this table's.

**Every command MUST take each part's lock once, open each part through that lock, and refuse while the app or another command holds it.** A command that takes a lock and then opens the same path under a second lock contends with itself. Each is an offline command on a closed file, the shape bbolt's own `check` and `compact` have ([bbolt CLI][bbolt-cli]). A clean `store check` judges only the live store: the archive check of [security standard rule 8.5][std-archives], which installs nothing, is `store check-archive`.

**Before it installs anything, `store restore` MUST print the export's name, time, producing build and parts.** The operator then sees which export is about to replace the live files, and an export from another installation or build is caught before it serves.

**`store export <folder>` MUST run the same export as [Export](#export) under the offline lock, record the producing build and schema in the export, and a restore whose schema the running build cannot open, a newer format or a durable namespace with no migration, MUST refuse naming a build that can open it.** The app is stopped, so no write lands after the capture, which is what makes it lossless for a move.

**Before an install, a restore or a reset MUST copy each part it replaces into that part's `copies/` folder, under one generation shared by the whole group, and MUST write each copy anew, never as a hard link.** The newest generations are kept to a count, and `store restore --from-copy <generation>` or `store restore --from-copy --part <name>...` is the rollback. A hook then never writes through to a kept file. These copies are the command's rollback, not a backup ([What the app does not do](#what-the-app-does-not-do)).

API: no bolttable package ships these commands in the current release, and they arrive in a later development tag. The current release has their primitives. [`LockPath`][LockPath] takes the lock, and `Options.Lock` ([`Options`][Options]) opens each part under it. The [`Lock`][Lock] methods `WorkFile`, `TakeCopy`, `MarkInstall`, `Install`, `ClearInstall` and `PruneCopies` stage files, take copies and keep the install marker. [`Copies`][Copies] lists the copies, and [`DeleteUnparsableRows`][DeleteUnparsableRows] serves `store repair --delete-unparsable`. The current release has no verify for `check` or `repair`. [`OpenReadOnly`][OpenReadOnly] takes no lease, so `check` can open a part read-only while the command holds its lock. The rotation itself is the sealing library's ([`KeyFile.Rotate`][sealed-rotate] and [`KeyFile.Retire`][sealed-retire]), and key file handling is [security standard rule 7.5][std-secrets].

### What a restore selects

**A restore MUST choose its staged files by what it selects, as this table says,** and run every hook on the final staged files. Restoring by part follows [Google's SRE book][sre]: recovery must handle different subsets of the data.

**An export from an older build MUST restore under that build's format rules, as an open of an old file would: a clearable namespace whose format changed comes back cleared, and the restore MUST name each namespace it cleared.** The operator then knows which data the app fetches again.

| Restore selected | What is staged and what the app serves after |
| --- | --- |
| Accounts alone | The archive's accounts, under security standard rules [8.7][std-archives] and [3.13][std-keys], re-sealed where needed. The live product file is kept unless it holds trust the restore invalidates, in which case it is staged too. A damaged live accounts file need not open for a checked replacement to install |
| Product alone | The archive's product file, and a staged copy of the current accounts where the accounts store holds machine trust, with the accounts trust reset run on that copy. Current users and security settings are kept. If a trust store that must change cannot be staged, the restore refuses before publication |
| Both | Both archive parts, with the hooks run on the final staged files, so a later accounts replacement never undoes an earlier trust reset |
| `--from-copy` | The copies the named generation took, or each named part's newest copy whose stored digests match the build. `--from-copy` with neither is a usage error. No match leaves the live files as they were. A match takes the same checks, hooks, re-seal and publication. These copies are not folder snapshots of the data folder |
| A missing or unreadable key | An export carries its secrets in clear, so the restore needs no old key. A live key file that will not open, or a value that will not seal under it, stops the restore before publication. The next start sees the old installation and its existing key outage, [rule 12.6][std-outages] for TOTP |

### The restore hook

**Each part MUST have a restore hook, and the restore MUST run it in the staged file's first write transaction, on an independent writable copy, before the marker is written, whether or not the current file opens.** A hook that fails then leaves the live files untouched, and a restore that would serve wrong state is found before the app starts on it. Before the hooks, the restore verifies each staged file, reports the drift the part declares permitted, and refuses any other drift. Installing accounts data follows [security standard rule 8.7][std-archives].

**The restore MUST bound the export and verify and stage the same bytes, refusing every entry [security standard rule 8.3][std-archives] lists, before it stages anything, and every check MUST finish before the marker is written.** No key covers an export, so rule 8.3 accepts only an export whose provenance the restore can show: one held continuously in trusted host custody, one retrieved from the owner's authenticated backup repository, or one whose digest matches a digest received independently through a trusted channel. The same rule refuses installation unless every secret the export carries decodes and every staged store opens. The checks are the command's own, and each hook's own, such as the accounts hook reading every TOTP value. An export carries each secret in clear, so the hook receives one sealer, the live one, and seals each value into a fresh staged file before that file's first write, never in place. A value the namespace's codec cannot read refuses the restore, naming its namespace and field, and the restore never generates a replacement for a missing live key. The operator notices are [rules 8.7 and 8.9][std-archives].

**Before it publishes restored accounts, the restore MUST install no session, pending flow or trusted device, MUST drop pending server-side state, MUST discard every setup token, invitation, temporary password, pending link and other one-time admission or reset grant, and MUST draw fresh sealing generations for trusted devices, OIDC flows and pending links, as [security standard rule 8.7][std-archives] says of both ways of installing accounts.** A grant spent after the export was taken then cannot be spent again, and a holder who still needs one is issued a fresh grant. Passwords, TOTP secrets, recovery codes, passkeys and API keys stay as the export holds them. access offers no restore hook for these steps yet, as rule 8.7 says, so the app's restore runs them itself.

**A restore MUST NOT install host authority from an export ([security standard rule 8.5][std-archives]).** Wherever the live accounts store holds them, the staged accounts keep the live trusted-proxy set, the export schedule, the export folder with its destination identifier, the retention count and the record of published exports, whatever the export carries. Where there are no live values, at first setup or after the accounts store is lost, the restored trusted-proxy set stays inactive and the schedule stays off until the owner confirms each within a recent full sign-in at the HTTPS port, and the owner's confirm of the schedule reads or writes the folder's marker as a first save does. An older export can name a proxy the owner removed since, whose address another container may hold now, or a schedule and a share the owner turned off.

**For each part a person can restore, the app MUST list every store the restore affects, including any store holding trust the restore invalidates.** The restore stages each trust reset ([security standard rule 3.13][std-keys]) and publishes the affected files as one group, as [Publishing a restore](#publishing-a-restore) says. Unique IDs follow [rule 6.10][std-recovery], which names access's own gap: access's user and key IDs are sequences its store issues, so an accounts restore can issue again an ID issued after the backup, and the app keeps no ID record of its own to cover it.

**An app whose own IDs are quoted outside its file and must never repeat SHOULD draw them at random and check them unique at insert,** for the reason rule 6.10 gives for user and key IDs: a restore rolls a sequence back together with the file. API: [`Table.NextID`][Table.NextID] is a sequence, so it suits only IDs that never leave the file.

**The app's tests SHOULD export each part, restore it into a fresh file through the app's own restore hook under a live key file other than the exporting one, open that file with the app's schema and read it back.** [Google's SRE book][sre] holds that only a full end-to-end recovery test proves the data can be recovered, and that such tests should be automated. API: none in the current release beyond [`Open`][Open] and the app's own reads.

### Restore at first setup

**At first start the app MAY restore an export from the default export folder, `exports` under the data directory (`DATA_DIR`, `/data`), authorized by the setup token of [security standard rule 5.3][std-https].** The setup token is host-proven, and with no product store open there is no writer, job or stream to drain. The restore reads exports from that folder only, takes one by its listed name, and refuses an upload or a path the browser supplies, and the setup screen tells the owner to mount or copy the export there, because the folder setting lives in the accounts store, which holds no settings before setup. **The setup screen MUST check the setup token before it lists any export, MUST show the export's name, time, parts and SHA-256 digest before the owner confirms, and the confirmation MUST carry that digest and the mode the owner chose, the full restore or Product settings only ([security standard rule 8.7][std-archives]).** The engine runs only that mode, and refuses with nothing installed when the bytes it reads under the lock hash to another digest, so a file changed after the owner looked is never the one installed. The screen and the app's documentation tell the owner to place in that folder only an export from their own backup, and to compare its digest with a record they kept apart when they have one, the provenance [rule 8.3][std-archives] accepts. **The setup screen MUST list an export as restorable only while custody holds: the default folder raises no custody condition of [rule 8.10][std-archives], is 0700 and is owned by the app's OS user, and the export is a regular file owned by that user that no group or other may write, checked on the opened handle ([security standard rule 8.7][std-archives]).** Exports are still written into a loose folder, with a condition, so a user who can write that folder could plant an edited export with an added admin, and an owner rebuilding after a disk loss would install it with their own token. Any other export is listed as "restore with the host command", where the operator vouches for the file. The same custody check gates the Product settings only import, which reads the same file: product settings carry destinations and their secrets, so a planted file could point the new installation's upstreams elsewhere. The listing only informs, and the restore and the import check custody again on the handle they read.

**The first-setup restore MUST open the accounts store only to check the setup token, MUST open no product store, and MUST run the same engine, checks, hooks and publication as `store restore`.** The app closes the accounts store before the engine takes each part's lock, which the engine's lock would otherwise wait on, and opens the restored files once the install is published. Its install replaces the accounts file that holds the token, so the token goes with it, and a competing setup then meets a store with users and is refused. One restore runs at a time. Under each part's lock, before it stages anything, the engine re-checks that the accounts store still holds no user and that the token it checked is still the live one, and refuses with nothing installed otherwise, so a setup that committed first wins. Accounts come back, every session and device ends and every one-time grant is discarded, as [security standard rule 8.7][std-archives] requires of any accounts install and [The restore hook](#the-restore-hook) says. That rule allows two host-proven ways to install accounts, the offline host command and this restore, which the setup token authorizes because only a host command prints it. Each secret is sealed under the new installation's key file, as [The restore hook](#the-restore-hook) says.

**After first setup, a restore MUST stay the host command.** A running app has a store open, and the reasons of [Restore is a host command](#restore-is-a-host-command) apply again.

First setup also offers a fresh install and a Product settings only import, which reads the settings document out of an export without installing it, as the [settings guide](settings.md#import-and-export-of-the-document) says. API: none in the current release.

### Publishing a restore

A bbolt transaction covers one file, and [`rename(2)`][rename] replaces one name atomically only within one filesystem. No call publishes two staged files over two live names at once, so a group of files is published behind the marker of [security standard rule 8.6][std-archives]. A file's own `fsync` does not make its directory entry durable, which needs an `fsync` of the directory too ([`fsync(2)`][fsync]).

**A restore MUST publish in this order, and MUST stop at any step that fails:**

1. Under each part's lock, finish every hook on staged files kept on each destination's filesystem, then sync the staged files and their names.
2. Write the marker, recording the operation, the affected paths and their expected digests, and sync the marker and its directory, before the first rename.
3. Rename each staged file over its live path, and sync every directory a rename changed.
4. Check the installed set, remove the marker, sync its directory, and only then report success.

**While a marker is present, incomplete or unreadable, the app's startup MUST refuse to serve, and running the command again MUST resume the install or abandon it, matching the recorded files.** A mismatch the marker does not explain keeps the app in recovery. The command's tests stop it at each step in both rename orders and check the next start against this table, in which "old" means the state before the command, an existing outage included, and "blocked" means no sign-in, product request, job or stream uses the stores:

| Last step reached | What the next start sees and serves |
| --- | --- |
| Archive check, copy selection, staging or a staged verify | Both live files are old. Unfinished private work may be discarded. The old installation serves as its health allows |
| A trust reset or re-seal, in either order | A crash before, during or after either staged commit still leaves both live files old. A value that will not open, or a staged commit whose outcome is unknown, abandons the preparation |
| The marker written, before its directory sync | No rename has started. An absent marker serves the old state. A marker present, incomplete or unreadable is blocked |
| The marker durable, before any rename | Both files are old. Blocked, and the command can resume |
| The accounts file renamed first | New accounts and the old product file may be visible, and before the directory sync the name may recover either file. Blocked by the marker |
| The product file renamed first | The new product file and the old accounts, old machine trust included, may be visible. Blocked by the marker |
| The last rename issued, before every changed directory is synced | Either live name may still need recovery. Blocked, even if both files open |
| Every install durable, during the marker's removal | Both files are new. A marker that returns after a power loss is blocked until the command confirms completion. With the marker gone, the complete set serves |

API: the store commands arrive in a later development tag, and the current release has their primitives for one part. [`Lock.MarkInstall`][Lock.MarkInstall] syncs `work/` and then writes the part's install mark. [`Lock.Install`][Lock.Install] renames a staged file from `work/` over the live path and syncs the parent. [`Lock.ClearInstall`][Lock.ClearInstall] syncs the parent, removes the mark and syncs the private directory. While a mark stands, every [`Open`][Open] and [`Create`][Create] of the path refuses with a [`*FileError`][FileError] whose check is `FileInstall`, and [`Lock.InstallMark`][Lock.InstallMark] reads the mark's record.

### Export

**Every app on bolttable MUST offer an Export button in its Settings and a scheduled export, and both MUST run the same export into the export folder.** The owner then has a dated copy of the store every day without doing anything, and a copy on demand before a risky change. Neither offers a browser download: the export is a file in the folder, where the owner's own tools pick it up.

**The Export button MUST be a person-only row, as [security standard rule 8.4][std-archives] says: an owner within a recent full sign-in (rule 4.2) over HTTPS, and a key refused before admission, as [rule 4.3][std-who] says of person-only rows.** Pressing it decrypts every secret into the export. access's TOTP-only step-up still refreshes a session's sign-in time without the password, so access's recent-sign-in check cannot yet tell it from a full sign-in, a gap rule 4.2 names as access's own. The row takes no request body, starts the export through the app's executor kind as the [jobs guide](jobs.md#store-maintenance-jobs) says, or on the serialized loop that runs its daily verify in an app with no executor, and never writes the export inside its own request. Without an executor it answers `202` with no body and no job record, and the outcome lands in the store status's newest export and in the failed-export condition. A repeat leaves one more dated export and moves the retention window by one, an effect the newest-N rule already accepts, so the row is unkeyed ([app jobs guide][app-jobs] rule 3.4). A repeat in the same second meets the first one's name, fails and prunes nothing.

**The schedule, the export folder and the retention count MUST be changed only by a person, each change logged in the same transaction as [rule 10.4][std-logging] says.** They decide where every secret leaves the store decrypted, so they are security settings, and the [settings guide](settings.md#where-each-setting-is-stored) says which store holds them and why a restore of the product file and Product settings only never carry them. A scheduled export runs with no one present, so the authorization that set it up is its gate. The [settings guide](settings.md#what-is-a-setting) marks these settings person-only. The timer reads the current settings on every run and takes no destination from any caller. **The schedule setting MUST hold the producer ID recorded when it was turned on, and the schedule MUST run only while that ID matches the installed one.** Turning the schedule on records the installed ID in the same accounts transaction as its log entry, and turning it off clears it, so a schedule with no recorded ID is plainly off. No restore of the product part rewrites the recorded ID, and a restore keeps the live schedule with its recorded ID, as [The restore hook](#the-restore-hook) says. **Where the live accounts store holds no schedule, at first setup or after the accounts store is lost, a restore MUST install the schedule held off, whatever the export carries.** A held-off schedule has no recorded ID, so the setting reads off on the screen and raises no condition. A restore that draws a fresh producer ID, as the producer-ID rule under [Export](#export) says, can leave a recorded ID that differs from the installed one. That setting also reads off, and each scheduled run it skips raises the export condition of [Facts for conditions](#facts-for-conditions) until the owner turns it off, or turns it on and a later export passes. **Set up fresh MUST record the new producer ID as the schedule's enablement when it writes the setup mark, so the default schedule runs. Product settings only MUST record none, so the schedule stays off there until the owner turns it on.** The default schedule is daily at 03:00 local time. The app schedules go/jobs' export kind on go/scheduler's [`Daily`][sched-Daily] cadence, which is never jittered, and as trigger-only while the schedule records no producer ID. A time that a spring daylight-saving change skips runs at the first instant after it, and a time that an autumn change repeats runs once, at the first.

**An empty export folder setting MUST mean the folder `exports` under the data directory (`DATA_DIR`, `/data`), which the export creates mode 0700 ([security standard rule 7.11][std-secrets]). The export MUST NOT create a configured folder. Saving one MUST pass the custody check below and write a marker file, `.<app>-exports`, into it, and a run that finds the folder missing, or a marker that does not hold the destination identifier the setting recorded, MUST refuse before anything is written or pruned and raise a standing condition saying that the export folder is unavailable ([security standard rule 8.10][std-archives]).** The marker names a destination, not an installation: the first save writes a random destination identifier, a save that finds a marker keeps it, and the folder setting records that identifier. Two installations sharing one folder then share its marker without overwriting each other's, and the record of published exports keeps each from pruning the other's exports. A configured folder is often a mounted volume. Docker's `--volume` flag and Compose's bind mounts create a missing host source path as an empty directory ([Docker bind mounts][docker-bind], [Compose specification][compose-volumes]), so after a reboot that left the volume unmounted the configured folder exists on the host's own disk, and exports would land there while the owner believes the volume holds them. Only a file the volume itself holds tells the two apart: a mount-point test cannot, since a bind mount is a mount point in the container either way. Saving the folder again keeps the marker it finds, or writes one where none is.

**The export MUST check the folder's custody through the opened directory when the folder setting is saved and on every run, and the save MUST carry the check's result and any condition in its answer ([security standard rule 8.10][std-archives]).** A folder that resolves by real path to one holding a store, the key file, the socket directory or the local root key, that lies inside a root a product feature serves, browses or lets a job read or write ([rule 4.10][std-who]), or that holds such a root, refuses: a save names the cause, and a run writes and prunes nothing. A folder or file wider than the export writes it (0700 and 0600), or one whose custody cannot be shown, is written and reported as a store fact, which [Facts for conditions](#facts-for-conditions) turns into a condition naming the export-folder setting and what an export holds in clear, never the path, which only the owner's remediation shows. The owner's own setup decides the modes, and the condition makes sure the owner knows, so wider modes warn rather than refuse, as rule 8.10 says; [rule 7.11][std-secrets] leaves an export folder the app cannot hold at its modes to rule 8.10.

**Each export MUST be named `<app>-YYYYMMDDTHHMMSSZ.tar`, its UTC time to the second in ISO 8601 basic format, and published without replacement.** The name sorts by time and holds no colon. A name that already exists is a retryable error, and no export ever overwrites a file or prunes on a clash.

**The export MUST write a temporary file in the folder, run the archive check on it, and publish only an export that passed, syncing the file and the folder.** It refuses to start when the folder's free space is below the export's declared size, raising the failed-export condition ([security standard rule 8.5][std-archives]). A failed export then never takes a name, and retention never counts it. **The archive check MUST parse the manifest as this app's export, find every required part present with its hash matching the manifest, open its stores staged, and dry-run the restore decoder, which decodes every namespace that carries secrets through its codec ([security standard rule 8.5][std-archives]).** An export that passed it is restorable. It is distinct from verify, which checks the live store and only reports.

**Retention MUST keep the newest N exports, 7 by default and never fewer than 1, plus the newest export from any earlier build, counting only exports in the installation's record of published exports whose file still holds the recorded bytes ([security standard rule 8.5][std-archives]).** The last state before an upgrade then survives the rotation until a newer build's exports replace it. The record lives in the accounts store beside the export settings and lists each published export by name, SHA-256 digest and the file's identity: its device, inode, size and change time, read on the opened handle once publication completes, since linking or unlinking a name changes the change time. A file whose identity, read the same way, still matches counts without being hashed again. A file whose identity changed is hashed, and counts with its new identity recorded when its bytes match the digest, or is neither counted nor deleted when they differ. Writing a file, or changing its owner, mode or links, sets its change time ([inode(7)][inode]), so changed bytes always change the identity, and a restore still hashes every byte it reads, whatever the record says. Pruning runs only after a new export passed, was published and synced, never after a failure. It deletes only a regular file whose name matches the exact export pattern and that is a recorded export still holding its recorded bytes, and it skips a run in which it cannot read the record or a file. A file the record does not list, temporary files included, is never counted or deleted, so two installations sharing one folder never prune each other's exports, and a planted file can neither evict a real export nor be deleted as one. Every deletion path, prune and any delete row the app offers, MUST keep the newest restorable export.

**Every restore that installs the product part MUST keep the live installation's producer ID in the staged setup mark, and MUST draw a fresh one only when there is no live setup mark: the restore at first setup, or a product file that is lost or will not open.** A restore of last night's export on the same host then keeps its schedule running, and the producer ID an export's manifest names is never taken from an export ([security standard rule 8.5][std-archives]). An export carries the setup mark whole, since its manifest already names the producer.

The button, the schedule, the prune and the daily verify run one at a time, on the one maintenance slot of the [jobs guide](jobs.md#store-maintenance-jobs).

**Every export MUST be logical: a fresh store file written from the live rows of the exported namespaces only, never a copy of the file's pages.** Freed pages and deleted rows then cannot leave with it. The export waits until no write transaction is open on either file, taking each file's writer serialization in a fixed order, begins one read transaction on each, then releases the writers; both read transactions stay open until both parts are copied, so both parts describe one instant. bbolt documents a hot backup that does not block other reads and writes ([bbolt README][bbolt]), and a logical copy keeps that property while it copies only what the export carries.

**By default an export MUST carry every durable namespace, the settings and the accounts, and leave out every clearable namespace. Each app MAY choose its exported namespaces, a clearable one included.** The contract is that a fresh install restored from the export works, and anything left out syncs back or refills itself.

**Every secret-bearing namespace MUST go through a versioned logical codec in its owner's export and restore hooks, and the export carries each secret decrypted.** A new installation then restores with no key file of the old one and seals each value under its own, while the live store keeps its per-field sealing. A missing codec, or a required value the codec cannot read, fails the whole export and keeps the last checked one. No export carries the key file or the local root key. The accounts namespace's codec is access's.

**The app MUST NOT encrypt its exports.** The export folder is local recovery staging, and a lost disk takes it with the store. The owner's own tools encrypt the folder and copy it off the host with dated history: for example an encrypted disk, an encrypting backup tool run over the folder, or an encrypted share. **The app's documentation MUST list exactly which secrets its exports carry in clear,** such as password hashes, TOTP secrets and upstream credentials, and what the owner does when an export leaks, as [security standard rule 8.9][std-archives] says.

API: none in the current release. The export kind is go/jobs', which has no tag yet. [`scheduler.Daily`][sched-Daily] is in go/scheduler's v3 prereleases.

### What the app does not do

**An app MUST NOT keep any set of archives other than its export folder's.** The `copies/` generations are the host command's rollback, never a backup. A snapshot of the data folder is not the app's backup, and putting such a copy back is not a restore, as [security standard rule 8.6][std-archives] says of a raw copy of files into the data folder.

A settings import is a save, not a restore, and the [settings guide](settings.md#import-and-export-of-the-document) states its rule.

## Reviewer checklist

- [ ] The app has exactly two store files, and security settings live in the accounts store (rule 8.1). No save writes both files, and neither file is encrypted whole.
- [ ] Store-file handling is checked against rule 7.11 on every open, staged files and copies included.
- [ ] One store package opens every transaction, and prefixes are declared in one file. Each table has one owning package that keeps its handle unexported. A test lists every declared table, wherever declared, against the declaration file.
- [ ] Every write goes through one helper with four outcomes: nil, refusal, write fault, corrupt row.
- [ ] Every namespace is durable unless declared clearable, and each clearable one has its reason written beside it. Tables that reference each other clear together. A retired namespace is dropped behind a whole-file copy, and only a clearable namespace is ever cleared at open.
- [ ] No code moves a store file aside or creates an empty one in its place. Only a folder with no product file and no accounts holding a user is a first start, accounts with no user beside a marked product file are the accounts setup, after an interrupted first setup or `store reset --part accounts`, and every other state, a product file with no setup mark and an empty accounts file beside a product file included, is recovery naming its host command, and after the resets that command names, the folder is a first start or the installation serves. `store reset --part product` refuses beside an accounts store that will not open. Only first start, first setup and `store reset --part <name>` create a fresh file. Tests fail each file alone and both together, and restart between the token and setup.
- [ ] An open failure keeps `/healthz` and `/metrics` up and answers as rules 12.2 and 12.3 say. Health output is checked against rule 10.6.
- [ ] The process exits only on an unknown commit, an `ErrCommitUnknown` from `DB.Update` or `DB.Batch`. Every other store failure keeps it up. The failed call is answered as an unconfirmed outcome, the exit is replaceable in tests, and the restart policy has no retry limit.
- [ ] Every side effect runs after commit. An effect that must happen at least once is a row written in the same transaction and carried out idempotently by a later pass. The row of a person's unresolved outside act is durable, and on first open the app turns a `pending` one into `unknown`.
- [ ] Each table's worth is stated: unique and durable, polled from an upstream and clearable, or the process's own and kept in memory.
- [ ] Statistics history is a durable namespace with a stated bound, never read from `/metrics`.
- [ ] Store conditions are derived from plain facts, one line each, in the app's conditions code.
- [ ] A product file with a durable namespace is verified once a day on one serialized loop with no cadence setting, serialized with every verify and export under rule 8.5. A mismatch raises a store-drift condition carrying names and counts only (rule 10.2), a complete clean scan clears it, and the job never repairs.
- [ ] Restore, rollback and reset are host commands only, apart from the restore at first setup, with the names and exit codes 0 to 5 of the two tables above (rules 8.6, 8.7). Each command takes each part's lock once and opens through it, and a restore prints the export's name, time, build and parts first and refuses only a schema the build cannot open, naming a build that can.
- [ ] A restore installs its selected parts as one group, stages files as "What a restore selects" says, and a restore or a reset copies each replaced part into `copies/` under one generation, never by hard link. A restore from an older build names each namespace it cleared.
- [ ] The restore bounds the export and stages the bytes it verified (rule 8.3), verifies each stage, and runs each hook on an independent copy, sealing every value under the live key into a fresh stage, and every check finishes before the marker.
- [ ] Publication follows the four steps of "Publishing a restore", startup refuses to serve over a marker, and the command's tests cover every row of its trace in both rename orders.
- [ ] Each restorable part lists every store it affects and stages the trust resets of rule 3.13.
- [ ] A restore of accounts installs no session, pending flow or trusted device, discards every setup token, invitation, temporary password and pending link, and draws fresh sealing generations (rule 8.7). It keeps the live trusted-proxy set, schedule, folder, retention and record of published exports, and with no live values installs the proxy set inactive and the schedule off until the owner confirms each (rule 8.5).
- [ ] A test exports each part and restores it through the app's restore hook into a fresh file under another live key file, then reads it back.
- [ ] A first-setup restore reads exports from the default export folder only, lists an export as restorable only while folder and file custody hold (otherwise "restore with the host command"), checks the setup token (rule 5.3) before it lists any export, shows the export's SHA-256 digest and binds the confirm to that digest and the chosen mode, refusing bytes that hash otherwise under the lock (rule 8.7), opens the accounts store only to check the setup token, closes it before the engine takes the locks, opens no product store, runs through the same engine one at a time, and its install replaces the token's file.
- [ ] Settings has a person-only Export button (rules 8.4, 4.2 and 4.3: an owner within a recent full sign-in over HTTPS, a key refused before admission) that starts the export through the app's executor kind or its serialized loop (a bodyless `202` without an executor), unkeyed, and a scheduled export runs; both write into the export folder, and nothing downloads.
- [ ] The schedule, the folder and the retention count are person-only security settings in the accounts store, logged under rule 10.4. The schedule runs only while the producer ID recorded when it was turned on matches the installed one. A recorded ID that differs reads off with a condition, and no recorded ID reads off with none. Set up fresh records that ID, Product settings only records none, and `store reset --part accounts` restores the export defaults. A restore of the product part keeps the live producer ID and draws a fresh one only with no live setup mark.
- [ ] An empty folder setting means `exports` under the data directory (`DATA_DIR`, `/data`); saving a configured folder writes its marker and answers the custody check's result, and a missing folder or marker refuses and raises a condition; a folder rule 8.10 rules out, by real path, refuses; wider modes and custody that cannot be shown are reported as store facts, and no condition shows the path.
- [ ] Exports are named `<app>-YYYYMMDDTHHMMSSZ.tar` in UTC, published without replacement after a passing archive check (manifest, required parts and hashes, a staged open and the restore decoder's dry run), and pruned only after a new export passed, to the newest N plus the newest from an earlier build. The accounts store records each published export by name, digest and file identity; retention counts and prune deletes only recorded exports whose file still holds the recorded bytes, a changed identity is hashed, prune skips a run that cannot read the record or a file, and every deletion path keeps the newest restorable export (rule 8.5).
- [ ] Every export is logical, one instant across both files, taken with both writers serialized in a fixed order, carries the durable namespaces, settings and accounts unless the app chose otherwise, and carries secrets decrypted through each namespace's codec, never the key file or the local root key.
- [ ] The app encrypts no export, and its docs list the secrets an export carries in clear and give the leak response of rule 8.9.
- [ ] The app keeps no archive set besides the export folder.

[pkg]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1
[Open]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Open
[OpenReadOnly]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#OpenReadOnly
[Schema]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Schema
[DefineCounter]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DefineCounter
[DB.Update]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DB.Update
[DB.Batch]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DB.Batch
[Tx.AfterCommit]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Tx.AfterCommit
[Table.NextID]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Table.NextID
[inode]: https://man7.org/linux/man-pages/man7/inode.7.html
[rename]: https://man7.org/linux/man-pages/man2/rename.2.html
[fsync]: https://man7.org/linux/man-pages/man2/fsync.2.html
[docker-restart]: https://docs.docker.com/reference/cli/docker/container/run/#restart
[Options]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Options
[LockPath]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#LockPath
[errors]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#pkg-variables
[ContractError]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#ContractError
[Copies]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Copies
[Counter.Total]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Counter.Total
[Create]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Create
[DefineTable]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DefineTable
[DeleteUnparsableRows]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DeleteUnparsableRows
[Faults]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1/bolttabletest#Faults
[FileError]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#FileError
[Live.OnOpen]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Live.OnOpen
[NewLive]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#NewLive
[Lock]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Lock
[Lock.ClearInstall]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Lock.ClearInstall
[Lock.Install]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Lock.Install
[Lock.InstallMark]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Lock.InstallMark
[Lock.MarkInstall]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Lock.MarkInstall
[NamespaceOptions]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#NamespaceOptions
[OutageClass]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#OutageClass
[Schema.Table]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Schema.Table
[Schema.Tables]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Schema.Tables
[TableInfo]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#TableInfo
[TableOptions]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#TableOptions
[WriteOutcome]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#WriteOutcome
[sealed-rotate]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#KeyFile.Rotate
[sealed-retire]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#KeyFile.Retire
[std]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md
[std-keys]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#api-keys-and-scopes
[std-recovery]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#recovery
[std-https]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#https-and-first-setup
[std-who]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#who-may-do-what
[std-secrets]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#secrets
[std-archives]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#exports-backup-and-restore
[std-logging]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#logging-and-what-errors-carry
[std-outages]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#outages-and-store-failure
[access-storage]: https://github.com/cplieger/access/blob/446302f/docs/storage.md
[api-guide]: https://github.com/cplieger/go/blob/dev/httpwire/docs/app-api-layer.md
[callgate-acts]: https://github.com/cplieger/go/blob/dev/callgate/docs/app-upstreams.md#8-a-write-whose-answer-was-lost-is-settled-before-any-resend
[app-jobs]: https://github.com/cplieger/go/blob/dev/scheduler/docs/app-jobs.md#3-starting-work
[sched-Daily]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v3@v3.0.0-dev.11#Daily
[docker-bind]: https://docs.docker.com/engine/storage/bind-mounts/
[compose-volumes]: https://github.com/compose-spec/compose-spec/blob/main/spec.md#volumes
[rfc2119]: https://www.rfc-editor.org/rfc/rfc2119
[sre]: https://sre.google/sre-book/data-integrity/
[outbox]: https://microservices.io/patterns/data/transactional-outbox.html
[fowler-parallel]: https://martinfowler.com/bliki/ParallelChange.html
[bbolt]: https://github.com/etcd-io/bbolt/blob/main/README.md
[bbolt-cli]: https://github.com/etcd-io/bbolt/blob/main/cmd/bbolt/README.md
[sqlite-corrupt]: https://www.sqlite.org/howtocorrupt.html
[flock]: https://man7.org/linux/man-pages/man2/flock.2.html
