# Designing an app's store on bolttable

This guide is for the developers and reviewers of a cplieger app that keeps its state in bolttable files. It settles how many store files an app has, which package writes them, how each namespace behaves when its format changes, what the app does when a file will not open, where side effects run, what is worth storing, how the app checks its file for drift, and how the app exports and restores its data. It is methodology, not API reference: the API reference is [bolttable on pkg.go.dev][pkg].

Three companion guides cover the parts of the product file with rules of their own: [settings](settings.md) for the settings document, [changefeed](changefeed.md) for the live stream, and [jobs](jobs.md) for job records. This guide states what bolttable provides and what an app wires with it. The [app security standard][std] states the rules: each rule number names the provision that governs a topic, and every applicable rule applies as the standard states it. Every requirement of this guide applies beside them.

The words MUST, SHOULD and MAY are used as [RFC 2119][rfc2119] defines them. Each rule names the bolttable API that implements it in the current release, or says that none does yet.

## Files

**An app MUST keep two store files: its product file, holding its product data and its product settings, and the accounts store file of [security standard rule 8.1][std-archives].** Product settings then commit with the rows they change, as the [settings guide](settings.md#where-each-setting-is-stored) requires, and a restore of the product file can never bring back an old security setting. A save is atomic only within one store file, so the app MUST NOT offer one save that writes both files, and the [settings guide](settings.md) says how a page shows both.

**[Security standard rule 7.11][std-secrets] governs which paths the app writes are its own data and which are delivery paths, and what the app's documentation says of each.** Every path of [Files beside a store](files.md) keeps the app's own data, and the export folder of [Export](#export) is a delivery path (rule 8.10).

**The app MUST NOT encrypt either live store file as a whole.** Each secret in it stays sealed per field, as [security standard rule 7.4][std-secrets] governs, and encryption of the disk is the host's.

API: one [`NewLive`][NewLive] handle per file, opened with `Live.Open`, under one [`Schema`][Schema] each, so every open runs the hooks registered with [`Live.OnOpen`][Live.OnOpen]. The accounts store's contract is access's ([Implementing the store][access-storage]).

**A store's data files, staged files and copies, its private directory and its lock file are the app's own data. [Security standard rule 7.11][std-secrets] governs their modes and owners, the check of each opened handle, and how a wider or unproven reach is reported.** A creation mode covers only a new file, and a volume remounted with looser modes is found only by a check of each handle as it opens. The app reports each entry of a writable open's `Report.Reach` (below) as health's shared `data_reach_wide` warning, or as a start log line in an app with no API. It checks every other directory that keeps its own data, the data directory included, with filesafe's `EnsurePrivateDir`, as rule 7.11's API note says, and reports an `ErrModeTooOpen` answer the same way.

API: [`Create`][Create] requests mode 0600 for the data file and reports a wider or unproven access. Every open checks the data file on the handle it opened. It refuses a symlink, a file that is not regular or one another user owns, with a [`*FileError`][FileError]. [`OpenReadOnly`][OpenReadOnly], which opens a file for reading under its shared engine lock, a copy included, checks its file the same way. The private directory, `work/` and `copies/` are refused when one is a symlink, not a directory or owned by another user. They are also refused when one changed between its check and its open. Who else can reach one of them, the lock file or the data file is the user's own setup. For each of them whose reach is wider than its owner's or unproven when a call last checks it, the call logs a `bolttable.file.reachable` warning, and it never refuses it. A writable open checks the lock file through the lease it holds. A writable open also lists in `Report.Reach` each of the private directory, the lock file and the data file whose reach is wider than its owner's or unproven, with health's `data_reach_wide` grant. A principal you let change entries in the private directory can change what the store publishes, installs and restores. bolttable reports that grant and does not defend against it.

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

API: [`NamespaceOptions`][NamespaceOptions] `Clearable` declares a namespace clearable, and its zero value is durable. The kind is stored in the file. A format change clears a table only when its namespace is clearable in both the stored kind and the build's, and a clear whose closure, the tables its cascades and clear groups reach, holds a member that blocks it refuses the open with a clear-blocked finding instead. A change of the kind alone opens and records the new kind. On a durable table, a stored contract difference fails the open before anything is written, with a [`*ContractError`][ContractError] that names the table and each finding. An upgrade step this development tag lacks fails the open with [`ErrUpgradeBlocked`][errors]. [`TableOptions`][TableOptions] `ClearGroup` names tables that always clear together, and sealing the schema refuses a cascade from a clearable namespace's table into a durable one's. A writable open clears a clearable table whose format changed: it first takes a copy of the file into `copies/` (`Options.Reset`), and each clear leaves a reset-journal entry that the app reads with `ReadTx.PendingResets` and acknowledges with `Tx.AckClear`.

**A namespace a release retires MUST be dropped only after a whole-file copy into `copies/`,** the copy that [Restore is a host command](#restore-is-a-host-command) describes. A retired durable namespace still holds data unique to the app, so the release that drops it keeps a way back.

**A clearable namespace that the app's own check at open finds undecodable MAY be cleared in that open, before any work starts. A durable namespace is never cleared.** A clearable namespace's data is fetched again or was ruled disposable, so a clear loses nothing, and the clear's reset-journal entry records it. A durable row that does not decode answers [`ErrCorrupt`][errors] on read, the daily verify reports it, and the operator runs `store repair` or restores.

**A healthy store clears a group of clearable tables online, in one write transaction, and a store that will not open takes `store reset --part product`.** No offline command clears one group, so the operator's tools stay the ones in the command table.

API: in an `Update` with a bound operation, `Tx.Clear` as the transaction's first write clears the named clearable tables and every table their clear closure reaches through cascades and clear groups, and each cleared table's reset-journal entry is acknowledged with `Tx.AckClear` in the same transaction. The current release has no `Verify`, so the app's own check at open of the rule above cannot run yet; the format-change clear of the API paragraph above is the engine's and runs today. The check at open runs in a hook registered with [`Live.OnOpen`][Live.OnOpen]. The hook runs at every open before any call is admitted. It calls `Verify` over the clearable tables once a later development tag adds it. Which namespaces an export carries is [Export](#export)'s rule, and what a restore from an older build clears is [What a restore selects](#what-a-restore-selects)'s.

The accounts file's format handling is the security standard's ([rule 8.8][std-archives]), not this guide's.

## When a file will not open

**An app MUST NOT move a store file aside or replace it with an empty one.** A moved-aside file looks to the person like data loss, and it hides the damage that a restore or a repair would fix. bbolt's own `compact` command follows the same rule and leaves the original file untouched ([bbolt CLI][bbolt-cli]).

**An open failure other than [`ErrLocked`][errors] MUST put the app in its recovery state, with `/healthz` and `/metrics` still up.** [Security standard rules 12.2 and 12.3][std-outages] govern how the app answers while the accounts file or the product file cannot open, and [rule 10.6][std-logging] what `/healthz` and `/metrics` carry. A store a host command holds answers `ErrLocked`, which [`OutageClass`][OutageClass] reports as no outage, because the file is held, not damaged. Startup reports the held lock, and [rule 8.6][std-archives] governs what it does while the command holds it.

**Opening a store MUST never create it.** Only three paths create a fresh file: first start creates the accounts store that holds access's setup token, first setup creates the product file with its setup mark, the installation's lifecycle record, and then commits the first owner in the accounts store, so a stop between the two leaves a marked product file beside accounts with no user, which is the accounts setup and resumes setup, and `store reset --part <name>` creates that part, except that `store reset --part product` leaves no product file when setup never completed (the reset row below).

**Only a data folder with no product file, and no accounts store or one that holds no user, is a first start, which runs behind the setup token of [security standard rule 5.3][std-https]. An accounts store with no user beside a product file that holds its setup mark MUST be the accounts setup, behind the same token. A product file with its setup mark beside accounts that hold a user serves. Every other state of the two files MUST put the app in its recovery state, naming the host command that resolves it.** A store a host command holds is in none of these states: the held lock of the rule above is decided first, so a file that answers `ErrLocked` never counts as one that will not open. [Rule 12.2][std-outages] governs which installations enter setup. The accounts store that holds the setup token holds no user until setup completes, so a restart between printing the token and finishing setup is still a first start. A product file that will not open, or that opens without a setup mark, beside accounts with no user, a product file that is missing or empty beside accounts that hold a user, and an accounts file that is missing, empty or will not open beside a product file are each recovery states, never setup. A lost file then never turns into an empty installation that a neighbour could claim. The accounts setup keeps the product data. It resumes a first setup stopped before the first owner committed, or follows `store reset --part accounts` or a format reset of that part, the two returns to first setup that rule 12.2 governs. The reset also returns the export settings of [Export](#export) to their defaults, which the command prints and the app's docs name, and the accounts setup records the installed producer ID for the default schedule as Set up fresh does. The decision is the `lifecycle` package's, `github.com/cplieger/bolttable/v2/lifecycle`, which reads the setup mark. That package is planned and not released yet. The app's tests fail each file alone and both together, restart between the token and setup, and check setup, sign-in, the healthy routes, the ops listener and the recovery page each time.

API: [`Open`][Open] never creates a file. A missing data file answers a [`*FileError`][FileError] matching `fs.ErrNotExist`. An empty one answers [`ErrInvalidFile`][errors], which leaves the file as it found it. The opens themselves tell the app which files are missing or empty. [`Create`][Create] makes a new store and refuses a path that exists, so only the three paths above that create a file call it. [`OutageClass`][OutageClass] names the error's class (`newer`, `upgrade_blocked`, `damaged`, `format`, `unwritable` or `unreadable`) for the recovery state and `/healthz`. It reports [`ErrLocked`][errors] as no outage, because another process holds the file.

**The app MUST exit only when a commit's outcome is unknown,** so the restart policy reopens the file and the app reads what it actually wrote. Every other store failure keeps a serving process up. A process that cannot know what it committed must not keep serving from memory.

API: [`ErrCommit`][errors] means nothing of the commit is visible, so the app keeps running. [`ErrCommitUnknown`][errors] means the commit may have landed, and it is the one store error an app exits on, as [`WriteOutcome`][WriteOutcome] says. Its open is fenced, and every later write on it answers [`ErrWriteFenced`][errors] until the file is reopened. Before it exits, the app answers the failed call as an outcome it cannot confirm, never as a refusal, so a client checks the result before it sends a create again. The exit is a function the app's tests replace, so a test that sets `AfterMeta` in [`bolttabletest.Faults`][Faults] sees it called and the test binary keeps running. **The deployment's restart policy MUST restart with no retry limit,** such as Docker's `unless-stopped` or `always` with the [backoff Docker documents][docker-restart], because a capped policy leaves the app down for good after its last retry.

A fence can also follow a known failure. A commit that a memory fault or a panic ended inside the engine answers [`ErrCommit`][errors] and fences the open, and so does an engine rollback that panicked. Nothing of that commit is visible, so the app need not exit: when a later write answers [`ErrWriteFenced`][errors], it reopens the store with `Live.Reopen`, or restarts, before it writes again.

## Effects after commit

**A side effect of a write MUST run only after the write commits.** An effect that runs inside the transaction can act on a write that then rolls back.

**An effect that must happen at least once MUST be recorded as a row in the same transaction, and a later pass MUST carry it out and record its outcome.** A process can stop between the commit and the effect, and only a committed row survives that. This is the [transactional outbox][outbox]. The pass carries the effect out idempotently, because it may run again after a restart. An external write, such as a call that changes state at an upstream, follows the API layer guide's rule for its intent and outcome ([app API layer][api-guide]). The row that refuses a person's second press of such a write while its outcome is unresolved lives in a durable namespace, and on the store's first open the app turns a row left `pending` into `unknown` before it serves a press, as the [callgate guide][callgate-acts]'s rule 8 says.

**A commit callback MAY carry out an effect that a restart is allowed to drop,** because the state it acts on is read again: waking the live stream, signalling a waiter, publishing prepared components.

API: [`Tx.AfterCommit`][Tx.AfterCommit] runs a function once after its transaction's commit is durable, never after a failed run or a commit that failed or whose outcome is unknown. A transaction that wrote nothing also runs it. `Options.OnCommit` receives each change an app commit logs ([`Options`][Options]). `Create`'s initialization delivers none, and `Tx.AfterCommit` answers `ErrMisuse` there. A mark the open logs for its own clears is in the change log, not in `OnCommit`, and a `ReservedGap` that `OnCommit` receives covers revisions that may have committed when an outcome was unknown. Both run in commit order. `OnCommit` must be short and must not block, as its doc says, and both run under its delivery context, so a write or a waiting call of the same handle from either answers [`ErrReentrant`][errors].

## What to store

**A store MUST hold only what the UI shows and the installation records the app needs that no screen shows, such as the setup mark, access's sealing generations and the replay keys of keyed starts, which are durable. Data unique to the app MUST be durable, unless its owner has ruled it disposable, as [Namespace kinds](#namespace-kinds) allows, with that ruling written beside the declaration. Upstream state the app polls MUST live in a namespace declared clearable for that reason. State the process can answer again MUST stay in memory, on the unlogged source of the [changefeed guide](changefeed.md#state-the-process-holds), and MUST NOT be written to the store only to give it a revision.** Each kind of data then gets the guarantees its loss would need and no more: a clear refetches polled state, and a restart recomputes process state, so neither costs a migration.

**Each table's worth MUST be stated before its guarantees are chosen:** whether it is unique to the app, rebuilt from an upstream, or the running process's own. The answer picks the namespace kind, whether the table is in an export, and whether the live stream carries it with a revision. [Google's SRE book][sre] puts it as "replication and redundancy are not recoverability": only data stated as unique gets the guarantees that let it be recovered.

**History an app shows on a statistics page MUST be a durable namespace, or a clearable one its owner ruled disposable, with stated bounds, read from the store, never from `/metrics`.** A metrics series belongs to the operator and lives under the operator's retention, while the product's history is product data. The bound is a row count or an age, stated next to the table.

API: [`DefineCounter`][DefineCounter] keeps the sum of a weight over a table's rows, a weight of 1 per row for a row count, which the insert transaction reads with [`Counter.Total`][Counter.Total] on `tx.Read()`, so the transaction that adds a row also deletes the oldest rows past the bound.

## Facts for conditions

**A store package MUST report plain facts, and the app MUST derive each condition from those facts in one line of its conditions code.** The facts are the open failure's class; for a size ceiling or an attention state the app tracks, whether it is full or not, since when, the bytes used and the maximum; and for [exports](#export), the newest export's time and outcome, whether a scheduled period passed with no export passing, whether the schedule records a producer ID and whether it differs from the installed one, whether a configured export folder is missing or its marker is missing, unreadable or holds another identifier, and the reach of each export it keeps, a PathReach of kind `data`, when one is wider than 0600 or cannot be shown, each with the folder path, which only the owner's remediation shows and no condition carries ([security standard rule 8.10][std-archives]). [Security standard rules 8.5 and 8.10][std-archives] govern which export conditions stand, until when, where the owner sees them and what their words say. A schedule with no recorded producer ID is off and raises no export condition. A schedule whose recorded producer ID differs from the installed one skips each scheduled run. Each skip raises a condition until the owner turns the schedule off, or turns it on and a later export passes. A scheduled period that ends with no export passing, a run still going included, raises the missed-export condition until a later export passes. A kept export found wider raises one until no kept export reads wider, because each is narrowed, rewritten or pruned. The same `exports:data` condition covers a kept export whose reach cannot be shown, and stays raised while any such export remains. That condition is health's shared `data_reach_wide`, one instance with the id `exports:data`, `path_kind` `data` and the PathReach's grant. Kept exports are judged at each run, and an export the app's OS user does not own is not its export and is not judged. The app owns the words of its own alerts, within rule 8.10 for the export ones, and the store package imports no health package.

API: [`OutageClass`][OutageClass] for the open's class. The current release has no size ceiling or attention package, and no export facts.

## Regular validation

**An app whose product file holds a durable namespace SHOULD verify that file once a day, with no setting for the cadence.** The [jobs guide](jobs.md#store-maintenance-jobs) wires it onto the maintenance slot, with an executor and without one. Damage found while the host's copies still hold a good file can be put right by a restore, and damage found later may outlive every good copy. [Google's SRE book][sre] calls for "a system of out-of-band checks and balances" within an application's datastores, and reports that Gmail's validators run daily. An app whose namespaces are all clearable has nothing to verify, since a clear rebuilds or discards them.

**[Security standard rule 8.5][std-archives] governs what verify and repair may do.** A repair is the host command `store repair` of [Restore is a host command](#restore-is-a-host-command), run by the operator after reading what the verify found. [Namespace kinds](#namespace-kinds) says when a clearable namespace is cleared.

**A verify that finds a mismatch MUST raise a store-drift condition, and only a later complete scan with no mismatch MUST clear it.** The condition is derived in the app's conditions code as [Facts for conditions](#facts-for-conditions) says. Its facts are each mismatch's table, index or counter and its counts, never a stored value. A scan that fails or is cut short leaves the condition as it was. The daily verify runs on the store's live handle, in the maintenance slot that [rule 8.5][std-archives] governs, and the [jobs guide](jobs.md#store-maintenance-jobs) names the scope that serves as that slot.

API: none in the current release. `Verify` arrives in a later development tag.

## Scope limits

The current release states these limits, and an app design MUST NOT depend on what they exclude.

- **The file does not shrink.** bbolt never shrinks a file in place ([bbolt README][bbolt]), so deleted pages become reusable and the file keeps its size. The current release has no compaction, which arrives in a later development tag. A design that deletes most of its rows does not count on getting the space back.
- **One process writes a file.** bbolt holds an exclusive lock on the file ([bbolt README][bbolt]), and [`Open`][Open] answers [`ErrLocked`][errors] while another process holds it. A host command uses the same lock ([`LockPath`][LockPath]).
- **The lock needs a local filesystem.** [`LockPath`][LockPath] takes a `flock(2)` lease, and its doc limits the lease to a local filesystem. NFS and CIFS emulate `flock` with per-process byte-range locks ([flock(2)][flock]), so the lease's guarantees do not hold there. SQLite reports the same failure on network filesystems ([How to corrupt an SQLite database][sqlite-corrupt]).
- **Read transactions stay short.** bbolt warns against long read transactions ([bbolt README][bbolt]), so a long read is paged and network calls run outside every transaction.

## Export and restore

### Restore is a host command

**Every app MUST carry out restore, rollback and reset of every store file through the host commands below, and MUST NOT offer any of them from the browser or the API, apart from the restore of [Restore at first setup](#restore-at-first-setup).** [Security standard rules 8.6 and 8.7][std-archives] govern replacing the product file and installing or resetting accounts data. One set of commands then serves both files in every app. A restore that races a live writer cannot be shown correct, which [Google's SRE book][sre] warns of for mixed transactional and non-transactional restores.

**The app's binary MUST offer these store commands, and their names and exit codes are an API that changes only with a breaking release:**

| Command | What it does |
| --- | --- |
| `store restore <archive> [--part <name>]...` | Installs the selected parts of an export, every part by default, as one group behind one marker |
| `store check-archive <archive>` | Runs the archive check of [security standard rule 8.5][std-archives] on an export, every required part included, and installs nothing |
| `store restore --from-copy <generation> [--part <name>]...` or `store restore --from-copy --part <name>...` | Rolls back to the copies the named generation took, or to each named part's newest copy whose stored digests match the build, through the same checks, hooks and publication. `--from-copy` with neither a generation nor a `--part` is a usage error |
| `store reset --part <name>`, repeatable like `store restore`'s `--part` | Installs an empty file of the build's schema for each named part, through its install hooks. The parts are named for the files, `product` and `accounts`. `store reset --part product` first opens the accounts part read-only under its held lease and asks access/store whether it holds a user; when the accounts store is present but will not open, it refuses with exit 1 before any copy or change and names the accounts recovery to run first, because it cannot tell which of the two states below it is in. It then takes its pre-install copy. When the accounts store holds a user, the new product file carries the mark, written by the install hook of bolttable `/v2`'s planned `lifecycle` package (which keeps the live producer ID when the old file's mark reads), never by the reset itself, and the next start serves; when it holds none, or no accounts file exists, the reset leaves no product file, so the next start is a first start, with [Restore at first setup](#restore-at-first-setup) offered as on any first start. The command prints which case it took. In the first case the new product file becomes visible to a later start only with its mark: the install publishes it after the hook writes the mark, or unwinds on a hook error, and the pre-install copy lets a failed command run again |
| `store check` | Verifies the closed store and reports; the check itself changes nothing |
| `store repair` | Rebuilds index entries and counters on the closed store. With `--delete-unparsable <table>`, it first deletes that table's rows whose key does not parse |
| `store rotate-key` | Rotates the sealing key and re-seals every part, as the sealing library defines the verb, in an app whose owner rotates the key file. It keeps the old key, so a `store restore --from-copy <generation>` of a copy sealed under it still opens; retiring the old key is a separate, later verb of the sealing library, which the app runs only as [rule 7.5][std-secrets] allows |
| `store export <folder>` | Writes an export into the folder with the app stopped, the lossless capture for a move to another host |

| Exit code | Meaning |
| --- | --- |
| 0 | Done |
| 1 | Refused, with its cause, such as no copy that matches the build or a schema that does not match |
| 2 | Usage error |
| 3 | Locked by the running app or another command |
| 4 | The archive or the store failed its checks, a restore hook's refusal included, as did a failed copy, staged file or marker |
| 5 | Did not finish: an I/O failure or a signal stopped the command. It prints its error, and [Publishing a restore](#publishing-a-restore) says what it left and which command finishes or removes it |

`store rotate-key` answers the sealing library's own exit codes, which are that library's API and not this table's.

**Every command MUST take each part's lock once, open each part through that lock, and refuse while the app or another command holds it.** A command that takes a lock and then opens the same path under a second lock contends with itself. Each is an offline command on a closed file, the shape bbolt's own `check` and `compact` have ([bbolt CLI][bbolt-cli]). Every command is admitted through `snapshot.OpenOffline`, which can finish or abandon an interrupted install, as [Publishing a restore](#publishing-a-restore) says, and empties each part's `work/`, and the command prints what it resolved. The checks of `store check` and `store check-archive` then change nothing. A clean `store check` judges only the live store: the archive check of [security standard rule 8.5][std-archives], which installs nothing, is `store check-archive`.

**Before it installs anything, `store restore` MUST print the export's name, time, producing build and parts.** The operator then sees which export is about to replace the live files, and an export from another installation or build is caught before it serves.

**`store export <folder>` MUST run the same export as [Export](#export) under the offline lock, record the producing build and schema in the export, and a restore whose schema the running build cannot open, a newer format or a durable namespace with no migration, MUST refuse naming a build that can open it.** The app is stopped, so no write lands after the capture, which is what makes it lossless for a move.

**Before an install, a restore or a reset MUST copy each part it replaces into that part's `copies/` folder, under one generation shared by the whole group, and MUST write each copy anew, never as a hard link.** The newest generations are kept to a count, and `store restore --from-copy <generation>` or `store restore --from-copy --part <name>...` is the rollback. A hook then never writes through to a kept file. These copies are the command's rollback, not a backup ([What the app does not do](#what-the-app-does-not-do)).

API: the commands are not built in the current release, and they arrive in a later development tag. The `storecmd` package is their planned home: its `Run` admits a command through `snapshot.OpenOffline` before it dispatches it, and registers no command yet, so every verb answers a usage error today. The current release has their primitives. [`LockPath`][LockPath] takes the lock, and `Options.Lock` ([`Options`][Options]) opens each part under it. The [`Lock`][Lock] methods `WorkFile` (a fresh name in `work/`, where the caller creates the staged file), `TakeCopy`, `MarkInstall`, `Install`, `ClearInstall` and `PruneCopies` stage files, take copies and keep the install marker. [`Copies`][Copies] lists the copies, and [`DeleteUnparsableRows`][DeleteUnparsableRows] serves `store repair --delete-unparsable`. The current release has no verify for `check` or `repair`. [`OpenReadOnly`][OpenReadOnly] takes no lease, so `check` can open a part read-only while the command holds its lock. The rotation itself is the sealing library's ([`KeyFile.Rotate`][sealed-rotate] and [`KeyFile.Retire`][sealed-retire]), and key file handling is [security standard rule 7.5][std-secrets].

### What a restore selects

**A restore MUST choose its staged files by what it selects, as this table says,** and run every hook on the final staged files. Restoring by part follows [Google's SRE book][sre]: recovery must handle different subsets of the data.

**An export from an older build MUST restore under the restoring build's format rules, as an open of an old file would: a namespace whose format changed is cleared or refused as [Namespace kinds](#namespace-kinds) says for an open, and the restore MUST name each namespace it actually cleared.** The operator then knows which data the app fetches again.

| Restore selected | What is staged and what the app serves after |
| --- | --- |
| Accounts alone | The archive's accounts, each secret sealed under the live key file before its first write (security standard rule [8.7][std-archives]). An app that admits machines by join token runs the trust reset of rule [3.13][std-keys] on the staged accounts. The live product file is kept unless it holds trust the restore invalidates, in which case it is staged too. A damaged live accounts file need not open for a checked replacement to install |
| Product alone | The archive's product file, and a staged copy of the current accounts where the accounts store holds machine trust, with the accounts trust reset run on that copy. Current users and security settings are kept. If a trust store that must change cannot be staged, the restore refuses before publication |
| Both | Both archive parts, with the hooks run on the final staged files, so a later accounts replacement never undoes an earlier trust reset |
| `--from-copy` | The copies the named generation took, or each named part's newest copy whose stored digests match the build. `--from-copy` with neither is a usage error. No match leaves the live files as they were. A match takes the same checks, hooks, re-seal and publication. These copies are not folder snapshots of the data folder |
| A missing or unreadable key | An export carries its secrets in clear, so the restore needs no old key. A live key file that will not open, or a value that will not seal under it, stops the restore before publication. The next start sees the old installation and its existing key outage, [rule 12.6][std-outages] for TOTP |

### The restore hook

**Each part MUST have a restore hook, and the restore MUST run it in the staged file's first write transaction, on an independent writable copy, before the marker is written, whether or not the current file opens.** A hook that fails then leaves the live files untouched, and a restore that would serve wrong state is found before the app starts on it. Before the hooks, the restore verifies each staged file, reports the drift the part declares permitted, and refuses any other drift. Installing accounts data follows [security standard rule 8.7][std-archives].

**[Security standard rule 8.3][std-archives] governs which exports a restore accepts and the checks it runs on one. The restore MUST run each of those checks that needs no staged file before it stages anything, and every other check that comes before installation before it writes the marker.** The checks are the command's own and each hook's own, such as the accounts hook reading every TOTP value. An export carries each secret in clear, so the hook receives one sealer, the live one, and seals each value into a fresh staged file before that file's first write, never in place. A value the namespace's codec cannot read refuses the restore, naming its namespace and field, and the restore never generates a replacement for a missing live key. [Rules 8.7 and 8.9][std-archives] govern what the app's documentation tells the operator about a restore and an export.

**Before it publishes restored accounts, the restore MUST run the accounts steps that [security standard rule 8.7][std-archives] lists for both ways of installing accounts: the state it never installs, the grants it discards and the sealing generations it draws fresh.** access offers no restore hook for these steps yet, so the app's restore runs them itself.

**[Security standard rule 8.5][std-archives] governs the host authority a restore keeps from the live accounts store, and how it waits for the owner where there is none.** The export folder's destination identifier goes with the folder setting, and the owner's confirm of a held-off schedule reads or writes the folder's marker as a first save does.

**For each part a person can restore, the app MUST list every store the restore affects, including any store holding trust the restore invalidates.** The restore stages each trust reset ([security standard rule 3.13][std-keys]) and publishes the affected files as one group, as [Publishing a restore](#publishing-a-restore) says. [Rule 6.10][std-recovery] governs user and key IDs and documents access's current gap.

**An app whose own IDs are quoted outside its file and must never repeat SHOULD draw them at random and check them unique at insert,** for the reason rule 6.10 gives for user and key IDs: a restore rolls a sequence back together with the file. API: [`Table.NextID`][Table.NextID] is a sequence, so it suits only IDs that never leave the file.

**The app's tests SHOULD export each part, restore it into a fresh file through the app's own restore hook under a live key file other than the exporting one, open that file with the app's schema and read it back.** [Google's SRE book][sre] holds that only a full end-to-end recovery test proves the data can be recovered, and that such tests should be automated. API: none in the current release beyond [`Open`][Open] and the app's own reads.

### Restore at first setup

**At first start the app MAY restore an export from the default export folder, `exports` under the data directory (`DATA_DIR`, `/data`), authorized by the setup token of [security standard rule 5.3][std-https].** With no product store open there is no writer, job or stream to drain. [Rule 7.11][std-secrets] governs the link and file-type refusals on the paths this restore reads, and [rule 8.7][std-archives] governs this restore: when it is offered, which exports it lists and how it takes one, what the screen checks and shows before the owner confirms, what the confirmation carries, the custody check, and what the screen and the app's documentation tell the owner. The setup screen tells the owner to mount or copy the export into the default folder, because the folder setting lives in the accounts store, which holds no settings before setup. The engine runs only the confirmed mode, the full restore or Product settings only, and refuses with nothing installed when the bytes it reads under the lock hash to another digest than the confirmed one. **The setup screen MUST list an export as restorable only while custody holds: nobody but root and the app's OS user can modify the default folder, a directory above it or the export (filesafe's custody judge), and the export is a regular file owned by that user, on a filesystem the core lists as enforcing owners and modes (`Filesystem.Enforced`), checked when exports are listed and again on the handle the restore reads; who may read the folder does not matter ([security standard rule 8.7][std-archives]).** Exports are still written into a loose folder, which raises nothing for the folder, so a user who can write that folder could plant an edited export with an added admin, and an owner rebuilding after a disk loss would install it with their own token.

**The first-setup restore MUST open the accounts store only to check the setup token, MUST open no product store, and MUST run the same engine, checks, hooks and publication as `store restore`.** The app closes the accounts store before the engine takes each part's lock, which the engine's lock would otherwise wait on, and opens the restored files once the install is published. Its install replaces the accounts file that holds the token, so the token goes with it, and a competing setup then meets a store with users and is refused. One restore runs at a time. The engine makes rule 8.7's checks of the accounts store and the token under each part's lock, before it stages anything, so a setup that committed first wins. The accounts steps and the sealing are [The restore hook](#the-restore-hook)'s.

**After first setup, a restore MUST stay the host command.** A running app has a store open, and the reasons of [Restore is a host command](#restore-is-a-host-command) apply again.

First setup also offers a fresh install and a Product settings only import, which reads the settings document out of an export without installing it, as the [settings guide](settings.md#import-and-export-of-the-document) says. API: none in the current release.

### Publishing a restore

A bbolt transaction covers one file, and [`rename(2)`][rename] replaces one name atomically only within one filesystem. No call publishes two staged files over two live names at once, so a group of files is published behind a marker, as [security standard rule 8.6][std-archives] governs. A file's own `fsync` does not make its directory entry durable, which needs an `fsync` of the directory too ([`fsync(2)`][fsync]).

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

API: the store commands arrive in a later development tag, and the current release has their primitives for one part. [`Lock.MarkInstall`][Lock.MarkInstall] syncs `work/` and then writes the part's install mark. [`Lock.Install`][Lock.Install] renames a staged file from `work/` over the live path and syncs the parent. [`Lock.ClearInstall`][Lock.ClearInstall] syncs the parent, removes the mark and syncs the private directory. While a mark stands, every [`Open`][Open] and [`Create`][Create] of the path refuses with a [`*FileError`][FileError] whose check is `FileInstall`, and [`Lock.InstallMark`][Lock.InstallMark] reads the mark's record. The steps above are the planned publisher's contract. `snapshot.OpenOffline` is the released reader: it reads a marker copy in each part's private directory, the product copy being the commit point, and refuses copies that are damaged or disagree. With the product copy standing, it finishes the install, a staged name `work/` no longer holds counting as already renamed, and with the accounts copy alone it abandons the install. Its marker records the staged files' names, not their digests, and it does not yet check the installed set of step 4, which arrives with the restore engine.

### Export

**Every app on bolttable MUST offer an Export button in its Settings and a scheduled export, and both MUST run the same export into the export folder.** The owner then has a dated copy of the store every day without doing anything, and a copy on demand before a risky change. [Security standard rule 8.4][std-archives] governs downloads: the export is a file in the folder, where the owner's own tools pick it up.

**[Security standard rules 8.4 and 8.5][std-archives] and [rules 4.2 and 4.3][std-who] govern who may press the Export button and how the app refuses a key, or a session without a recent full sign-in.** Its handler checks the full sign-in with access's `RequireRecentFullAuth`, whose refusal is `auth_recent_auth_required` with the reason `full_sign_in`. The row takes no request body, starts the export on the maintenance slot the [jobs guide](jobs.md#store-maintenance-jobs) wires, with an executor or without one, and never writes the export inside its own request. Rule 8.5 governs a press while an export is queued or running, with or without an executor. A repeat after the run ended starts another export, which retention counts once it passes the archive check and is published, synced and recorded, so the row is unkeyed ([app jobs guide][app-jobs] rule 3.4). A repeat in the same second meets the first one's name, fails and prunes nothing.

**[Security standard rules 8.4 and 8.5][std-archives] and [rule 10.4][std-logging] govern who may change the schedule (whether exports run on it, and when), the export folder and the retention count, through which routes, and how each change is logged.** They are security settings, and the [settings guide](settings.md#where-each-setting-is-stored) says which store holds them and why a restore of the product file and Product settings only never carry them. The [settings guide](settings.md#what-is-a-setting) marks these settings person-only. **The schedule setting MUST hold the producer ID recorded when it was turned on, and the schedule MUST run only while that ID matches the installed one.** Turning the schedule on records the installed ID in the same accounts transaction as its log entry, and turning it off clears it, so a schedule with no recorded ID is plainly off. No restore of the product part rewrites the recorded ID, and a restore keeps the live schedule with its recorded ID, as [The restore hook](#the-restore-hook) says. A schedule that rule 8.5 holds off after a restore has no recorded ID, so the setting reads off on the screen and raises no condition. A restore that draws a fresh producer ID, as the producer-ID rule below says, can leave a recorded ID that differs from the installed one. That setting also reads off, and each scheduled run it skips raises the export condition of [Facts for conditions](#facts-for-conditions). **Set up fresh MUST record the new producer ID as the schedule's enablement when it writes the setup mark, so the default schedule runs. Product settings only MUST record none, so the schedule stays off there until the owner turns it on.** The schedule's defaults are rule 8.5's. The app schedules go/jobs' export kind on go/scheduler's [`Daily`][sched-Daily] cadence, which is never jittered, and as trigger-only while the schedule records no producer ID. A time that a spring daylight-saving change skips runs at the first instant after it, and a time that an autumn change repeats runs once, at the first.

**An empty export folder setting MUST mean the folder `exports` under the data directory (`DATA_DIR`, `/data`), which the export creates mode 0700 ([security standard rule 8.10][std-archives]). The export MUST NOT create a configured folder. Saving one MUST pass the location check below and write a marker file, `.<app>-exports`, into it, on the first save that finds no marker.** [Security standard rule 8.10][std-archives] governs the marker check before every export into a configured folder and every prune of one, and the refusal and the condition when the folder is missing or its marker does not hold the identifier the setting recorded. **A marker the check cannot read MUST be handled the same way: the export or prune refuses before anything is written or pruned, and the same condition is raised.** The marker names a destination, not an installation: the first save writes a random destination identifier, a save that finds a marker keeps it, and the folder setting records that identifier. Two installations sharing one folder then share its marker without overwriting each other's, and the record of published exports keeps each from pruning the other's exports. A configured folder is often a mounted volume. Docker's `--volume` flag and Compose's bind mounts create a missing host source path as an empty directory ([Docker bind mounts][docker-bind], [Compose specification][compose-volumes]), so after a reboot that left the volume unmounted the configured folder exists on the host's own disk, and exports would land there while the owner believes the volume holds them. Only a file the volume itself holds tells the two apart: a mount-point test cannot, since a bind mount is a mount point in the container either way.

**The export MUST check the folder's location through the opened directory when the folder setting is saved and on every run, and the save MUST carry the check's result, the reach of the marker the first save writes with `WithMode(0600)` as the reach an export there will have, and any condition in its answer ([security standard rule 8.10][std-archives]).** That reach is the `Result.Reach` the marker's write answers, never a second probe file. A save that keeps a marker it found writes nothing, and answers the reach it reads on that marker's opened handle, or unproven. A folder that [rule 8.10][std-archives]'s location rule rules out refuses: a save names the cause, and a run writes and prunes nothing. [Rule 7.11][std-secrets] governs the symlinks and other file types the export refuses at the folder, below it and at a path the app reads back as trusted. Each export is written through filesafe's `WithMode(0600)`. An export wider than 0600, or one whose reach cannot be shown, is written and reported as a store fact (its PathReach), which [Facts for conditions](#facts-for-conditions) turns into a condition naming the export-folder setting and what an export holds in clear, never the path, which only the owner's remediation shows. The folder's own access and owner are the owner's setup and are not judged, so no warning condition reports them.

**Each export MUST be named `<app>-YYYYMMDDTHHMMSSZ.tar`, its UTC time to the second in ISO 8601 basic format, and published without replacement as [security standard rule 8.5][std-archives] governs.** The name sorts by time and holds no colon, and no export overwrites a file or prunes on a clash.

**The export MUST write a temporary file in the folder, run the archive check of [security standard rule 8.5][std-archives] on it, and publish only an export that passed, syncing the file and the folder.** The check's dry run of the restore decoder decodes each secret-bearing namespace through its codec (below). [Rule 8.5][std-archives] governs the free-space refusal, and this guide raises the failed-export condition for that refusal on a manual export too. The archive check is distinct from verify, which checks the live store and only reports.

**[Security standard rule 8.5][std-archives] governs retention: the newest exports it keeps, the record of published exports, which files count, what prune may delete and what every deletion path keeps. The retention count MUST be at least 1, and retention MUST also keep the newest export from any earlier build among those it counts.** The last state before an upgrade then survives the rotation until a newer build's exports replace it. **Before it compares a file's identity or hashes its bytes, retention MUST check on the opened handle that the file is a regular file the app's OS user owns, and MUST neither count nor delete any other file.** A file another user owns is not the app's export, and [rule 8.10][std-archives] asks the same check before the app reads back an export it published. Pruning runs only after a new export passed, was published and synced, never after a failure.

**Every restore that stages the product file, an accounts restore that stages it for a trust reset included, MUST write the live setup mark's producer ID into the staged setup mark or, where no live setup mark exists, draw and write a fresh ID.** [Security standard rule 8.5][std-archives] governs the producer identity, and the setup mark is where this guide keeps it. This guide exports the setup mark row whole, which rule 8.5 allows, since the export's manifest already names the producer, and a restore takes no producer ID from an export.

The [jobs guide](jobs.md#store-maintenance-jobs) wires the button, the schedule, the prune and the daily verify onto one maintenance slot, with an executor and without one.

**Every export MUST be logical: a fresh store file written from the live rows of the exported namespaces only, never a copy of the file's pages.** Freed pages and deleted rows then cannot leave with it. The export waits until no write transaction is open on either file, taking each file's writer serialization in a fixed order, begins one read transaction on each, then releases the writers; both read transactions stay open until both parts are copied, the capture of one instant that [security standard rule 8.2][std-archives] governs. bbolt documents a hot backup that does not block other reads and writes ([bbolt README][bbolt]), and a logical copy keeps that property while it copies only what the export carries.

**[Security standard rule 8.2][std-archives] governs which namespaces an export carries, the accounts part's included.** The contract is that a fresh install restored from the export works: anything left out is fetched again from its upstream, recomputed by the process, or was ruled disposable.

**Every secret-bearing namespace MUST go through a versioned logical codec in its owner's export and restore hooks.** [Security standard rule 8.2][std-archives] governs how an export carries secrets, what it never carries and what a value that does not open does to the export. A new installation then restores with no key file of the old one and seals each value under its own, while the live store keeps its per-field sealing. A missing codec fails the whole export, as a required value the codec cannot read does. access offers no export of the accounts part yet, so the app supplies the accounts part's codec until access ships one, and rule 8.2 governs what that part carries.

**[Security standard rules 8.2 and 8.9][std-archives] govern who encrypts an export, and what the app's documentation says about the secrets an export carries, copying the export folder off the host, a leaked export and a removal.** The export folder is local recovery staging, and a lost disk takes it with the store, so the owner's own tools copy it off the host and keep dated history there.

API: none in the current release. The export kind is go/jobs', which has no tag yet. [`scheduler.Daily`][sched-Daily] is in go/scheduler's v3 prereleases.

### What the app does not do

**An app MUST NOT keep any set of archives other than its export folder's.** The `copies/` generations are the host command's rollback, never a backup. A snapshot of the data folder is not the app's backup, since this guide makes the export folder the one backup, and [security standard rule 8.6][std-archives] governs putting such a copy back.

A settings import is a save, not a restore, and the [settings guide](settings.md#import-and-export-of-the-document) states its rule.

## Reviewer checklist

- [ ] [Files](#files): the section's requirements (rules 7.4, 7.11, 8.1 and 8.10).
- [ ] [One package writes the store](#one-package-writes-the-store): the section's requirements.
- [ ] [Namespace kinds](#namespace-kinds): the section's requirements (rule 8.8 for the accounts file).
- [ ] [When a file will not open](#when-a-file-will-not-open): the section's requirements (rules 5.3, 8.6, 10.6, 12.2 and 12.3).
- [ ] [Effects after commit](#effects-after-commit): the section's requirements.
- [ ] [What to store](#what-to-store): the section's requirements.
- [ ] [Facts for conditions](#facts-for-conditions): the section's requirements (rules 8.5 and 8.10).
- [ ] [Regular validation](#regular-validation): the section's requirements (rule 8.5).
- [ ] [Scope limits](#scope-limits): no design depends on what a limit excludes.
- [ ] [Restore is a host command](#restore-is-a-host-command): the section's requirements, the two tables included (rules 7.5, 8.3, 8.5, 8.6 and 8.7).
- [ ] [What a restore selects](#what-a-restore-selects): the section's requirements and its table (rules 3.13, 8.7 and 12.6).
- [ ] [The restore hook](#the-restore-hook): the section's requirements (rules 3.13, 6.10, 8.3, 8.5, 8.7 and 8.9).
- [ ] [Restore at first setup](#restore-at-first-setup): the section's requirements (rules 5.3, 7.11, 8.3 and 8.7). A first-setup restore lists an export as restorable only while filesafe custody holds on the default folder, the directories above it and the export, owned and no-follow, on a filesystem that enforces owners and modes (otherwise "restore with the host command").
- [ ] [Publishing a restore](#publishing-a-restore): the section's requirements and its trace table (rule 8.6).
- [ ] [Export](#export): the section's requirements (rules 4.2, 4.3, 7.11, 8.2, 8.4, 8.5, 8.9, 8.10 and 10.4), and saving a configured folder writes its marker and answers the location check and the marker's reach, and a missing folder or marker refuses and raises a condition; a folder rule 8.10 rules out, by real path, refuses; a kept export wider than 0600 or unproven is reported as a store fact, the folder's own access and owner are the owner's setup and are not judged, so no warning condition reports them, and no condition shows the path.
- [ ] [What the app does not do](#what-the-app-does-not-do): the section's requirements (rule 8.6).

[pkg]: https://pkg.go.dev/github.com/cplieger/bolttable/v2
[Open]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Open
[OpenReadOnly]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#OpenReadOnly
[Schema]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Schema
[DefineCounter]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#DefineCounter
[DB.Update]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#DB.Update
[DB.Batch]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#DB.Batch
[Tx.AfterCommit]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Tx.AfterCommit
[Table.NextID]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Table.NextID
[rename]: https://man7.org/linux/man-pages/man2/rename.2.html
[fsync]: https://man7.org/linux/man-pages/man2/fsync.2.html
[docker-restart]: https://docs.docker.com/reference/cli/docker/container/run/#restart
[Options]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Options
[LockPath]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#LockPath
[errors]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#pkg-variables
[ContractError]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#ContractError
[Copies]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Copies
[Counter.Total]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Counter.Total
[Create]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Create
[DefineTable]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#DefineTable
[DeleteUnparsableRows]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#DeleteUnparsableRows
[Faults]: https://pkg.go.dev/github.com/cplieger/bolttable/v2/bolttabletest#Faults
[FileError]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#FileError
[Live.OnOpen]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Live.OnOpen
[NewLive]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#NewLive
[Lock]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Lock
[Lock.ClearInstall]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Lock.ClearInstall
[Lock.Install]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Lock.Install
[Lock.InstallMark]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Lock.InstallMark
[Lock.MarkInstall]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Lock.MarkInstall
[NamespaceOptions]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#NamespaceOptions
[OutageClass]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#OutageClass
[Schema.Table]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Schema.Table
[Schema.Tables]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Schema.Tables
[TableInfo]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#TableInfo
[TableOptions]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#TableOptions
[WriteOutcome]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#WriteOutcome
[sealed-rotate]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#KeyFile.Rotate
[sealed-retire]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#KeyFile.Retire
[std]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md
[std-keys]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#api-keys-and-scopes
[std-recovery]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#recovery
[std-https]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#https-and-first-setup
[std-who]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#who-may-do-what
[std-secrets]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#secrets
[std-archives]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#exports-backup-and-restore
[std-logging]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#logging-and-what-errors-carry
[std-outages]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#outages-and-store-failure
[access-storage]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/storage.md
[api-guide]: https://github.com/cplieger/go/blob/1556c75f29dedaf3ca0fff54af31599209bbc757/httpwire/docs/app-api-layer.md
[callgate-acts]: https://github.com/cplieger/go/blob/1556c75f29dedaf3ca0fff54af31599209bbc757/callgate/docs/app-upstreams.md#8-a-write-whose-answer-was-lost-is-settled-before-any-resend
[app-jobs]: https://github.com/cplieger/go/blob/1556c75f29dedaf3ca0fff54af31599209bbc757/scheduler/docs/app-jobs.md#3-starting-work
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
