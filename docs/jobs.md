# Keeping an app's job records on bolttable

This guide is for the developers and reviewers of a cplieger app whose go/scheduler executor keeps a record of each job in the app's bolttable store. It settles the records half of background work: which implementation keeps the records, how a job's end commits with the work it did, when a domain row is the record instead, how the records behave across a restart, a format change and a restore, how long they are kept, what they may hold, and how they reach the live stream. It is methodology, not API reference.

The executor's own rules, what a request does, classes, slots, batches, cancel and holds, are go/scheduler's [executor page][executor]. The API rows that start, list and cancel work, the vocabulary on the wire and on screen, recurring loops, and what a retried start may do are the [app jobs guide][app-jobs]. This guide does not repeat them. The [store guide](app-store.md) covers the file the records live in, and the [changefeed guide](changefeed.md) covers how a view hears that a job moved. Every security point below cites the [app security standard][std] by rule number and does not restate it.

The words MUST, SHOULD and MAY are used as [RFC 2119][rfc2119] defines them. Each rule names the API that implements it in the current release of go/scheduler or bolttable, or says that none does yet. bolttable's current release has no job records package and no maintenance package.

## One implementation of the records

**Job records MUST be kept by the one shared bolttable implementation of the executor's [`Records`][Records] interface, built for scheduler v3, the next major version of go/scheduler, and adopted with it, and that implementation MUST pass [`schedulertest.Records`][st-Records] and [`schedulertest.EndIn`][st-EndIn].** The executor's correctness rests on the store: it stamps every time from its own clock, answers a keyed resend with the stored record, keeps a dismissed line skipped, writes an end once, and keeps each scope's last end apart from the records it prunes. One implementation tested by the scheduler's own contract suites keeps those guarantees the same in every app, and a second copy would drift from the suites it was never run against.

**Until that implementation is in a release, an app MUST defer the features that need durable scheduler records,** and MAY use `Kept` 0 only for work whose domain row, or whose answer with no record, already serves as its monitor ([When a domain row is the record](#when-a-domain-row-is-the-record)). The [app jobs guide][app-jobs] states the API half of the same rule.

API: [`schedulertest.Records`][st-Records] takes a func that opens a new empty store and a func that prunes it, and [`schedulertest.EndIn`][st-EndIn] takes a func that answers the store and its own-commit end, an [`EndInFunc`][st-EndInFunc], which is the suite's adapter and takes no transaction. The shared implementation is not in the current release, and scheduler v3 has no tag yet, so the links pin the released `scheduler/v2`.

## A job's end commits with its work

**A kind whose work ends in one commit of its own MUST call [`Run.Commit`][Run.Commit] before it opens the product write transaction, return without writing when it answers false, and then, inside one [`DB.Update`][bt-Update], close the running record and write the job's end in the same transaction as the domain change.** The domain write and the end then commit together or not at all, so a crash after the commit never leaves committed work whose record reads `interrupted`, and a crash before it never leaves an end for work that did not happen. `Run.Commit` writes the record's committing phase through the store itself, so calling it inside the app's write transaction waits on that same transaction and blocks every writer. Either write's error is returned so both roll back, and a test forces a rollback after both writes. The [transactional outbox][outbox] makes the same pairing for a state change and the message that reports it. The [executor page][executor] says how the executor keeps an end already stored.

API: the store operation that takes the app's transaction and writes the end is not in the current release. In tests it is adapted to an [`EndInFunc`][st-EndInFunc] for [`schedulertest.EndIn`][st-EndIn]. [`CloseEnd`][CloseEnd] closes a batch's open lines and bounds the end, so an end reads the same whichever path writes it.

## When a domain row is the record

**When a domain row already carries a run's state, that row MUST be the only monitor of the run, and the kind MUST keep no job record of its own.** Two records of one run disagree the moment one write lands and the other does not, and the domain row is the one the product reads.

**Before such a kind answers `202 Accepted`, it MUST record the accepted attempt durably on that row and answer the attempt's stable reference.** [RFC 9110][rfc9110-202] says a 202's representation ought to describe the request's current status and point to a status monitor, and Microsoft's [asynchronous request-reply][async] pattern gives the client the place to poll. Here the domain row is that place, and a client that saw an ambiguous start reads that attempt. A row that names only its previous run would show the old result as the new one. The response's shape is the [app jobs guide][app-jobs]'s.

**On the store's first open, the app MUST reconcile every unfinished attempt on its domain rows before it shows any as active,** because the executor's interrupt reaches only its own records, and a crash one write after the start would otherwise leave a row reading `running` for good. An attempt with an external effect follows the [API layer guide][api-guide]'s rule for reconciling it or reporting its outcome unknown. A kind with no record that promises keyed retries MUST bind the request's intent in its domain transaction.

API: a kind whose [`KindSpec`][KindSpec] `Kept` is 0 writes no record and skips `Insert`, its key included. Such a kind persists no moving end of its own, so its deadline is the executor's: with no stored end that applies, it counts from the latest of the executor's start or resume, the scope's scheduling time and its cadence change, as the [executor page][executor] says. A scheduled kind whose wait must survive a restart keeps its records.

## Across a restart, a format change and a restore

**Before the new executor admits work or serves a job read, the store's first open MUST end every queued or running record `interrupted`, whatever the cause of the open, an offline restore and a restore at first setup included, and MUST move each of its lines that had not ended to review with the reason `interrupted`.** Earlier ends and each scope's last moving end stay as they were. A record left running after a restart names work no process is doing, and resuming it silently could run it twice. Google SRE's [distributed periodic scheduling][sre-cron] chapter favours skipping a launch over risking a double launch, because a skipped launch is easier to recover from. **A later reopen by the same store instance MUST leave its executor's jobs alone,** since that executor still owns them.

**A product restore brings back the copy's jobs, lines, replay bindings and per-kind, per-scope last ends, and an accounts restore alone leaves the product's job history in place.** The restore's affected-store hooks are the [store guide](app-store.md#the-restore-hook)'s. The contract suites open a new empty store for each case, so they test none of this: the app's own store test SHOULD reopen a store holding a running record and read it `interrupted`, run both restore selections, and open a second time to show the jobs are left alone.

**The records' namespace MUST be durable.** Clearing it would lose every ended record a person reads and every last end the executor counts timers, deadlines and freshness windows from. The [store guide](app-store.md#namespace-kinds) says what durable means.

**An app MUST NOT hold its executor to replace its store file while it runs.** Replacing the product file is [security standard rule 8.6][std-archives]'s, and the [store guide](app-store.md#restore-is-a-host-command) covers the command.

API: none in the current release of bolttable. The executor's [`Hold`][Executor.Hold] remains for other maintenance.

## Bounds and history

**Every ended record MUST be kept at least 24 hours after its end, and each kind's retention MUST be published.** A person who starts work in the evening reads its end the next morning. **The store MUST prune an ended record only once both its retention and any replay window its key advertised have passed,** since pruning a record whose key is still valid turns a retry into a second run. Active records are never pruned. **A `(kind, scope)` last moving end MUST NOT be pruned while a cadence, a deadline or a fresh window counts from it,** and once nothing counts from it, as for a scope named after a file since deleted, it is pruned like an ended record. The file then grows with the work in flight, not with every scope ever used.

**Records MUST be bounded per kind, and per owner where several principals start work. A new record past a bound MUST be refused only when nothing may be pruned to make room, after a resend that matches a protected record is answered from it.** A bound per kind alone lets one key with many scopes fill the kind for every other user while the 24-hour floor protects each of its records, and a refusal keeps a full store from deleting a record still in use. The refusal's code on the wire is the [app jobs guide][app-jobs]'s (1.4 and 3).

**History MUST page ended records the caller may see, newest first, filtered by kind, with a stable tie-break for equal end times, and MUST read the items, their exact offset and the exact total of the filtered set in one snapshot.** A total counted from one page, or a silent return to the first page, gives the person a history that is wrong. A next cursor is returned while matches remain. A cursor that is malformed, stale, of another kind or of the wrong direction MUST answer the invalid-cursor error, and the caller discards it and reads afresh. A job's history is the product's record of the work, read from the store like the statistics history of the [store guide](app-store.md#what-to-store).

API: [`KindSpec`][KindSpec] `Kept` (15 minutes to 400 days, so a kind sets it to 24 hours or more), [`Key`][Key] `Until` for the replay window, and [`ErrCapacity`][errors], which `Insert` answers when no record may make room. The per-owner bound is not in the current release. [`Records`][Records] `History` takes a kind, a cursor and a count and returns rows and a next cursor, with no exact total and no invalid-cursor error. Scheduler v3's history adds both, and the shared implementation's invalid-cursor error also matches bolttable's invalid-position error. The released [`Records`][Records] contract keeps each kind and scope's last moving end apart from the records for up to 10,000 pairs, the oldest going first; pruning one once nothing counts from it is the shared implementation's, built for scheduler v3.

## What a record may hold

**A kept job's payload MUST be safe to store: it MUST hold a reference to any credential its owning store keeps, never the credential.** The executor stores the whole payload with the record, so a token in it would sit in the product file unsealed, against [security standard rule 7.4][std-secrets], and would leave with every export and any answer that shows the record. The jobs namespace then holds no secret and needs no export codec of the [store guide](app-store.md#export). **Every list, get, history and replay answer MUST carry only the status fields the caller may read, as [rules 3.8][std-keys] and [10.2][std-logging] say,** and never the payload or the replay key's material.

**A job's end reasons, facts and line facts MUST follow [security standard rule 10.2][std-logging],** since a person reads them as the job's status.

**A keyed start's record MUST be found by the credential, of its kind and identity, the row and the key together, never by the key alone, and the credential's identifier MUST be derived on the server.** One caller's key then never answers another's job. **The admission transaction MUST bind the credential, row and key to the request's fingerprint, target and preconditions, and refuse a resend whose fingerprint differs.** The replay checks of the [API layer guide][api-guide] run before ordinary scope admission, and on the winning record when concurrent inserts meet. The original outcome is returned only to a retry that passes authentication, its row's class and scope under [rule 3.3][std-keys], and the expected-account check, from the same credential of the same kind and identity, and only as the receipt or kept refusal that [rule 3.15][std-keys] allows a replay to send. The handler's object check of [rule 3.8][std-keys] is not repeated for a replay inside the window, so an app whose object access must end inside it revokes the credential or its scope; an equal request within the advertised window runs once.

API: [`Records.ByKey`][Records] takes the credential, the row and the key, and [`Key`][Key] holds the request's fingerprint and window. The refusal of a fingerprint mismatch is not in the current release.

## Records on the change feed

**A kept start MUST commit its queued record before it acknowledges the start, and the running state, reached phases, steps, batch-line changes and the end MUST be stored.** They are product data a view re-reads after a reconnect. **Every committed change to a job, a line or a last end MUST be announced on one logged jobs kind through the store's change log, and the executor's live overlay MUST be announced on the app's unlogged source.** The overlay is what lives only in the process: the queue position, `Run.Progress` counts and the yield time. The [changefeed guide](changefeed.md#state-the-process-holds) says how that source is bumped and re-read.

**A job list MUST be built from the stored records the caller may read, with the overlay laid over them by ID.** After a bare `409 job_running`, the client reads the kind's job list and matches the scope, and the job may already have ended. A list built from the executor alone loses a job the moment it ends.

API: [`Observer`][Observer] `Moved` is called when a live count moved, and [`Executor.Live`][Executor.Live] answers the live jobs a reader merges over the stored records.

## Store maintenance jobs

**An app with a go/scheduler executor MUST run its store maintenance as the two ready-made kinds of bolttable's maintenance package, registered on that executor: the export kind, which runs the export and then the prune of the store guide's [Export](app-store.md#export), and the verify kind, which runs the verify of [Regular validation](app-store.md#regular-validation) and puts its findings in the job's end facts.** The verify only reports, as [security standard rule 8.5][std-archives] says of verify. Every bolttable app needs the export and every app with a durable namespace needs the verify, so one implementation of the kinds, their scope and their record wiring replaces a copy in each app. In an app with an executor, an Export press starts a job of the export kind, as the [app jobs guide][app-jobs]'s 8.1 says. An app with no executor runs the daily verify, and any export and prune its Export button starts, on one serialized loop of its own, so one maintenance operation runs at a time, as [Regular validation](app-store.md#regular-validation) and [Export](app-store.md#export) say, and its press answers a bodyless `202`. Who may press Export, the export's schedule and its prune are the store guide's [Export](app-store.md#export); the verify's once-a-day cadence with no setting is [Regular validation](app-store.md#regular-validation)'s.

**Both kinds MUST share the one maintenance slot the package names, and an app MUST NOT give either kind a slot of its own.** Two maintenance operations would otherwise run at once, which is what the shared slot exists to prevent. The Export button, the export schedule's timer, a manual verify and the daily timer then wait on one slot. The export and verify kinds share one named slot, so they never run at once, and a start of one kind while the other runs waits for the slot, a scheduled one included. A start whose own scope is queued or running joins it, and for the button that is jobhttp's bare `409 job_running`. A scheduled export that ends skipped or failed raises the export condition until an export publishes. One verify or export at a time, the wait for a busy slot and the join of a start whose own scope is queued or running are [security standard rule 8.5][std-archives]'s, so a nightly verify at the export's hour never cancels the export. An export that has not passed within its period raises the condition of the store guide's [Facts for conditions](app-store.md#facts-for-conditions). **The export kind's lease MUST cover the verify's worst-case run plus the export's own.** The scope's health deadline is its last moving end plus its lease, and it keeps running while the export waits for the shared slot, so a lease sized to the export alone lets an ordinary wait behind the verify trip `JobStalled`. The tests start each kind while the other runs and check it waits, then runs.

**Any store maintenance an app also offers as an `admin` key job, such as verify, list or detailed store status, MUST follow [security standard rule 8.5][std-archives], and repair is that rule's too.** An export is never a key job: its start is person-only, as the store guide's [Export](app-store.md#export) says.

API: none in the current release, which has no maintenance package. [`Executor.Deadline`][Executor.Deadline] answers a scheduled scope's last moving end plus its lease, the time an app's `<App>JobStalled` rule compares with.

## Reviewer checklist

- [ ] Job records are kept by the one shared bolttable implementation of `Records`, built for scheduler v3, and its tests run `schedulertest.Records` and `schedulertest.EndIn`.
- [ ] Until it ships, features that need durable scheduler records are deferred, and `Kept` 0 is used only where a domain row or recordless answer is the monitor.
- [ ] A kind whose work ends in its own commit calls `Run.Commit` before its write transaction, then writes the domain change and the end in one `DB.Update`.
- [ ] Where a domain row carries a run's state, that row is the only monitor, the attempt is recorded on it before the `202`, and the first open reconciles unfinished attempts.
- [ ] A kind with `Kept` 0 uses the executor's deadline base.
- [ ] Before the executor admits work, the first open, after any restore included, ends every queued or running record `interrupted`, a reopen by the same store leaves jobs alone, and a store test covers a running record, both restore selections and a second open.
- [ ] The records' namespace is durable.
- [ ] No hold is used to replace the store file while the app runs.
- [ ] Every ended record is kept 24 hours or more, each kind's retention is published, pruning waits for both retention and the replay window, and a last end is pruned only once no cadence, deadline or fresh window counts from it.
- [ ] Records are bounded per kind, and per owner where several principals start work; a new record is refused only when nothing may be pruned, after a matching resend is answered.
- [ ] History pages newest first by kind with an exact total from one snapshot, and an invalid cursor is an error the caller restarts from.
- [ ] Payloads hold credential references only (rule 7.4), so the jobs namespace needs no export codec, and record answers carry only authorized status fields (rules 3.8, 10.2).
- [ ] End reasons and facts follow rule 10.2.
- [ ] A keyed record is found by credential, row and key together, bound to the request's fingerprint, and a mismatch is refused.
- [ ] Queued records commit before the start is acknowledged. Record, line and last-end changes go on one logged jobs kind, the live overlay on the unlogged source, and lists merge the overlay over stored records.
- [ ] An app with an executor registers the maintenance package's export and verify kinds, and the verify only reports (rule 8.5). An app with no executor runs the daily verify, and any export and prune its Export button starts, on one serialized loop of its own, so one maintenance operation runs at a time.
- [ ] Both kinds share the package's one maintenance slot, never split; a start of one kind while the other runs waits for the slot, a scheduled one included, and a start whose own scope is queued or running joins it (the button's bare 409 job_running); the export's lease covers the verify's worst-case run plus its own; an export missing from its period raises the store guide's condition, and tests start each kind while the other runs and check it waits, then runs. Any `admin` key maintenance job follows rule 8.5, and the export is never a key job.

[executor]: https://github.com/cplieger/go/blob/scheduler/v2.0.0/scheduler/docs/executor.md
[app-jobs]: https://github.com/cplieger/go/blob/dev/scheduler/docs/app-jobs.md
[api-guide]: https://github.com/cplieger/go/blob/dev/httpwire/docs/app-api-layer.md
[Records]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Records
[Key]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Key
[KindSpec]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#KindSpec
[Observer]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Observer
[Run.Commit]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Run.Commit
[CloseEnd]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#CloseEnd
[Executor.Hold]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Executor.Hold
[Executor.Live]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Executor.Live
[Executor.Deadline]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#Executor.Deadline
[errors]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0#pkg-variables
[st-Records]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0/schedulertest#Records
[st-EndIn]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0/schedulertest#EndIn
[st-EndInFunc]: https://pkg.go.dev/github.com/cplieger/go/scheduler/v2@v2.0.0/schedulertest#EndInFunc
[bt-Update]: https://pkg.go.dev/github.com/cplieger/bolttable@v1.2.0#DB.Update
[std]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md
[std-secrets]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#secrets
[std-archives]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#exports-backup-and-restore
[std-keys]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#api-keys-and-scopes
[std-logging]: https://github.com/cplieger/access/blob/446302f/docs/app-security-standard.md#logging-and-what-errors-carry
[rfc2119]: https://www.rfc-editor.org/rfc/rfc2119
[rfc9110-202]: https://www.rfc-editor.org/rfc/rfc9110#section-15.3.3
[outbox]: https://microservices.io/patterns/data/transactional-outbox.html
[async]: https://learn.microsoft.com/en-us/azure/architecture/patterns/async-request-reply
[sre-cron]: https://sre.google/sre-book/distributed-periodic-scheduling/
