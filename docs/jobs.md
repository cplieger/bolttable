# Keeping an app's job records on bolttable

This guide is for the developers and reviewers of a cplieger app whose go/scheduler executor keeps a record of each job in the app's bolttable store. It settles the records half of background work: which implementation keeps the records, how a job's end commits with the work it did, when a domain row is the record instead, how the records behave across a restart, a format change and a restore, how long they are kept, what they may hold, and how they reach the live stream. It is methodology, not API reference.

The executor's own rules, what a request does, classes, slots, batches, cancel and holds, are go/scheduler's [executor page][executor]. The API rows that start, list and cancel work, the vocabulary on the wire and on screen, recurring loops, and what a retried start may do are the [app jobs guide][app-jobs]. This guide does not repeat them. The [store guide](app-store.md) covers the file the records live in, and the [changefeed guide](changefeed.md) covers how a view hears that a job moved. This guide states what go/jobs and bolttable provide and what an app wires with it. The [app security standard][std] states the rules: each rule number names the provision that governs a topic, and every applicable rule applies as the standard states it. Every requirement of this guide applies beside them.

The words MUST, SHOULD and MAY are used as [RFC 2119][rfc2119] defines them. Each rule names the API that implements it in the current release of go/scheduler or bolttable, or says that none does yet. The job records and the store maintenance kinds are go/jobs', which has no tag yet.

## One implementation of the records

**Job records MUST be kept by go/jobs, the one shared implementation of the executor's [`Records`][Records] interface over a bolttable store, built for scheduler v3, the next major version of go/scheduler, and adopted with it.** The executor's correctness rests on the store: it stamps every time from its own clock, answers a keyed resend with the stored record, keeps a dismissed line skipped, writes an end once, and keeps each scope's last end apart from the records it prunes. One implementation keeps those guarantees the same in every app, and a second copy would drift from it.

**Until that implementation is in a release, an app MUST defer the features that need durable scheduler records,** and MAY use `Kept` 0 only for work whose domain row, or whose answer with no record, already serves as its monitor ([When a domain row is the record](#when-a-domain-row-is-the-record)). The [app jobs guide][app-jobs] states the API half of the same rule.

API: none in the current release. go/jobs has no tag yet, and scheduler v3 has no stable release, so the links pin the released `scheduler/v2`.

## A job's end commits with its work

**A kind whose work ends in one commit of its own MUST call [`Run.Commit`][Run.Commit] before it opens the product write transaction, return without writing when it answers false, and then, inside one [`DB.Update`][bt-Update], close the running record and write the job's end in the same transaction as the domain change.** The domain write and the end then commit together or not at all, so a crash after the commit never leaves committed work whose record reads `interrupted`, and a crash before it never leaves an end for work that did not happen. `Run.Commit` writes the record's committing phase through the store itself, so calling it inside the app's write transaction waits on that same transaction and blocks every writer. Either write's error is returned so both roll back, and a test forces a rollback after both writes. The [transactional outbox][outbox] makes the same pairing for a state change and the message that reports it. The [executor page][executor] says how the executor keeps an end already stored.

API: the store operation that takes the app's transaction and writes the end is go/jobs', which has no tag yet. [`CloseEnd`][CloseEnd] closes a batch's open lines and bounds the end, so an end reads the same whichever path writes it.

## When a domain row is the record

**When a domain row already carries a run's state, that row MUST be the only monitor of the run, and the kind MUST keep no job record of its own.** Two records of one run disagree the moment one write lands and the other does not, and the domain row is the one the product reads.

**Before such a kind answers `202 Accepted`, it MUST record the accepted attempt durably on that row and answer the attempt's stable reference.** [RFC 9110][rfc9110-202] says a 202's representation ought to describe the request's current status and point to a status monitor, and Microsoft's [asynchronous request-reply][async] pattern gives the client the place to poll. Here the domain row is that place, and a client that saw an ambiguous start reads that attempt. A row that names only its previous run would show the old result as the new one. The response's shape is the [app jobs guide][app-jobs]'s.

**On the store's first open, the app MUST reconcile every unfinished attempt on its domain rows before it shows any as active,** because the executor's interrupt reaches only its own records, and a crash one write after the start would otherwise leave a row reading `running` for good. An attempt with an external effect follows the [API layer guide][api-guide]'s rule for reconciling it or reporting its outcome unknown. A kind with no record that promises keyed retries MUST bind the request's intent in its domain transaction.

API: a kind whose [`KindSpec`][KindSpec] `Kept` is 0 writes no record and skips `Insert`, its key included. Such a kind persists no moving end of its own, so its deadline is the executor's: with no stored end that applies, it counts from the latest of the executor's start or resume, the scope's scheduling time and its cadence change, as the [executor page][executor] says. A scheduled kind whose wait must survive a restart keeps its records.

## Across a restart, a format change and a restore

**Before the new executor admits work or serves a job read, the store's first open MUST end every queued or running record `interrupted`, whatever the cause of the open, an offline restore and a restore at first setup included, and MUST move each of its lines that had not ended to review with the reason `interrupted`.** Earlier ends and each scope's last moving end stay as they were. A record left running after a restart names work no process is doing, and resuming it silently could run it twice. Google SRE's [distributed periodic scheduling][sre-cron] chapter favours skipping a launch over risking a double launch, because a skipped launch is easier to recover from. **A later reopen by the same store instance MUST leave its executor's jobs alone,** since that executor still owns them.

**A product restore brings back the copy's jobs, lines, replay bindings and per-kind, per-scope last ends, and an accounts restore alone leaves the product's job history in place.** The restore's affected-store hooks are the [store guide](app-store.md#the-restore-hook)'s. A test that opens a new empty store for each case tests none of this, so the app's own store test SHOULD reopen a store holding a running record and read it `interrupted`, run both restore selections, and open a second time to show the jobs are left alone.

**The records' namespace MUST be durable.** Clearing it would lose every ended record a person reads and every last end the executor counts timers, deadlines and freshness windows from. The [store guide](app-store.md#namespace-kinds) says what durable means.

**An app MUST NOT hold its executor to replace its store file while it runs.** Replacing the product file is [security standard rule 8.6][std-archives]'s, and the [store guide](app-store.md#restore-is-a-host-command) covers the command.

API: the records are go/jobs', which has no tag yet. bolttable's current release has the hook such a rule runs in. A function registered with [`Live.OnOpen`][bt-OnOpen] runs at every open before any call is admitted, with the open's [`Report`][bt-Report]. Its `Cause` is `OpenReopen` for a [`Live.Reopen`][bt-Reopen] and `OpenStart` for a `Live.Open`. A `Live.Open` also reopens a handle that a failed reopen left closed, so the hook tells the store instance's first open by a flag the instance keeps, not by the cause alone. The executor's [`Hold`][Executor.Hold] remains for other maintenance.

## Bounds and history

**Every ended record MUST be kept at least 24 hours after its end, and each kind's retention MUST be published.** A person who starts work in the evening reads its end the next morning. **The store MUST prune an ended record only once both its retention and any replay window its key advertised have passed,** since pruning a record whose key is still valid turns a retry into a second run. Active records are never pruned. **A `(kind, scope)` last moving end MUST NOT be pruned while a cadence, a deadline or a fresh window counts from it.**

**Records MUST be bounded per kind, and per owner where several principals start work. A new record past a bound MUST be refused only when nothing may be pruned to make room.** Apply the [keyed replay rules](#what-a-record-may-hold) before checking capacity for a new record. A bound per kind alone lets one key with many scopes fill the kind for every other user while the 24-hour floor protects each of its records, and a refusal keeps a full store from deleting a record still in use. The refusal's code on the wire is the [app jobs guide][app-jobs]'s (1.4 and 3).

**History MUST page ended records the caller may see, newest first, filtered by kind, with a stable tie-break for equal end times, and MUST read the items, their exact offset and the exact total of the filtered set in one snapshot.** A total counted from one page, or a silent return to the first page, gives the person a history that is wrong. A next cursor is returned while matches remain. A cursor that is malformed, stale, of another kind or of the wrong direction MUST answer the invalid-cursor error, and the caller discards it and reads afresh. A job's history is the product's record of the work, read from the store like the statistics history of the [store guide](app-store.md#what-to-store).

API: [`KindSpec`][KindSpec] `Kept` (15 minutes to 400 days, so a kind sets it to 24 hours or more), [`Key`][Key] `Until` for the replay window, and [`ErrCapacity`][errors], which `Insert` answers when no record may make room. The per-owner bound is not in the current release. [`Records`][Records] `History` takes a kind, a cursor and a count and returns rows and a next cursor, with no exact total and no invalid-cursor error. Scheduler v3's history adds both. The released [`Records`][Records] contract keeps each kind and scope's last moving end apart from the records for up to 10,000 pairs, the oldest going first.

## What a record may hold

**A kept job's payload MUST be safe to store: it MUST hold a reference to any credential its owning store keeps, never the credential.** The executor stores the whole payload with the record, so a token in it would sit in the product file unsealed, against [security standard rule 7.4][std-secrets], and would leave with every export and any answer that shows the record. The jobs namespace then holds no secret and needs no export codec of the [store guide](app-store.md#export). **A list, get or history answer MUST carry only the job's status fields, and an answer or a replay MUST NOT carry the payload or the replay key's material.** [Rules 3.8 and 3.15][std-keys] and [rules 10.1 and 10.2][std-logging] govern which of those fields a caller may read, what a replay sends, and how a rejected setting is named.

**[Security standard rules 10.1 and 10.2][std-logging] govern a job's end reasons, facts and line facts,** since a person reads them as the job's status.

**A keyed start's record MUST be found by the credential, of its kind and identity, the row and the key together, never by the key alone, and the credential's identifier MUST be derived on the server.** One caller's key then never answers another's job. **The admission transaction MUST bind the credential, row and key to the request's fingerprint, target and preconditions, and refuse a resend whose fingerprint differs.** The replay checks of the [API layer guide][api-guide] run before the scheduler's scope admission and the capacity check of [Bounds and history](#bounds-and-history), and on the winning record when concurrent inserts meet. [Rule 3.15][std-keys] governs which retry may receive a kept answer, what a replay sends, the routes that keep no answer and the object check a replay skips. A retry that rule 3.15 admits within the advertised window is answered from the kept record and never starts a second run; [rule 3.3][std-keys] governs the key's scope.

API: [`Records.ByKey`][Records] takes the credential, the row and the key, and [`Key`][Key] holds the request's fingerprint and window. The refusal of a fingerprint mismatch is not in the current release.

## Records on the change feed

**A kept start MUST commit its queued record before it acknowledges the start, and the running state, reached phases, steps, batch-line changes and the end MUST be stored.** They are product data a view re-reads after a reconnect. **Every committed change to a job, a line or a last end that every principal the jobs kind's API read admits may see MUST be announced on one logged jobs kind through the store's change log, and the executor's shared live overlay MUST be announced on the app's unlogged source.** The overlay is what lives only in the process: the queue position, `Run.Progress` counts and the yield time. A job, line, last-end or overlay change that not every such principal may see MUST NOT reserve a revision on that kind: it goes instead by an addressed wake to each person who may see it, as the [changefeed guide](changefeed.md#waiters-and-per-recipient-wakes) says. In an app whose jobs are not all visible to every such principal, the jobs tables are therefore silent, and a change every such principal may see records the jobs kind's mark. The [changefeed guide](changefeed.md#state-the-process-holds) says how that source is bumped and re-read.

**A job list MUST be built from the stored records the caller may read, with the overlay laid over them by ID.** After a bare `409 job_running`, the client reads the kind's job list and matches the scope, and the job may already have ended. A list built from the executor alone loses a job the moment it ends.

API: [`Observer`][Observer] `Moved` is called when a live count moved, and [`Executor.Live`][Executor.Live] answers the live jobs a reader merges over the stored records.

## Store maintenance jobs

**An app with a go/scheduler executor MUST run its store maintenance as the two ready-made kinds of go/jobs, registered on that executor: the export kind, which runs the export and then the prune of the store guide's [Export](app-store.md#export), and, where [Regular validation](app-store.md#regular-validation) calls for a verify, the verify kind, which runs that verify and puts its findings in the job's end facts.** [Security standard rule 8.5][std-archives] governs what the verify may do. Every bolttable app needs the export and every app whose product file holds a durable namespace needs the verify, so one implementation of the kinds, their scope and their record wiring replaces a copy in each app. In an app with an executor, an Export press starts a job of the export kind, as the [app jobs guide][app-jobs]'s 8.1 says. An app with no executor runs the daily verify where Regular validation calls for one, the scheduled export and any export its Export button starts, each export with its prune, on one serialized loop of its own, so one maintenance operation runs at a time (rule 8.5). There, a press that starts a run answers `202` with no body and no job record, and the outcome lands in the store status's newest export and in the failed-export condition. A press that meets a queued or running export answers as rule 8.5 says, and the store status shows the newest export's time and outcome. Who may press Export, the export's schedule and its prune are the store guide's [Export](app-store.md#export); the verify's once-a-day cadence with no setting is [Regular validation](app-store.md#regular-validation)'s.

**Both kinds MUST share the one maintenance slot go/jobs names, and an app MUST NOT give either kind a slot of its own.** Two maintenance operations would otherwise run at once, which is what the shared slot exists to prevent. The Export button, the export schedule's timer, a manual verify and the daily timer then wait on one slot. [Security standard rule 8.5][std-archives] governs a start that finds the other kind running, a start whose own kind is queued or running, and the condition a scheduled export raises when it fails or cannot run. A manual start that joins, the button's included, answers jobhttp's bare `409 job_running`. The conditions a skipped or missed scheduled run raises, and their clearing, are the store guide's [Facts for conditions](app-store.md#facts-for-conditions). **The export kind's lease MUST cover the verify's worst-case run plus the export's own.** The scope's health deadline is its last moving end plus its lease. On a `Daily` cadence it counts from the most recent due instant at or before that end. The deadline keeps running while the export waits for the shared slot, so a lease sized to the export alone lets an ordinary wait behind the verify trip `JobStalled`. The tests start each kind while the other runs and check it waits, then runs.

**[Security standard rule 8.5][std-archives] governs which store maintenance an app may offer to an `admin` key, as a job or a read, and who may start or retry an export.** The store guide's [Export](app-store.md#export) wires the export's start.

API: the kinds are go/jobs', which has no tag yet. They do their work through bolttable's snapshot calls. `ExportTo` and `Prune` run the export and its prune, and `Published` reads the exports the published-export record holds. `NoteAttempt` records an export run's end that no job record keeps, and `Snapshot.Verify` runs the verify. bolttable's current release has none of these calls. [`Executor.Deadline`][Executor.Deadline] answers a scheduled scope's last moving end plus its lease, the time an app's `<App>JobStalled` rule compares with. In scheduler v3, a `Daily` scope counts from the most recent due instant at or before that end.

## Reviewer checklist

- [ ] [One implementation of the records](#one-implementation-of-the-records): the section's requirements.
- [ ] [A job's end commits with its work](#a-jobs-end-commits-with-its-work): the section's requirements.
- [ ] [When a domain row is the record](#when-a-domain-row-is-the-record): the section's requirements.
- [ ] [Across a restart, a format change and a restore](#across-a-restart-a-format-change-and-a-restore): the section's requirements (rule 8.6).
- [ ] [Bounds and history](#bounds-and-history): the section's requirements.
- [ ] [What a record may hold](#what-a-record-may-hold): the section's requirements (rules 3.3, 3.8, 3.15, 7.4, 10.1 and 10.2).
- [ ] [Records on the change feed](#records-on-the-change-feed): the section's requirements.
- [ ] [Store maintenance jobs](#store-maintenance-jobs): the section's requirements (rule 8.5).

[executor]: https://github.com/cplieger/go/blob/scheduler/v2.0.0/scheduler/docs/executor.md
[app-jobs]: https://github.com/cplieger/go/blob/1556c75f29dedaf3ca0fff54af31599209bbc757/scheduler/docs/app-jobs.md
[api-guide]: https://github.com/cplieger/go/blob/1556c75f29dedaf3ca0fff54af31599209bbc757/httpwire/docs/app-api-layer.md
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
[bt-Update]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#DB.Update
[bt-OnOpen]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Live.OnOpen
[bt-Report]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Report
[bt-Reopen]: https://pkg.go.dev/github.com/cplieger/bolttable/v2#Live.Reopen
[std]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md
[std-secrets]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#secrets
[std-archives]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#exports-backup-and-restore
[std-keys]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#api-keys-and-scopes
[std-logging]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#logging-and-what-errors-carry
[rfc2119]: https://www.rfc-editor.org/rfc/rfc2119
[rfc9110-202]: https://www.rfc-editor.org/rfc/rfc9110#section-15.3.3
[outbox]: https://microservices.io/patterns/data/transactional-outbox.html
[async]: https://learn.microsoft.com/en-us/azure/architecture/patterns/async-request-reply
[sre-cron]: https://sre.google/sre-book/distributed-periodic-scheduling/
