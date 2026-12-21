# Designing an app's change feed on bolttable

This guide is for the developers and reviewers of a cplieger app that keeps its web views, or a waiter outside the browser, current with the state in its bolttable store. It settles the server and app half of the change feed: which state becomes a kind, what a source is in the app, why a frame carries no data, whether an app offers a catch-up, what one answers and when it answers `full`, how state the running process holds is announced, how a wake for one recipient is addressed, and what the app's guard checks on a stream. It is methodology, not API reference.

The wire and the browser half are go/sse's [change feed page][feed]: the `changed` and `listening` frames, the `Feed-Position` header, the client's rules for applying frames, every path to a seed, sharing one stream between tabs, and the lockstep rule. This guide does not repeat them. The [store guide](app-store.md) covers the file the feed reads. Rule numbers point to relevant provisions of the [app security standard][std]. Follow every applicable rule and every requirement in this guide. When this guide says what a rule requires or allows, it keeps that rule's actor, scope, timing and exceptions.

The words MUST, SHOULD and MAY are used as [RFC 2119][rfc2119] defines them. Each rule names the API that implements it in the current release of bolttable or of the go module, or says that none does yet. bolttable's current release has no change feed package and no read of its change log, so an app builds its feed from the changes [`Options.OnCommit`][bt-Options] delivers and go/sse's hub and encoders.

## Frames carry kinds, never data

**A frame for a logged source MUST name the kinds a commit touched and the source's revision after it, and a frame MUST NOT carry row data.** An addressed wake carries no position or floor ([Waiters and per-recipient wakes](#waiters-and-per-recipient-wakes)). A view that hears a kind changed re-reads it through the API, so the feed has one read path, the same checks and the same shape as every other read. [Fowler][fowler] describes the same event notification: an event carries little more than an id and a link back to a source that can be asked for more. A frame with data would need its own access check and its own shape, and would drift from the read it duplicates.

**Every kind MUST have an API read that returns its rows with the position taken before the read, and the read's position and rows MUST come from one read transaction.** The client's coverage rule depends on a position that is never above what the read shows, as the [feed page][feed-listen] explains. One transaction gives a revision and rows that agree.

**Each kind SHOULD be the unit one view re-reads,** a set of tables a screen shows together, and a kind MUST map to the tables whose writes announce it by their prefixes. A kind finer than a view sends reads no screen asked for, and a kind coarser than one re-reads rows the commit never touched.

**A table whose writes no view shows, such as the app's own bookkeeping, SHOULD be silent,** so its writes reserve no revision and wake no client.

**Each table that is not silent MUST be claimed by exactly one logged kind, and each view MUST declare every kind it depends on.** A write to a table no kind claims reserves a revision that no view re-reads, and a view that leaves out a kind it reads stays stale when only that kind moves.

**Every subject a commit records MUST name a row** of a table the API reads, either by writing that table or by touching the row's subject. **A durable write that changes what a view shows without naming one row, such as a change to an unread count, MUST record a mark that one logged kind claims.** An unlogged source is only for state the process holds ([State the process holds](#state-the-process-holds)) and for addressed wakes ([Waiters and per-recipient wakes](#waiters-and-per-recipient-wakes)). **A repair or any break in the log's continuity that spans a whole source MUST invalidate every kind of that source,** so a catch-up that crosses it answers `full`.

API: a write to a table that is not silent, [`Tx.Touch`][bt-Touch] with a row's [`Table.Subject`][bt-TableSubject], and [`Tx.Mark`][bt-Mark] each record one [`Change`][bt-Change] per transaction, and a mark reserves a revision even when the transaction wrote nothing. [`TableOptions.Silent`][bt-TableOptions] keeps a table's writes off the log, and [`Schema.Tables`][bt-Tables] lists each table's prefix and whether it is silent. The current release has no read of the head revision, which arrives with the change feed's reads in a later development tag. go/sse's [feedwire][feedwire] encodes the frames and the header.

## The source and its epoch

**The store's epoch MUST identify the open file inside the app, and the epoch on the wire MUST be per readable view and source, never the store's epoch itself.** Two callers whose views of one source differ hold seeds of different contents, so a seed from one view must never look current in another. A wire epoch is drawn again when the file opens, when the app loses the continuity of what it published, and when the wire revision would pass its limit, and the server sends `listening` under the new epoch before any new change. A client holding a position from an earlier epoch then re-reads every kind of that source, as the [feed page][feed-paths] lists. A stored epoch would survive a restore and let an old revision match a new file. No restore replaces a file the app holds open: the host command runs while the app is stopped, and the restore at first setup closes the accounts store it opened to check the setup token before the install and opens the restored files after it ([store guide](app-store.md#restore-at-first-setup)). A file's epoch therefore changes only when the process opens it.

**A change of the caller's view, broader or narrower, MUST end its streams.** The reconnect lands in the new view, whose epochs differ, so every position it holds answers `full` and every kind is seeded again. A late answer from the old epoch is discarded.

API: [`DB.Epoch`][bt-Epoch], or [`Live.Epoch`][bt-LiveEpoch] for a store held through one handle, identifies the open file. The current release has no per-view wire epoch.

## The catch-up and the full answer

**An app MAY offer no catch-up.** Every kind is then a signal: on a reconnect, the client lists no logged source and re-reads each view whose position is below its kind's floor in `listening`, as the [feed page][feed-apply] says for a source with no log. A Kubernetes watch started with no resource version works the same way: its "Get State and Start at Most Recent" semantic begins with a synthetic `ADDED` event for every object and then sends the changes after it ([Kubernetes][k8s]). An app whose views are cheap to read again saves the catch-up row and its log scan. The rules below bind an app that offers one. An unlogged source never has a catch-up: its kinds are re-read in full on every connect, as [State the process holds](#state-the-process-holds) says.

**A reconnecting client's catch-up MUST be answered from the change log after the revision it names, and MUST answer `full` when the log cannot answer.** The log cannot answer when the client's epoch is not the source's, when a change after its revision was trimmed, or when its revision is above the head. The client then re-reads each kind it holds. [Kubernetes][k8s] uses the same shape: a watch resumes from the client's last resource version, and when that history is gone the server answers 410 Gone and the client starts again from a fresh list. Answering `full` is always safe, and a partial answer from a gap is never.

**The catch-up MUST compare the epoch itself before it reads the log.** The log knows its own revisions and nothing of an earlier file's.

**In an app that offers a catch-up, the log's retention SHOULD cover the reconnect gap the app expects,** such as a laptop waking or a proxy restarting, so an ordinary reconnect is caught up and not re-read in full. A Kubernetes cluster on etcd 3 keeps five minutes of changes by default. The retention is a count of changes, so an app sizes it from its commit rate.

**A catch-up MAY answer `full` when its changes would cost more to send than reading the kinds again,** since the client treats both answers as correct.

**A catch-up MUST take its upper bound and scan every log page it needs in one read transaction, collecting the changes of every kind the caller asked for and may read, up to the position it returns.** A page with no change for the caller's kinds does not end the scan while more changes follow. If the scan cannot show it covered every requested kind, it answers `full` or fails, and only the subscriptions a successful answer covers move forward. Stamping a first page with the head would move a kind past a change that only a later page holds.

**A full read answered in pages MUST carry the revision of the read that produced its first page, and the client MUST set its position only after it applied the last page.** Later pages may show newer rows, and a later frame then delivers again what moved meanwhile, so the client converges.

**A catch-up and the stream MUST send each caller only the events it could read over the API, checked per event against its current principal ([security standard rule 3.11][std-keys]).** A kind is the unit the feed filters, so each kind MUST name the API read whose access it shares, and each event of a kind is checked against that read's access for the caller's current principal. An app that relays access's `accounts` events on the feed admits each one with access's `Service.AdmitsSecurityLog` at delivery, replay and resync until access filters those events itself, as rule 3.11 says.

**A row kind's changes, removed keys included, MUST go whole to every principal of each view that holds the kind, and a fact about one recipient MUST NOT ride in a frame or an answer that others share.** A commit that deletes a row or moves it to another recipient leaves no row from which to look up the old audience after the commit, so the feed never looks one up. A kind whose rows differ per person is therefore a feed kind only in an app with one person, as [Waiters and per-recipient wakes](#waiters-and-per-recipient-wakes) says.

API: none in the current release. The change log's reads and its retention arrive in a later development tag, so an app on the current release offers no catch-up.

## Publishing after commit

**A frame MUST be published only after its commit, in commit order, and the commit hook MUST hand it to the hub without waiting on any client.** A frame for a rolled-back transaction would send views to re-read a change that never happened, and the [transactional outbox][outbox] states the same: if the transaction rolls back, nothing is sent. A feed frame needs no outbox row: a client the hub drops for a full buffer reconnects, and its catch-up from the committed log recovers the frame.

API: [`Options.OnCommit`][bt-Options] receives each committed change in revision order and must not block. go/sse's [`Hub.Publish`][sse-Publish] fans a frame out without blocking and drops a client whose buffer is full. A [`Change`][bt-Change] with `Reserved` set names no subject. A `ReservedGap` covers revisions whose `OnCommit` never ran after an unknown commit, which is a break in the log's continuity that invalidates every kind of the source.

**The app's tests MUST publish the largest frame it can build through a hub configured as the app's, before it serves.** `Hub.Publish` refuses an event whose name is invalid, whose data is not UTF-8 or whose encoded frame is above its size limit, and a refused frame reaches no connection. The kinds are the app's own fixed names, so a refusal is a build fault a test catches. **If encoding or publishing still fails after a commit, the app MUST log the fault and end the affected streams,** so each reconnects with a fresh authorized seed rather than waiting for a later frame of the same kind that may never come.

## State the process holds

**State that is the running process's own, such as a host's presence or a run's progress, MAY be on the feed as an unlogged source.** That source has no durable revision and no catch-up. State the process holds in memory has no log to catch up from, so a fresh read is the only correct resume, as a Kubernetes list is after a 410.

**Each pass of an unlogged source MUST make its state readable before it bumps the parts that changed.** A read of an unlogged source carries no position, and the client re-reads the kind on every frame that names it. A bump that lands during a read then makes the client read again, by the [feed page][feed-apply]'s rules.

**On every connect and reconnect, successful resumes included, the server MUST tell the client to re-read each unlogged kind it holds in full.** A run that ends while a reconnecting client's read is in flight otherwise leaves the client showing it running, with no later bump to correct it.

**An app SHOULD have one unlogged source for the state its process holds, bumped once per pass with the parts that changed.** One source keeps one full read per reconnect for all of the process's own state, and a bump per pass bounds the frames a busy loop sends.

**State the process can answer again MUST NOT be written to the store only to give it a revision.** The store holds what neither an upstream nor the process can answer again ([store guide](app-store.md#what-to-store)), and a write per pass would grow the file and the log to save one read per reconnect.

**The app's client code MUST list, in one place, each kind of its unlogged source and the views that reload on it.** A reviewer then sees which screens re-read in full on every reconnect. The client re-reads such a kind once per coalescing window, as the [feed page][feed-apply] says.

API: none in the current release. go/sse's pinned wire has no `listening` member that asks for a full read, so this rule waits on the change feed package.

## Waiters and per-recipient wakes

**A waiter outside the browser MAY long-poll a row over the same feed,** waking when a frame names the row's kind and then reading the row. Polling suits a client that cannot hold a callback endpoint, as Microsoft's [asynchronous request-reply][async] pattern says, and one feed keeps one source of wakes. The process that publishes the wakes holds each wait in memory, and **shutting the server down MUST cancel every held wait rather than wait out its timeout,** so the held requests return before the store closes. Go's [`Server.Shutdown`][http-Shutdown] cancels no handler: it waits for every active connection to go idle, and a held wait stays active until its timeout. [`Server.RegisterOnShutdown`][http-RegisterOnShutdown] registers a function that `Shutdown` calls, which can cancel the waits.

**Each wait MUST register the authenticated recipient's topic first, then read the recipient's durable inbox or delivery position, and return at once if the wait's condition already holds.** Otherwise it keeps that registration while it waits and checks again on a wake or a timeout, and after a disconnect it registers and reads again. A message that lands just before the waiter subscribes is then found by the read, not missed until the next one.

**Every change a recipient's inbox view shows MUST be announced to that view, and a wake whose condition is narrower than the view, such as one that skips muted messages, MUST use a wake topic of its own.** A muted message still changes an open inbox, and it must not wake an agent.

**A wake is a signal, not state. It MAY ride an unlogged source of its own, such as an `inbox` source with kind `messages`,** because the waiter's durable read after it registers is its resume.

**A wake meant for one recipient MUST be published to that recipient's topic, and the connection's scope MUST come from its authenticated identity, never from a scope the client names.** A frame on the shared topic would wake every waiter, and a client that picks its own topic could listen for another's wakes. After the commit, the app publishes one frame on each woken identity's topic. **For a commit that deletes a row or moves it to another recipient, the write transaction MUST compute the old and the new recipients before the row changes,** and the app wakes both topics after the commit.

**Every connection to a hub that carries private wakes MUST be given an explicit scope derived on the server, every private publish MUST name a recipient topic that is not empty, and a publish whose recipient cannot be resolved MUST be refused.** On go/sse's hub a bare `Serve`, the zero `Scope` and `WithTopic("")` receive every event, and an event with an empty topic is a broadcast. A broadcast on such a hub MAY carry only kinds every connection on it may read, and the route MUST NOT take a scope from the client. No client scope header or scope change has any effect.

API: go/sse's [`WithTopic`][sse-WithTopic] and [`WithScope`][sse-WithScope] set the connection's scope on the server, [`Topics`][sse-Topics] with no topic is the scope of a connection entitled only to broadcasts, and [`Event`][sse-Event]'s `Topic` addresses a published frame. [`WithRequestScope`][sse-WithRequestScope] takes the scope from the client's header, and its [`Hub.ScopeHandler`][sse-ScopeHandler] judges only who owns the connection, never the topics asked for, so a per-recipient wake MUST NOT be scoped through either.

**A kind whose rows differ per person within one access shape MUST be a feed kind only in an app with one person. In an app with several people, a change to one person's data MUST be announced by an addressed wake on that person's topic. The wake MUST carry no position or floor and MUST move no counter, head or mark that another connection reads. The reader re-reads its personal view on the wake and on every reconnect.** A frame names no rows, but a revision, floor or position another connection reads would still tell that reader when someone else's data changed. The app's tests check that a write only B can see changes nothing A observes.

API: none in the current release. The planned change feed package will publish a wake after commit and hold an in-process waiter until a wake, its timeout or shutdown. go/sse from `sse/v3` `v3.0.0-dev.6` gives each grant its own audience, with its own epoch, offsets and replay: a connection served with [`Hub.Serve(w, r, grant)`][sse3-Serve] and a grant from [`sse.Topics(...)`][sse3-Topics] derived on the server, so a wake published on A's topic moves only the audiences whose grant holds that topic.

## When a stream ends

When a stream ends and whether a poll counts as activity is [security standard rule 2.10][std-sessions]. **The app's guard MUST run on every path that writes to a stream: delivery, replay, `listening`, resync, commands and keepalives.** It rechecks the principal as rule [2.10][std-sessions] says, before each event, on every replay, resync and stream command, and at least once per the shortest keepalive interval the app's streams use. It checks each event it sends against what the principal may read now, as rule [3.11][std-keys] asks for a key and this guide asks for every caller. A key that still verifies may have lost access to a kind while its frame waits in the queue. **A change of the readable view MUST end the stream,** which discards the old queue, and the reconnect is scoped anew, as [The source and its epoch](#the-source-and-its-epoch) says. The app's tests exercise the real guard with a credential narrowed while it stays valid and a frame queued, and again across a replay.

API: at the pinned release, go/sse's hub writes a queued frame and replays without checking the principal again, and it runs [`WithOnConnect`][sse-WithOnConnect] after the replay. The per-event check is the app guard's until go/sse makes it.

## Reviewer checklist

- [ ] No frame carries row data. Every kind has an API read whose position and rows come from one read transaction.
- [ ] Each table that is not silent is claimed by one logged kind, and each view declares every kind it reads. Bookkeeping tables are silent.
- [ ] Every recorded subject names a row the API reads, a rowless durable change records a mark a logged kind claims, and a source-wide repair invalidates every kind of the source.
- [ ] The store's epoch identifies the open file. The wire epoch is per view and source and is never stored. A view change ends the stream.
- [ ] The app offers a catch-up or treats every kind as a signal re-read below its floor. A catch-up checks the epoch first, scans every page it needs in one read transaction, answers `full` when coverage is not shown, and moves only the subscriptions it covered. A paged full read carries its first page's revision.
- [ ] In an app with a catch-up, the log's retention covers the reconnect gap the app expects.
- [ ] The catch-up and the stream send each caller only the events it could read over the API, checked per event against its current principal (rule 3.11), each kind names the API read whose access it shares, and row changes, removed keys included, go whole to every principal of the view.
- [ ] Frames publish after commit, in commit order, from a hook that never blocks. A test publishes the largest frame through the app's hub, and a failed publish after commit ends the affected streams.
- [ ] An unlogged source holds only the process's state or addressed wakes. The process's own state is on one unlogged source whose reads carry no position. It is re-read in full on every connect and on every frame that names its kind, and never written to the store to gain a revision.
- [ ] The client lists, in one place, each unlogged kind and the views that reload on it.
- [ ] A wait registers first, then reads the durable inbox, and repeats both after a disconnect. A narrower wake has its own topic. Shutting the server down cancels every held wait rather than waiting out its timeout.
- [ ] A per-recipient wake goes to the recipient's topic, and a delete or move wakes the old and new recipients. Every connection on a hub with private wakes has an explicit server scope, private publishes name a topic, and a scope the client names has no effect.
- [ ] A kind whose rows differ per person is a feed kind only in a one-person app. Elsewhere a change to one person's data is an addressed wake on that person's topic that carries no position or floor and moves nothing another connection reads, the reader re-reads its view on the wake and on every reconnect, and a test shows a write only B can see changes nothing A observes.
- [ ] The app's guard runs on every stream write path. It rechecks the principal before each event, on every replay, resync and stream command and at least once per the shortest keepalive interval (rule 2.10), checks each event sent to any caller against what it may read now (rule 3.11 for a key), and a change of the readable view ends the stream. Tests use a narrowed valid credential with a queued frame, at delivery and across a replay.

[feed]: https://github.com/cplieger/go/blob/sse/v2.3.0-dev.28/sse/docs/feed.md
[feed-listen]: https://github.com/cplieger/go/blob/sse/v2.3.0-dev.28/sse/docs/feed.md#listen-first-read-second
[feed-apply]: https://github.com/cplieger/go/blob/sse/v2.3.0-dev.28/sse/docs/feed.md#how-the-client-applies-frames
[feed-paths]: https://github.com/cplieger/go/blob/sse/v2.3.0-dev.28/sse/docs/feed.md#every-path-to-a-seed-and-a-stream-position
[feedwire]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28/feedwire
[std]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md
[std-sessions]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#sessions-and-cookies
[std-keys]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#api-keys-and-scopes
[bt-Change]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Change
[bt-Epoch]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DB.Epoch
[bt-LiveEpoch]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Live.Epoch
[bt-Mark]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Tx.Mark
[bt-Options]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Options
[bt-TableOptions]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#TableOptions
[bt-TableSubject]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Table.Subject
[bt-Touch]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Tx.Touch
[bt-Tables]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Schema.Tables
[sse-Event]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#Event
[sse-Publish]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#Hub.Publish
[sse-ScopeHandler]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#Hub.ScopeHandler
[sse-Topics]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#Topics
[sse-WithOnConnect]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#WithOnConnect
[sse-WithTopic]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#WithTopic
[sse-WithScope]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#WithScope
[sse-WithRequestScope]: https://pkg.go.dev/github.com/cplieger/go/sse/v2@v2.3.0-dev.28#WithRequestScope
[sse3-Serve]: https://pkg.go.dev/github.com/cplieger/go/sse/v3@v3.0.0-dev.6#Hub.Serve
[sse3-Topics]: https://pkg.go.dev/github.com/cplieger/go/sse/v3@v3.0.0-dev.6#Topics
[http-Shutdown]: https://pkg.go.dev/net/http#Server.Shutdown
[http-RegisterOnShutdown]: https://pkg.go.dev/net/http#Server.RegisterOnShutdown
[rfc2119]: https://www.rfc-editor.org/rfc/rfc2119
[fowler]: https://martinfowler.com/articles/201701-event-driven.html
[k8s]: https://kubernetes.io/docs/reference/using-api/api-concepts/
[outbox]: https://microservices.io/patterns/data/transactional-outbox.html
[async]: https://learn.microsoft.com/en-us/azure/architecture/patterns/async-request-reply
