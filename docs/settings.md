# Designing an app's settings on bolttable

This guide is for the developers and reviewers of a cplieger app whose Settings page saves into a bolttable store. It settles what counts as a setting and what is product data, what stays in the environment, how the settings document is split into sections with revisions, how a section save and a conflicting save behave, how a save that checks an upstream is built, what a save answers about when it takes effect, how secrets are kept, how the document is imported and reset, what first setup's Product settings only brings back, and what the app records when a stored credential stops working. It is methodology, not API reference.

The [store guide](app-store.md) covers the files these settings live in and how they are exported and restored. How a refused credential degrades the app is the [upstreams guide][upstreams]. Rule numbers point to relevant provisions of the [app security standard][std]. Follow every applicable rule and every requirement in this guide. When this guide says what a rule requires or allows, it keeps that rule's actor, scope, timing and exceptions.

The words MUST, SHOULD and MAY are used as [RFC 2119][rfc2119] defines them. Each rule names the API that implements it in the current release of bolttable or of the go module, or says that none does yet.

**Settings MUST be kept by the one shared bolttable settings package, adopted once a release carries it, and until then an app MUST defer the settings features that need it and build no interim settings store of its own.** A second implementation would drift from the rules below and be replaced later, which is code written twice. The [jobs guide](jobs.md#one-implementation-of-the-records) states the matching rule for job records. go/jobs keeps their one shared implementation, and until it is released an app defers the features that need it. bolttable's current release has no settings package.

## What is a setting

**A value MUST be a setting only when it is written only through an authorized settings save or a settings import, over its whole lifetime.** A save that a key starts follows [security standard rule 4.6][std-who], so an `admin` key that rotates a named outbound credential at an approved destination saves a setting too. A credential the app acquires, refreshes or rotates itself, such as the token an authorization flow or an installation grants, MUST be a product row. Anything the app observes at run time about an entry, such as its last check or its upstream's reported state, MUST be a product row keyed by that entry's ID. The test is who writes the value: what a settings save decided is a setting, and what the app learns is data with its own lifecycle. Either kind MAY be edited from the Settings page.

**Every object entry in a list MUST carry a unique, immutable `id`, which MAY be a natural key the entry never changes, such as a language tag. A list of scalars MUST be a set, matched by value.** Edits, removals, clears and seal purposes then address an entry by what it is, which survives reordering and concurrent removals, as a position does not. A scalar is its own identity, so an `id` beside it would be noise. Renaming a natural key removes the entry and adds a new one, so a secret on the old entry is never carried to the new one. Kubernetes' server-side apply draws the same line: its `set` list type "applies to lists that include only scalar elements. These elements must be unique", and its `map` type keys each entry by fields whose values "must be unique in the list" ([Kubernetes][k8s-ssa]).

**A list the person edits MAY give each object entry its own secret, sealed under a purpose keyed by the entry's `id`, never its position in the list.** A position changes when an entry is removed or moved, and the seal binds the value to the path it was written at ([security standard rule 7.4][std-secrets]). A list of scalars holds no secret. Per-entry state the app writes is a product row keyed by the same `id`.

**A setting MAY be marked person-only, and a save that changes a person-only path, in either direction, MUST be a person action: an owner within a recent full sign-in, with a key's save that changes one refused `person_required` ([security standard rule 4.3][std-who]).** This guide asks that full sign-in for every person-only path; rule 4.2 asks it for some of the person-only actions it lists, such as moving a stored secret to a new destination. The mark belongs to the field, so it holds for every entry of a list under it. A save that changes no person-only path needs no person for the mark, but a person-only action of rule 4.2 still needs one, whichever field the save changes. The settings that carry it, and why, are the store guide's [Export](app-store.md#export): a key that could move the export folder or cut retention could expose or delete the exports. The save checks the full sign-in with access's `RequireRecentFullAuth`, since a step-up by an authenticator-app code alone renews a recent sign-in and is never a full sign-in (rule 4.2).

API: none in the current release. The sealing primitives are go's [`sealed.Purpose`][sealed-Purpose] and [`Sealer.SealAtRest`][sealed-SealAtRest].

## Environment or settings

**The environment and first-start initialization follow [security standard rule 7.7][std-secrets], and the privilege needed to edit a setting MUST NOT move it to the environment.** Edit privilege does not decide where a value is stored: a value that only an owner may change is still a setting, saved through the same validation and revision as every other. This departs from [Twelve-Factor][twelve-factor], which keeps every value that varies between deploys in the environment: a person-edited value gains validation, a revision and a plan when it lives in the store, and the environment keeps only what the app needs before it is reachable.

## Where each setting is stored

**Each product setting MUST live in the product file and commit in the same transaction as the product rows it changes, and each security setting MUST live in the accounts store under its write contract** (security standard rules [4.5][std-who] and [8.1][std-archives]). A product setting then never commits apart from the rows it governs. The Settings page MAY show both stores on one screen, with one save per store, since the [store guide](app-store.md#files) rules out a save that writes both files.

The export schedule, the export folder and the retention count are security settings, as the store guide's [Export](app-store.md#export) says, so they live in the accounts store. A restore of the product file then never brings one back, and Product settings only, which reads the product file's settings document alone, never carries one.

API: the accounts store is the app's own implementation of access's store contract ([Implementing the store][access-storage]), so a security setting sits beside access's records, and access's `Service.AppendLog` logs its change in the same transaction, as [security standard rule 10.4][std-logging] asks, the `Store.Update` that writes it ([App entries][access-applog]).

## Sections and revisions

**The settings document MUST be split into sections, each with its own revision, and a save MUST name the revision it was read at.** A stale edit of one section is then caught, and saves of independent sections may both commit. Two saves of different sections conflict only when one save's preparation read the section the other changed, as [The three-phase save](#the-three-phase-save) says. [Kubernetes][k8s] uses the same per-object revision, its `resourceVersion`, "so that the API server can detect lost updates".

**The document MUST stay within 1 MiB encoded and 64 sections, and a refused save MUST answer at most 100 field errors.** The byte bound keeps one save one bounded read and write whatever the number of fields, so a section listing a few hundred entries a person chose is still a setting. A list that grows with what the app observes rather than with what a person decides is product data, under the test of [What is a setting](#what-is-a-setting). The field-error bound is the one httpwire's [error envelope][hw-envelope] already keeps.

**The save MUST check the section's tag inside its write transaction, and a stale `If-Match` MUST answer 412 and change nothing.** A check made before the transaction leaves a window in which another save commits. [RFC 9110][rfc9110-ifmatch] says the server evaluates `If-Match` before performing the method, with the strong comparison, and does not perform it when the condition is false.

**The tag MUST be opaque to the client and compared byte for byte,** and it MUST change when the file is replaced, so a revision that an older file puts back never matches a tag read before. Kubernetes asks the same of its clients: resource versions "must be passed unmodified back to the server". A tag built from the store's epoch, as below, changes on every open, so after any restart every open draft's save answers 412 and takes the conflict path of [Section saves and conflicts](#section-saves-and-conflicts). That is expected, not a fault.

**A check that spans sections MUST run in the save's transaction, over the committed values of the other sections.** It then sees exactly what the save commits against. **A save that changes a section other sections depend on MUST also validate and update the components that change affects,** in the same save, so a later dependency change never leaves a running component built on its old value.

API: go's httpwire carries the wire half. An [`Endpoint`][hw-Endpoint] with `IfMatch` set takes `If-Match`, the handler receives the tag in [`Call.IfMatch`][hw-Call], and a stale tag answers `stale_version` (412). httpwire's [Tags][hw-tags] section defines a tag whose first half is [`OpenToken`][hw-OpenToken] of the store's [`DB.Epoch`][bt-Epoch], read inside the transaction, so it changes on every open. bolttable's current release has no section type.

## Section saves and conflicts

**A section save MUST replace the complete section, every list included.** The client submits every entry to keep, and an entry the save omits is removed. An omitted secret field on an entry the save keeps follows [security standard rule 7.2][std-secrets]. One rule for every save then means a deliberate removal never comes back, and a client never has to guess which omissions mean "leave it".

**A save with an object entry missing its `id`, a repeated `id`, or a repeated value in a list of scalars MUST be refused.** Entries are matched as [What is a setting](#what-is-a-setting) says, so a save that cannot name each entry once cannot say what it keeps.

**On a conflict (412), the client MUST keep the person's non-secret draft, reload the section and show the edits that overlap, and MUST ask before replaying a secret change.** The person then loses no typing and re-decides only what someone else also changed. The client MUST NOT write a typed secret to browser storage to recover a draft, because it would sit there unsealed, outside every protection the store gives it.

API: none in the current release.

## The three-phase save

A save that builds components or checks an upstream has three phases.

**Prepare MUST read its inputs from one short read snapshot and then run outside every transaction.** It copies the target section, the values of the sections it depends on and the tags of both in that one read, checks the caller's tag for the target, and ends the read before it does anything slow. Values and tags read separately can pair an old value with a newer tag that then passes the recheck. bbolt holds one write transaction at a time and warns against long read transactions ([bbolt README][bbolt]), so a network call inside a write transaction stalls every other writer, and one inside a read transaction keeps old pages from being reclaimed.

**Prepare MUST record where each credential came from before it fills in the secrets the body omits, and MUST write nothing.** It decodes the body, fills in the kept secrets, builds the section's new components and runs only read-only checks, such as a connection probe. A probe given only the filled-in candidate cannot tell a token the caller typed from one the store kept. Before any dial, prepare MUST authorize the effective destination and the credential's source, including a destination that changed through another section, such as a shared proxy: a stored secret sent to a changed destination needs the owner's recent full sign-in (security standard rule [4.2][std-who]) and stays bound to its destination (rule [7.3][std-secrets]), an `admin` key changes only what rule [4.6][std-who] allows it, and the dial passes the guard of rule [11.10][std-browser] at every redirect, retry and connection, its response body capped. Through an outbound proxy, a destination the caller selected is refused unless the proxy enforces the destination and address policy where it dials. A probe of a destination the caller supplied MUST use only a credential the caller supplied.

**Commit MUST be one write transaction that rechecks the tag of the target and of every section prepare or the validators read, runs the pure validators, applies the edit to the current document and writes it together with the product state it changes.** It preserves every section the save did not touch and checks the document's limits on the result. A dependency that changed meanwhile means the prepared components are built on stale input, so the save is refused. For an authorized `secret_retarget`, the commit rechecks its inputs and seals each kept credential again for its new destination in the same write to the store that owns it.

**Publish MUST run only after the commit, in commit order, and MUST only swap in the prepared components whose values are due now, handing the old ones to a closer that runs outside the commit callback.** Two saves then publish in the order they committed. The [transactional outbox][outbox] states the same ordering: if the transaction rolls back, nothing is sent. A commit callback must not block, write or close the store, as its doc says, so a drain or a close of the old components that waits inside it stalls every later commit's callbacks. The values of fields that take effect later stay as they are until their plan, in [The plan a save answers](#the-plan-a-save-answers), activates them.

**The save MUST own each prepared component until publish transfers it, and MUST close each unpublished component exactly once on every exit.** Prepare closes what it half built when it fails. A stale tag, a validation refusal, a confirmed rollback, a cancelled request and a later section of the same save failing to prepare all close the unpublished components. The running app owns a published component until it is replaced or the app shuts down. **Shutdown MUST stop admitting saves, wait for the publishers in flight, then wait for the closer, and only then close the store,** because closing the store waits for commit callbacks but not for work they started, and a closer that records its plan after the close gets the closed store's error.

**A failed commit whose outcome is unknown MUST follow the store guide's [unknown-commit rule](app-store.md#when-a-file-will-not-open):** the save answers that its outcome is unconfirmed and the process exits, so the client reads the result after the restart before it saves again. **At startup, the app MUST build its components from the committed settings before it admits work that uses them,** reconcile each pending plan with what took effect, and raise a condition for any feature whose component could not start. A commit that landed just before the process stopped then never leaves the app running without the component it requires.

API: [`Tx.AfterCommit`][bt-AfterCommit] runs the publish once after the commit is durable, in commit order across the file, under the limits the [store guide](app-store.md#effects-after-commit) links. It never runs after a failed run or a commit that failed or whose outcome is unknown. Only [`ErrCommitUnknown`][bt-errors] is an unknown outcome, as the store guide says. bolttable's current release has no prepare or publish types.

## The plan a save answers

**Each field MUST name the consumers that apply it, each declared live, drain or restart, and a save MUST answer a `plan` with one entry per consumer, `{subject, paths, when, facts}`: `subject` names the consumer, `paths` the changed fields it applies, and `when` is `applied` (live now), `on_drain` (once the work using the old values drains, not yet started), `draining` (its drain running, with its counts in `facts`) or `on_restart` (at the next start).** The person learns from the answer what will happen, rather than guessing from a page that looks saved. One field change can drain several consumers, each on its own schedule, so only an entry per consumer can say when the change applies. A field two consumers read appears in both entries, and an app whose every field has one consumer gets one entry per field.

**The commit MUST store each field's desired value and, for each consumer not yet live, a pending entry with the revision it targets.** Publish makes live only the values due now. A drain starts and finishes for its target revision, and its values go live and its pending entry clears only while that revision still owns the paths, so the closer of an older save never marks a newer revision applied. Restart entries take effect at startup. An entry reads `applied` only once its values are live, and settings readers are told whenever a visible pending state changes, so a second device sees the drain finish.

**A field that takes effect only at restart MUST be accepted with its plan, never refused.** Refusing it leaves the person no way to stage the change before a planned restart. The read MUST carry the entries not yet `applied`, so a reload still shows what is pending.

API: none in the current release.

## Secrets

**Every secret a setting holds MUST be sealed as [security standard rule 7.4][std-secrets] says,** and a list entry's secret is keyed as [What is a setting](#what-is-a-setting) says. How a read reports a secret, how a save keeps, replaces or clears one, and when a change to its destination needs a person are [security standard rules 7.1, 7.2 and 7.3][std-secrets]. The person action a retarget needs is httpwire's [`PersonSecretRetarget`][hw-PersonSecretRetarget] (`secret_retarget`), and a key that attempts one gets `person_required` ([rule 4.3][std-who]).

**The read MUST carry rule 7.1's `secrets` map for every secret path, unset paths included, and a save MUST validate its `clear` list as one unit under rule 7.2.** A field the save omits or sends as null keeps the existing seal for the same entry, field and destination, a seal that will not open included. **A save MUST answer `secret_changes`, keyed by each secret's ID-based field path, with `kept`, `replaced` or `cleared`, and `{}` for a section with no secrets,** so a client that cleared a token can tell it was cleared. Serializing and logging these values follows [rules 7.1 and 7.6][std-secrets] and [10.1 and 10.2][std-logging].

**A secret whose seal will not open MUST read as `unreadable` ([rule 7.1][std-secrets]) and MUST NOT fail the store's open.** The rest of the document stays usable, and the person replaces the one value.

API: [`sealed.Purpose`][sealed-Purpose], [`Sealer.SealAtRest`][sealed-SealAtRest] and [`Sealer.OpenAtRest`][sealed-OpenAtRest] seal and open a value. The refusal code `person_required` is in httpwire's catalogue. bolttable's current release has no secret field type.

How an export carries these secrets and a restore seals them again under the live key file is the store guide's [Export](app-store.md#export) and [The restore hook](app-store.md#the-restore-hook). The document's codec addresses each secret by its entry `id` and field path, as its seal purpose does.

**In an app whose owner rotates the key file, the settings store MUST take part in the offline key rotation of [security standard rule 7.5][std-secrets].** During the rotation, it leaves values sealed under the current key alone, seals each value the old key opens again under its existing purpose, and reports each path it could not open and each write that failed. A failed or incomplete pass never reports the rotation complete, and an interrupted rotation starts again from the checked copy taken before it, as rule 7.5 says. The old key retires only when every holder reports success and every retirement condition of rule 7.5 holds. API: go's [`KeyFile.Rotate`][sealed-Rotate] and [`KeyFile.Retire`][sealed-Retire] are the rotation primitives, and `Retire`'s doc says to call it once every stored value under that key is sealed again. [`Sealer.OpenAtRest`][sealed-OpenAtRest] answers `current` false for a value the previous key sealed, which marks the value to seal again. The hook through which the store re-seals, and its report of unreadable paths, are not yet in the current release.

## When a credential is refused

How a refused credential degrades the app is rules 10 and 11 of the [upstreams guide][upstreams]. This section covers the settings half: a credential the store cannot open, how the setting that holds a refused credential shows it, and what a save that replaces it does at the gate.

**A credential whose seal will not open MUST degrade only the features it serves, with a condition naming the entry,** the same as a refused one, and the app still starts under [security standard rule 12.1][std-outages]. The person then replaces one value, as [Secrets](#secrets) says, while the rest of the app runs.

**The refused-credential condition MUST be read from the gate's state for the credential the setting holds now, naming the setting's path and never its value, and the app MUST keep no refusal record of its own.** The gate files each refusal against the credential the call presented (rule 11 of the upstreams guide) and reports a stored disable from the credential's bind, before its first call, so after a restart the condition shows at once, and a late failure of a call made with a replaced credential never marks the new one refused. The condition clears when a connection test passes, which deletes the gate's record, or when a save replaces or clears the secret. **A save that replaces or removes a credential MUST forget the old credential at its gate after the commit.** The save's `secret_changes` marks it `replaced` or `cleared`, the person's fix takes effect with the save that made it, and the gate keeps no disable for a value the app no longer holds.

API: `Gate.Bind(ctx, credential)` checks the stored disables from `callgate/v1.0.0-dev.9`; `Gate.Probe` is the connection test. The forget writes the gate's disable store, so the save's closer runs it after the commit, never inside the commit callback, as [The three-phase save](#the-three-phase-save) says. Which callgate call forgets the credential, and what a failed forget leaves, is the upstreams guide's [rule 10](https://github.com/cplieger/go/blob/dev/callgate/docs/app-upstreams.md#10-a-refused-credential-stops-only-what-it-serves). The condition's words are the app's own, as the [store guide](app-store.md#facts-for-conditions) says of every store fact.

## Import and export of the document

**Every app on bolttable MUST offer a settings import after first setup, in one shape: an Import settings action in the Data section of Settings.** Its use is carrying settings to another installation. It does not undo a bad save, because every credential arrives unset. It reads the product settings document from a recorded export in the export folder, through the same routine as first setup's [Product settings only](#product-settings-only-at-first-setup), and nothing is uploaded. It is never a restore of the store file, which the [store guide](app-store.md#export-and-restore) keeps offline.

**A settings import MUST be one save of the product file's whole settings document, through the same validators, phases and tags as any save.** The source is read through the read-only staged open that Product settings only uses.

**The Import settings action MUST be person-only: an owner within a recent full sign-in, with a key refused before admission.** An import can point every upstream at a new destination, and moving a stored secret to a new destination needs an owner's recent full sign-in ([security standard rule 4.2][std-who]), so this guide asks that full sign-in for the whole import.

**The settings package MUST enforce three limits by construction, on both import entry points, this action and Product settings only:**

1. Each member the schema marks `host` keeps its live value, or takes its schema default where it has none, so no import installs host authority, as [security standard rule 8.5][std-archives] forbids a restore to.
2. Each member the schema marks `starts` arrives at zero, so a schedule an import brings arrives off.
3. Only a store of the product file mounts the import row. access's accounts store mounts none, so a security setting is never imported.

**The Import settings action MUST use one shared picker over the store's export list, `snapshot.exports`.** An export in the installation's record of published exports ([rule 8.5][std-archives]) can be picked. Any other export is shown greyed out with "Restore with the host command". **The confirmation MUST be bound to the export's SHA-256 digest and MUST list every setting that arrives unset or off.** A file changed after the owner looked is then never the one imported, as [rule 8.7][std-archives] says of first setup, and the owner sees what to set again.

**The import MUST carry the tag of each target section from a current read of the target, keyed by section, never the tags saved in the export.** An export's tags never match once the target has been reopened. An HTTP `If-Match` list matches any one of its tags ([RFC 9110][rfc9110-ifmatch]), so it cannot test every section at once, and the tags travel in the body.

**The import MUST prepare the complete proposed document, and its one write transaction MUST compare every target tag (first setup's Product settings only, below, takes none), validate every section against the final proposed values, apply the dependent product writes and advance each changed revision.** Checking each section against the other sections' old values can pass an invalid pair or refuse a valid one. One stale tag answers 412 for the whole import. **Every secret MUST arrive unset, whatever the export holds,** and no secret of the export is installed, sealed or logged; at first setup, the archive check (below) decodes the secret-bearing namespaces only to check the export. The export carries secrets decrypted so that a restore can seal them again, but it may be old, and a credential it holds may since have been revoked or pointed elsewhere. Each credential then reads `not_set` ([security standard rule 7.1][std-secrets]) until the person enters it, in a save that rule 7.2 governs and that binds it to its destination as rule 7.3 says.

**There is no export of the settings document alone.** The settings travel inside the store's export, in the export folder, with no download, as the store guide's [Export](app-store.md#export) says.

**A settings reset MUST write the document's validated defaults in place, under its current section tags and field authorizations, with its dependent writes and its plan in the same transaction.** It keeps unrelated product rows and the accounts store. A reset of the settings is never `store reset` of the [store guide](app-store.md#restore-is-a-host-command), which installs an empty file.

API: none in the current release. bolttable's current release has no settings package. The import row in the settings package's `Endpoints`, the `host` and `starts` marks and the export list `snapshot.exports` are planned, not yet released.

### Product settings only at first setup

**First setup's Product settings only MUST be a settings import into a fresh installation with a newly enrolled owner, never a restore.** It reads the product file's settings document out of an export in the export folder through a read-only staged open, which runs the same checks as `store check-archive` and installs nothing, and imports it as one save through the validators, person check and phases every import runs. It reads only an export the store guide's [Restore at first setup](app-store.md#restore-at-first-setup) lists as restorable, checks custody again on the handle it reads, and its confirmation carries the export's digest, as [security standard rule 8.7][std-archives] says. The person check reads the session first-user setup signed the new owner in with, which access logs as a full sign-in (`signed_in`), so the import runs within that recent full sign-in. It takes no tag, since no screen read precedes it, and still advances every revision. Accounts, sessions, keys, factors and proxy trust are never imported, because they live in the accounts store and the import reads only the product file's settings. Secrets arrive unset, and the three limits above hold. **Every person-only setting that starts work MUST be marked `starts`, so limit 2 brings it off until the owner turns it on.** The export schedule records no producer ID here, so it stays off until the owner turns it on in the new installation, as the store guide's [Export](app-store.md#export) says. A replacement machine then reuses its preferences without an old account set reviving a revoked key, or an old schedule writing secrets to a folder that has since been shared.

**Before the owner confirms, the setup screen MUST show what each choice brings back,** read from the export's own list of the namespaces it carries and what it left out: the settings that return, the connections that will need a credential, the data the app fetches again, and the records only a full restore brings back. **The app's documentation MUST name each local-only record a rescan cannot recreate as lost under Product settings only.** The export stays in place, so the owner can still restore it whole later.

**An app whose settings cannot stand without its accounts or its credentials, such as a binding that names an account, MUST NOT offer Product settings only, and offers a full restore alone.** An import that leaves a setting pointing at something that never comes back starts the app half configured.

API: none in the current release.

## Reviewer checklist

- [ ] The app keeps its settings in the shared bolttable settings package, or defers the settings features that need it, and builds no interim settings store.
- [ ] Every setting is written only by an authorized save or an import, a key's save under rule 4.6. Acquired, refreshed or rotated credentials and runtime observations are product rows keyed by entry ID.
- [ ] Every object entry in a list carries a unique immutable `id`, which may be a natural key; a list of scalars is a set matched by value.
- [ ] Each list entry's secret is sealed under a purpose keyed by its `id`, never its index (rule 7.4), and no list of scalars holds a secret.
- [ ] A person-only path changes only through a person action, in either direction, and a key's save that changes one answers `person_required` (rule 4.3). A save that moves a stored secret to a new destination needs a person whatever field it changes (rule 4.2). The export settings the store guide names carry the mark.
- [ ] The environment and first-start initialization follow rule 7.7, and no setting moved to the environment because only an owner may edit it.
- [ ] Product settings commit with the product rows they change. Security settings, the export schedule, folder and retention count among them, live in the accounts store under its contract (rules 4.5, 8.1), each change logged in its transaction (rule 10.4). Each save writes one store.
- [ ] Each section has its own revision. The tag is checked inside the write transaction, a stale `If-Match` answers 412 and changes nothing, and the tag changes when the file is replaced. A 412 after a restart is expected.
- [ ] The document stays within 1 MiB encoded and 64 sections, and a refused save answers at most 100 field errors.
- [ ] Cross-section checks run in the save's transaction, and a save that changes a dependency updates the components it affects.
- [ ] A section save replaces the whole section, and an omitted entry is removed. A missing or repeated `id`, or a repeated value in a list of scalars, is refused.
- [ ] On conflict the client keeps the non-secret draft, shows overlapping edits, asks before replaying a secret, and never writes a typed secret to browser storage.
- [ ] Prepare reads its inputs and their tags from one read snapshot, runs outside every transaction, writes nothing, records each credential's source before filling kept secrets, and authorizes the destination and credential source before any dial.
- [ ] Commit rechecks the target's and every dependency's tag, applies the edit to the current document and keeps untouched sections. Publish runs after commit in commit order, swaps in only values due now, and hands the old components to a closer outside the commit callback.
- [ ] Each unpublished component is closed exactly once on every exit. Shutdown stops saves, waits for publishers and the closer, then closes the store.
- [ ] An unknown commit is answered unconfirmed and exits. Startup builds components from committed settings before admitting work and raises a condition for any that could not start.
- [ ] Each field names its consumers, each live, drain or restart. The `plan` has one `{subject, paths, when, facts}` entry per consumer, a pending entry is cleared only by its own revision, and readers are told when a pending state changes. A restart-only field is accepted with its plan.
- [ ] The read carries the `secrets` map for every secret path, the `clear` list is validated as one unit, and a save answers `secret_changes` per path.
- [ ] A secret whose seal will not open reads `unreadable` and never fails the open. In an app that rotates its key file, rotation reports unreadable paths and failed writes, and an incomplete pass never certifies completion.
- [ ] A credential whose seal will not open degrades only what it serves, with a condition naming the entry, and the app still starts (rule 12.1). The refused-credential condition is read from the gate's state for the credential the setting holds now, naming the path, with no refusal record of the app's own, and a replacing or clearing save forgets the old credential at its gate after the commit.
- [ ] Every app offers the Import settings action in the Data section of Settings, owner-only within a recent full sign-in (rule 4.2) with a key refused before admission (rule 4.3). It is one whole-document save of the product file's settings, read from a recorded export in the export folder, with per-section tags from a current read, validated against the final document in one write, and every secret arrives unset.
- [ ] On both import entry points each `host` member keeps its live value or default, each `starts` member arrives at zero, and only a product-file store mounts the row, so security settings are never imported and, as rule 8.5 says of a restore, no import installs host authority.
- [ ] The import uses the shared picker over `snapshot.exports`, an unrecorded export greyed out with "Restore with the host command", and the confirmation is bound to the export's SHA-256 digest and lists every setting that arrives unset or off.
- [ ] No row exports or downloads the settings document alone, and a settings reset writes validated defaults in place.
- [ ] Product settings only is a settings import into a fresh installation with a newly enrolled owner, under the session setup signed that owner in with: no accounts data and no export setting, every secret unset, every person-only switch that starts work off. The screen shows what each choice brings back, the docs name the local-only records it loses, and an app whose settings need their accounts or credentials offers a full restore alone.
- [ ] The settings read, save, probe and rotation are checked against rules 4.3, 4.6, 7.1 to 7.6, 10.1, 10.2 and 11.10.

[std]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md
[std-who]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#who-may-do-what
[std-secrets]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#secrets
[std-archives]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#exports-backup-and-restore
[std-browser]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#the-browser
[std-outages]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#outages-and-store-failure
[bt-Epoch]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#DB.Epoch
[bt-AfterCommit]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#Tx.AfterCommit
[bt-errors]: https://pkg.go.dev/github.com/cplieger/bolttable/v2@v2.0.0-dev.1#pkg-variables
[std-logging]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/app-security-standard.md#logging-and-what-errors-carry
[access-storage]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/storage.md
[access-applog]: https://github.com/cplieger/access/blob/ee5dbb1c/docs/security-log.md#app-entries
[hw-Endpoint]: https://pkg.go.dev/github.com/cplieger/go/httpwire@v1.0.0-dev.19#Endpoint
[hw-Call]: https://pkg.go.dev/github.com/cplieger/go/httpwire@v1.0.0-dev.19#Call
[hw-OpenToken]: https://pkg.go.dev/github.com/cplieger/go/httpwire@v1.0.0-dev.19#OpenToken
[hw-PersonSecretRetarget]: https://pkg.go.dev/github.com/cplieger/go/httpwire@v1.0.0-dev.19#PersonSecretRetarget
[hw-tags]: https://github.com/cplieger/go/blob/httpwire/v1.0.0-dev.19/httpwire/docs/wire.md#tags
[hw-envelope]: https://github.com/cplieger/go/blob/httpwire/v1.0.0-dev.19/httpwire/docs/wire.md#the-error-envelope
[upstreams]: https://github.com/cplieger/go/blob/dev/callgate/docs/app-upstreams.md
[sealed-Purpose]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#Purpose
[sealed-SealAtRest]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#Sealer.SealAtRest
[sealed-OpenAtRest]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#Sealer.OpenAtRest
[sealed-Rotate]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#KeyFile.Rotate
[sealed-Retire]: https://pkg.go.dev/github.com/cplieger/go/sealed@v1.0.0-dev.6#KeyFile.Retire
[rfc2119]: https://www.rfc-editor.org/rfc/rfc2119
[rfc9110-ifmatch]: https://www.rfc-editor.org/rfc/rfc9110#section-13.1.1
[k8s]: https://kubernetes.io/docs/reference/using-api/api-concepts/
[k8s-ssa]: https://kubernetes.io/docs/reference/using-api/server-side-apply/#merge-strategy
[twelve-factor]: https://12factor.net/config
[bbolt]: https://github.com/etcd-io/bbolt/blob/main/README.md
[outbox]: https://microservices.io/patterns/data/transactional-outbox.html
