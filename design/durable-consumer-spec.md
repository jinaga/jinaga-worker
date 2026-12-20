# jinaga-worker: durable consumer specification

Status: accepted, unimplemented. Supersedes the placeholder surface on `main`.

This is the implementation contract for the package proposed in
[jinaga/jinaga.js#251][251]. It assumes the design argument in that RFC and its
third comment ("The contract as merged") rather than restating it, and records
the decisions that were left open there.

Requires `jinaga` at or above the floor of the peer dependency range
`package.json` declares, the release carrying both the row-stream seam from
[#250][250] and the bounded subscribe from [#282][282].

Every structure here is answerable to
[the constitution](../.claude/skills/degrees-of-freedom/degrees-of-freedom-constitution.md). Section 10
records the evaluation and the compromises.

[251]: https://github.com/jinaga/jinaga.js/issues/251
[250]: https://github.com/jinaga/jinaga.js/issues/250
[249]: https://github.com/jinaga/jinaga.js/issues/249
[282]: https://github.com/jinaga/jinaga.js/pull/282

---

## 1. What this package is

A durable consumer runs a reconciliation loop, not a queue. Its outstanding work
is a specification:

```
invitations where not exists InvitationMirrored
              and not exists InvitationQuarantined
```

Progress lives in the fact graph. A row leaves the outstanding set when a fact
is written about it — a completion on the happy path, a quarantine on the
failure path. There is no cursor, no offset, and no state outside the graph that
a restart has to recover.

### Division of responsibility

| The library owns | The application owns |
| --- | --- |
| Discovery: the stream and the backstop sweep, deduplicated on `rowHash` | The specification, including both `notExists` conditions |
| Dispatch: off the notification turn, under a concurrency limit and a timeout | The handler, and the type of the completion fact it returns |
| Asserting the completion and quarantine facts the callbacks return | The quarantine fact type and its meaning |
| Retry pacing and attempt accounting | Deciding what non-progress means operationally |
| Diagnosing non-progress and reporting it | Process supervision |
| Draining on shutdown | — |

The library composes no fact of its own. It asserts exactly what a callback
returns, through the application's model and under the worker principal's
authorization rules. Holding the write is what lets the declared fact type be
checked against the specification before a row is dispatched (§2.2).

### Non-goals

- **Not a queue.** No ordering, no offsets, no exactly-once.
- **No in-process supervision.** `withTimeout` abandons a wait but cannot cancel
  work, so a restarting supervisor would accumulate a zombie handler per
  restart. Supervision belongs to the orchestrator (RFC, "Supervision").
- **No nested consumers.** One consumer per layer; a parent's completion fact is
  what makes a child's stage eligible (RFC, "One consumer per layer").

---

## 2. API

Two rules shape this surface, both from the constitution:

- **Every option has exactly one home.** No setting appears on both the worker
  and a consumer, so there is no precedence rule to remember and no pair of
  values to keep consistent by hand (Art. 4, 8).
- **The consumer set is fixed at construction.** Consumers are passed to
  `createWorker`, so the set is complete before the worker exists and the
  lifecycle has one shape (Art. 3).

```ts
import { Jinaga, SpecificationOf, SpecificationRow } from "jinaga";

export function defineConsumer<
    T extends unknown[], U,
    C extends readonly [{ type: string }, ...{ type: string }[]],
    Q extends { type: string } = never
>(options: ConsumerOptions<T, U, C, Q>): Consumer;

export function createWorker(j: Jinaga, options: WorkerOptions): Worker;

export interface Worker {
    /** Subscribe, sweep, and begin dispatching. */
    start(): Promise<void>;
    /** Stop discovery, drain in-flight work to a deadline, release feeds. */
    stop(): Promise<StopReport>;
    /** A snapshot for a health or metrics endpoint. */
    status(): WorkerStatus;
}
```

### 2.1 Worker options — what is shared across consumers

```ts
export interface WorkerOptions {
    consumers: readonly Consumer[];
    limiter?: Limiter;             // default new Limiter(8), shared by every consumer
    startTimeoutMs?: number;       // no default; absent leaves start() unbounded
    shutdownTimeoutMs?: number;    // 30_000
    onNoProgress?: (event: NoProgressEvent) => void | Promise<void>;
    logger?: Logger;
}
```

Nothing here can be set per consumer. `onNoProgress` is the worker's alone, and
the event names the consumer it came from, so a per-consumer reaction is a
`switch` in one handler.

### 2.2 Consumer options — what genuinely varies per consumer

```ts
type LiteralType<C extends { type: string }> =
    string extends C["type"] ? never : C["type"];

export interface CompletionConstructor<C extends { type: string }> {
    new (...args: never[]): C;
    Type: LiteralType<C>;
}

export type Completions<C extends readonly { type: string }[]> = {
    readonly [I in keyof C]: CompletionConstructor<C[I]>;
};

export interface ConsumerOptions<
    T extends unknown[], U,
    C extends readonly [{ type: string }, ...{ type: string }[]],
    Q extends { type: string } = never
> {
    name: string;
    specification: SpecificationOf<T, U>;
    givens: T;
    completes: Completions<C>;
    handle: (row: SpecificationRow<U>) => Promise<NoInfer<C[number]>>;
    quarantine?: {
        produces: CompletionConstructor<Q>;
        fact: (row: SpecificationRow<U>, event: NoProgressEvent<U>) => Promise<Q>;
    };

    limiter?: Limiter;             // a private budget instead of the worker's shared one
    retry?: RetryPolicy;           // default { maxAttempts: 5, baseMs: 1_000, capMs: 30_000 }
    sweepIntervalMs?: number;      // 60_000
    handlerTimeoutMs?: number;     // 30_000
    capacity?: number;             // 1024 (DEFAULT_ROW_STREAM_CAPACITY)
}

/** Retry policy is a value the loop reads, not branches inside it. */
export interface RetryPolicy {
    readonly maxAttempts: number;
    readonly baseMs: number;
    readonly capMs: number;
}
```

`givens` is a tuple, not a rest parameter, because it sits in an options object;
its type is the specification's own `T`, so passing too few givens is a compile
error. `subscribeRows` and `queryRows` take them variadically, and the library
spreads.

`handle` returns the completion fact and the library asserts it (§3.4).
`completes` is a non-empty tuple of the constructors of the facts it returns,
and it is not derivable from `handle` (Art. 2): a closure's return value cannot
be read statically, and the types are erased at runtime. It is the one value
that carries those facts' identities to declaration time, which is where the
check has to happen to be worth anything.

A queue with one terminal outcome spells it `[X]`; a review queue that retires a
row when an application is approved and when it is rejected spells it `[X, Y]`.
That is the one spelling for any number of types (Art. 4, §10.1 question 3).
`completes` is the only place `C` is inferred from, and `NoInfer` keeps
`handle`'s return out of inference, so a handler that returns a fact outside the
declared set is a compile error whether or not the caller writes the type
arguments. An empty tuple, a constructor whose `type` widened to `string`, and a
handler that resolves without a fact are compile errors too. `defineConsumer`
throws for each declared type the specification does not retire a row on, and
names that type.

`Type: LiteralType<C>` is what survives erasure. It carries each erased type's
literal into a value `defineConsumer` compares against the specification's
inverses, so a specification with no `notExists` on a declared completion fact
is rejected before a single row is dispatched. It also rejects a fact class
whose `type` widened to `string` — the declaration in which nothing could be
checked.
The discipline it requires is jinaga's own documented idiom:

```ts
class InvitationMirrored {
    static Type = "Blog.Invitation.Mirrored" as const;
    type = InvitationMirrored.Type;
    constructor(public invitation: Invitation) {}
}
```

`quarantine` is a group because a constructor with no factory, and a factory
with no constructor, are states the problem does not contain; grouping them
removes both (Art. 1, 3). The asymmetry with
`completes`/`handle` is not an inconsistency: those two are each required, so
there is no invalid pair to remove and nothing for a group to buy.

A consumer's `limiter` is not another spelling of the worker's. The worker's is
the shared budget; a consumer's replaces it with a private one. They mean
different things, so both are kept.

### 2.3 Events

`kind` and `error` are one axis, not two. A `failed` event always carries the
rejection; a `stalled` event has no error to carry, because the completion fact
was stored. Modelled as a union, neither `{ kind: "stalled", error }` nor
`{ kind: "failed" }` can be constructed (Art. 3).

The four members `stalled` carries beyond the shared ones are on that same
axis. They describe a completion fact, and a `failed` row has none, so they
belong to one arm of the union (Art. 3).

```ts
export type NoProgressEvent<U = unknown> = FailedEvent<U> | StalledEvent<U>;

interface NoProgress<U> {
    consumer: string;
    result: U;                     // the row's projection, as the handler saw it
    rowHash: string;
    attempts: number;
    elapsedMs: number;             // first attempt to exhaustion
    quarantineDepth: number;       // rows this consumer holds quarantined, including this one
}

export interface FailedEvent<U = unknown> extends NoProgress<U> {
    kind: "failed";
    error: unknown;                // the last rejection
}

export interface StalledEvent<U = unknown> extends NoProgress<U> {
    kind: "stalled";
    completionType: string;            // the type of the fact the exhausting attempt stored
    declaredTypes: readonly string[];  // the types declared in `completes`
    retiringTypes: readonly string[];  // the types the specification retires a row on
    completionHash: string;            // the fact stored by the attempt that exhausted the row
}
```

### 2.4 Reporting

```ts
export interface StopReport {
    drained: number;               // handlers that settled within the deadline
    abandoned: number;             // still running when stop() resolved
}

export interface WorkerStatus {
    consumers: readonly ConsumerStatus[];
}

export interface ConsumerStatus {
    name: string;
    givenHash: string;
    dispatching: number;
    waiting: number;
    completed: number;
    quarantined: number;
    dropped: number;               // RowStream.dropped — read through, never copied
    sweepInFlight?: { since: Date };
    sweepFailures: number;         // failed passes since the last successful one
    lastSweep?: { at: Date; size: number };
    lastSweepFailure?: { at: Date; error: unknown };
}

/** Shared concurrency budget. One instance bounds several consumers together. */
export class Limiter {
    constructor(max: number);
    run<T>(fn: () => Promise<T>): Promise<T>;
    readonly inFlight: number;
    readonly waiting: number;
}
```

Every row count in `ConsumerStatus` is computed on call by tallying the
row-state map in §3.3. None is maintained incrementally, so none can drift from
the state it describes (Art. 2). The sweep fields are primitive state instead:
the map records phases of rows and says nothing about the passes that offered
them, so neither a consecutive-failure count nor the last failure is derivable
from it (§10.1, row 2).

`sweepInFlight` names the pass that has not settled yet, which is what the other
two sweep fields cannot say: each reports a pass that has ended, so a read still
in flight leaves both of them as old as itself. One optional carries the start,
because a pending pass without a start is not a state the problem contains, and
it is separate from the other two because a consumer can have a pass pending and
either, both or neither of them (Art. 3).

`lastSweep` is one optional, because an `at` without a `size` is not a state the
problem contains. `lastSweepFailure` is a second optional beside it rather than
a member of it: a consumer that has swept and never failed has a `lastSweep` and
no failure, and one whose every pass has failed has the reverse, so both
absences are states the problem contains (Art. 3).

### 2.5 The shape of a worker

```ts
// Illustration: the second consumer's options are elided, so this block is not
// compiled against the shipped types the way the blocks above it are.
const invitations = defineConsumer({
    name: "invitation-mirror",
    specification: outstandingInvitations,
    givens: [tenant],
    completes: [InvitationMirrored],
    handle: async row => {
        await repo.upsertInvitation(pool, row.result, j.hash(row.result));
        return new InvitationMirrored(row.result);
    },
    quarantine: {
        produces: InvitationQuarantined,
        fact: async (row, e) =>
            new InvitationQuarantined(row.result, describe(e), new Date()),
    },
});

const attendees = defineConsumer({ name: "attendee-mirror", /* the next layer */ });

const worker = createWorker(j, {
    consumers: [invitations, attendees],
    limiter: new Limiter(8),                   // below Pool({ max: 10 })
    startTimeoutMs: 10_000,                    // this boot path waits no longer
    onNoProgress: e => {
        if (e.kind === "stalled") health.fail(`${e.consumer} stalled on ${e.rowHash}`);
        else logger.warn({ ...e, error: e.error }, "quarantined");
    },
});

await worker.start();
process.on("SIGTERM", async () => { await worker.stop(); await pool.end(); });
```

This process serves a health endpoint, so its boot is bounded: `start()` settles
within ten seconds either way, rather than holding the routes that answer
without the replicator behind one that may never answer. `startTimeoutMs` is a
worker option, and §6 gives it and its absent default; §3.1 gives the two
rejections and what each is worth doing about.

---

## 3. The loop

### 3.1 Start

Per consumer, in order:

1. Compute the given hash (`j.hash` of each given, joined) and **log it**. A
   given that differs by any field after a restart sends both discovery paths
   silently empty; this line is the only way an operator sees it.
2. `await j.subscribeRows(specification, ...givens, { capacity, feedTimeoutMs })`.
   The library installs listeners before it reads, delivers the current rows and
   every later change through one iterator, and dedupes the startup window
   itself. There is no second call to order correctly.
3. Begin iterating the stream, and schedule the backstop sweep.

`start()` resolves when every consumer's stream is running.

`startTimeoutMs` bounds the whole call. The deadline is one instant computed
when `start()` is entered, and each consumer's `feedTimeoutMs` is what remains
of it when that consumer's turn comes, so the number a caller sets is the wall
clock the boot path spends. With no bound set, no `feedTimeoutMs` is passed and
each subscribe waits as long as the replicator takes.

`start()` rejects three ways, and a caller is expected to branch on them.

- **`DistributionDeniedError`** — the specification is not authorized. It is
  structural: it will not self-heal, and a worker not authorized for its own
  specification should fail to start rather than idle. Restarting repeats the
  denial until somebody changes a distribution rule.
- **`HttpError`** — the replicator answered the subscribe with 401 after
  reauthentication, or refused a feed's stream with 403. jinaga raises it and it
  reaches the caller unwrapped, with the status in `statusCode`. It repeats
  until somebody changes the worker's credentials or a distribution rule.
- **`FeedTimeoutError`** — the replicator did not answer inside
  `startTimeoutMs`, which usually resolves on its own. jinaga raises it and it
  reaches the caller unwrapped. This package's `TimeoutError` means one thing:
  the `withTimeout` of §3.4 expiring on a handler that outran
  `handlerTimeoutMs`.

A rejection leaves nothing running. Every stream is stopped and every sweep
timer is cleared — the path a structural denial already takes — and the consumer
whose subscribe expired was released by jinaga. The worker is spent: a caller
who wants to retry builds a new one.

### 3.2 Discovery

Two paths, one execution path, deduplicated on `rowHash`:

- **The stream** — `operation: "added"` offers a row; `operation: "removed"`
  retracts one.
- **The sweep** — `queryRows`, at most one pass at a time, attempted every
  `sweepIntervalMs`, offering every row it returns. A tick that finds a pass
  pending skips, and the first tick after that pass settles reads again.

Neither executes anything. Both funnel into one admission gate.

A pass that fails offers nothing and retracts nothing, and does not end the
series. It is counted, and the failure kept, because the row counts cannot show
it: a backstop that has stopped recovering anything looks from the map exactly
like one with nothing to recover. `status()` reports both (§2.4). A pass whose
read outlives discovery is neither: it offers nothing and it reports nothing.

Both of those fields report a pass that has ended, so a pass still reading is in
neither. `status()` names it while it reads, and the age an operator reads off it
is the age of that read (§2.4).

### 3.3 Row state

One map per consumer, `Map<rowHash, RowState>`. A row is admitted for dispatch
if and only if the map holds no entry for its `rowHash` — one lookup, not an
intersection of several sets.

```ts
type RowState<U> =
    | { phase: "dispatching"; row: SpecificationRow<U>; attempts: number; firstAttemptAt: number }
    | { phase: "waiting";     row: SpecificationRow<U>; attempts: number; firstAttemptAt: number; retryAt: number }
    | { phase: "completed";   row: SpecificationRow<U>; attempts: number; firstAttemptAt: number; completionHash: string; completionType: string }
    | { phase: "quarantined"; row: SpecificationRow<U> };
```

Four phases for four situations (Art. 1, 3). `attempts` and `firstAttemptAt` are
on the phases where they govern something: the attempt limit, and the elapsed
time a non-progress report carries. A row reaches exhaustion from `dispatching`
and from `completed` alike, so both carry them, and a quarantined row is never
attempted again and never reported again, so it carries neither. `completed`
means the completion fact is in the store, and `completionHash` names it: the
write's own answer, hashed where it returns, so a row that cycles through
`dispatching` again carries the fact of its latest attempt rather than an
earlier one. `completionType` is that same answer's type, which is what lets a
`stalled` report say which of the declared decisions the handler took (§3.7). The attempt covers the handler and the assertion together (§3.4),
so a handler that returns a fact the store rejects leaves the row `waiting`.

| From | Event | To |
| --- | --- | --- |
| *absent* | admitted from either discovery path | `dispatching` |
| `dispatching` | the completion fact is stored | `completed` |
| `dispatching` | the attempt rejects or times out, `attempts < maxAttempts` | `waiting` |
| `dispatching` | the attempt rejects or times out, `attempts = maxAttempts` | `quarantined`, after `quarantine` and one `failed` event |
| `waiting` | `retryAt` reached | `dispatching` |
| `completed` | a sweep still returns the row, `attempts < maxAttempts` | `dispatching` |
| `completed` | a sweep still returns the row, `attempts = maxAttempts` | `quarantined`, after `quarantine` and one `stalled` event |
| *any* | `removed` change, or a sweep omits the row | *absent* |

Memory is bounded by the outstanding set, not by throughput: every entry is
keyed by a row that is still outstanding, and the last row of the table releases
it when the row leaves. A `removed` change is the exact acknowledgement — but an
advisory one, since removals dispatch through the same abandonable listener path
as additions. Nothing waits on it.

It is advisory in a second way. Nothing orders changes across two saves whose
re-checks overlap (§5): the first save's re-check can read before the second
save lands, the second's re-check emits `removed`, and the first save's `added`
arrives behind it. The `removed` clears the entry, and the `added` behind it
finds no entry and is admitted. Handler idempotence is what makes that safe,
and this is the second source of duplicate dispatch alongside the abandoned
timeout of §3.4. The same sequence can re-admit a `quarantined` row, because
`removed` clears from any phase: suppression holds against the sweep, which is
the operational path, and a stale addition costs one further attempt.

### 3.4 Dispatch

Dispatch never happens on the notification turn. The stream's listener only
enqueues (the library owns it), and the consumer's own turn does the work:

```
acquire a slot from the limiter
  attempt = withTimeout(handle(row).then(fact => j.fact(fact)), handlerTimeoutMs)
release the slot            // released before any backoff wait, not held across it
```

The library asserts the fact the handler returns. `handlerTimeoutMs` bounds the
handler and that write together, because the attempt is not done until the fact
is stored; a rejection from either is a rejection of the attempt.

A timeout counts as a rejection. The abandoned handler keeps running —
JavaScript offers no way to cancel it — which is one of the two reasons the
handler contract demands idempotence. The other is the stale addition of §3.3.

### 3.5 Retry

The loop reads the policy; it does not embed one. Given `RetryPolicy`, the wait
before the next dispatch is

```
delay = min(policy.capMs, policy.baseMs * 2 ** (attempts - 1)) * jitter(0.5 … 1.0)
```

The slot is released during the wait. With the default policy a row exhausts
five attempts in roughly 15–30 seconds, so a transient outage does not wait a
full sweep interval and time-to-quarantine stays predictable.

### 3.6 Exhaustion

On either transition into `quarantined`, in this order:

1. `await withTimeout(quarantine.fact(row, event).then(f => j.fact(f)), handlerTimeoutMs)`,
   when the group is supplied. As in §3.4, the bound covers the callback and the
   write together.
2. Move the row to `quarantined`, **whether or not step 1 succeeded**. A factory
   that throws, or a write the store rejects, must not put the row back in
   circulation; the failure is logged and the event still fires.
3. Emit `onNoProgress` once, bounded by `handlerTimeoutMs`, so the callback
   cannot wedge the loop it exists to report on.

Thereafter the row is skipped on every sweep, and on every addition but the
stale one of §3.3. The `quarantined` phase is the library's record of that
suppression and nothing more: a restart clears the map. What survives a restart
is the quarantine fact, and only a consumer that declares one has it — a
consumer that declines the group retries the row in the next process, forever
(§4).

### 3.7 Non-progress

Two diagnoses, opposite responses:

- **`failed`** — the attempt rejected `maxAttempts` times: the handler rejected,
  or the completion fact it returned was rejected by the replicator's
  authorization rules. Operational, usually transient. Quarantine and let a
  restart retry. An authorization denial reaches the event as its `error`,
  because the library performs that write and sees the rejection.
- **`stalled`** — the completion fact was *stored* `maxAttempts` times and a
  subsequent `queryRows` still contains the `rowHash`. A programming error that
  will not resolve on its own: the fact carries a declared type, so it was
  written against a predecessor the specification does not read, and the row
  goes on matching its own outstanding set. SIGTERM is an honest response.

`stalled` is decided by the sweep, never by the absence of a removal
notification — the `completed` rows of §3.3's table. The event carries
`completionType`, `declaredTypes`, `retiringTypes` and `completionHash`, which
state the case precisely: `completionType` is the type the exhausting attempt
stored, and it is one of the declared types and among the retiring types, so
the shape of the specification is right and the fact was written, and the hash
is the fact to resolve to see which row it retired. The exhaustion log carries the
same members, so that reading is greppable without an `onNoProgress` handler.

### 3.8 Stop

```
1. stop() every stream and cancel every sweep timer   — discovery ends
2. admit nothing new; drop every `waiting` row
3. await `dispatching` handlers, up to shutdownTimeoutMs
4. resolve with { drained, abandoned }
```

A row that finishes has its completion fact stored and is clean. Rows past the
deadline are abandoned, still running, and redelivered after a restart —
at-least-once holds either way. A wedged handler cannot hold the process open
past the deadline.

---

## 4. The quarantine pattern

**Read this before deploying a worker.** The library calls back when a row has
exhausted its attempts, and asserts the fact the callback returns. The fact type
and the specification condition are the application's. A consumer that declares
no `quarantine` group gets no callback, and its poison rows are suppressed in
memory for the life of one process and re-attempted by the next one, forever.
That is the documented consequence of declining the pattern, not a defect.

### 4.1 Define the fact

```ts
class InvitationQuarantined {
    static Type = "Blog.Invitation.Quarantined" as const;
    type = InvitationQuarantined.Type;
    constructor(
        public invitation: Invitation,
        public reason: string,
        public quarantinedAt: Date
    ) {}
}
```

### 4.2 Put it in the specification

The outstanding set must exclude it, or the row never leaves and the consumer
reports `stalled` about its own quarantine:

```ts
const outstandingInvitations = model.given(Tenant).match((tenant, facts) =>
    facts.ofType(Invitation)
        .join(i => i.tenant, tenant)
        .notExists(i => facts.ofType(InvitationMirrored)
            .join(m => m.invitation, i))
        .notExists(i => facts.ofType(InvitationQuarantined)
            .join(q => q.invitation, i))
);
```

### 4.3 Return it from the callback

```ts
quarantine: {
    produces: InvitationQuarantined,
    fact: async (row, e) =>
        new InvitationQuarantined(row.result, describe(e), new Date()),
}
```

`produces` is what `defineConsumer` matches against the `notExists` of §4.2. A
group whose fact type the specification does not exclude is refused there, at
declaration, before the consumer reaches a worker.

### 4.4 Model release as a successor

Quarantine records a decision about a possibly transient failure in immutable
storage, so releasing one is its own fact, and the condition becomes "no
*unreleased* quarantine":

```ts
class InvitationQuarantineReleased {
    static Type = "Blog.Invitation.Quarantined.Released" as const;
    type = InvitationQuarantineReleased.Type;
    constructor(public quarantined: InvitationQuarantined) {}
}

.notExists(i => facts.ofType(InvitationQuarantined)
    .join(q => q.invitation, i)
    .notExists(q => facts.ofType(InvitationQuarantineReleased)
        .join(r => r.quarantined, q)))
```

The operator needs a way to write that fact. Building one is part of adopting
the pattern.

### 4.5 What it buys

- A poison row leaves the outstanding set **permanently**, so the head of the
  backlog is never blocked.
- Quarantine survives restart instead of being retried forever.
- A second worker does not re-attempt what this one gave up on.

### 4.6 Authorization

The worker's principal must be authorized to write both the completion fact and
the quarantine fact. A denial on the completion rejects the attempt and surfaces
as `failed` carrying the rejection (§3.7). A denial on the quarantine leaves the
row quarantined in memory only, logged at step 2 of §3.6, so the next process
attempts it again.

### 4.7 Name the premises of a completion

A consumer's specification usually carries a `notExists`, and on a replica a
`notExists` is provisional: the fact that would have excluded the row may exist
somewhere this replica has not heard from. The handler decides anyway, and the
completion fact it writes is permanent. So the completion fact records what the
decision rested on.

**A completion fact takes as predecessors the facts bound by the row's
positive-polarity matches that a later fact can overturn the decision through.**
A tenant is frozen while a `TenantFrozen` carries no `TenantFreezeLifted`, and
an invitation to a frozen tenant is withdrawn rather than mirrored. The
`TenantFrozen` is the premise. A `TenantFreezeLifted` that arrives afterwards is
a successor of that exact fact, so naming the premise in the withdrawal puts the
contradiction one hop from the decision: visible in history, and selectable by a
compensating specification.

```ts
class TenantFrozen {
    static Type = "Blog.Tenant.Frozen" as const;
    type = TenantFrozen.Type;
    constructor(public tenant: Tenant, public frozenAt: Date) {}
}

class TenantFreezeLifted {
    static Type = "Blog.Tenant.Frozen.Lifted" as const;
    type = TenantFreezeLifted.Type;
    constructor(public frozen: TenantFrozen) {}
}

class InvitationWithdrawn {
    static Type = "Blog.Invitation.Withdrawn" as const;
    type = InvitationWithdrawn.Type;
    constructor(
        public invitation: Invitation,
        public frozen: TenantFrozen
    ) {}
}
```

The premise has to reach the handler, so the specification binds it as a label
and projects it beside the row's own fact:

```ts
const invitationsToWithdraw = model.given(Tenant).match((tenant, facts) =>
    facts.ofType(TenantFrozen)
        .join(frozen => frozen.tenant, tenant)
        .notExists(frozen => facts.ofType(TenantFreezeLifted)
            .join(lifted => lifted.frozen, frozen))
        .selectMany(frozen => facts.ofType(Invitation)
            .join(invitation => invitation.tenant, tenant)
            .notExists(invitation => facts.ofType(InvitationWithdrawn)
                .join(withdrawn => withdrawn.invitation, invitation))
            .select(invitation => ({ invitation, frozen })))
);

handle: async row =>
    new InvitationWithdrawn(row.result.invitation, row.result.frozen)
```

**An absence is not a predecessor.** A top-level `notExists` witness — the
`TenantFreezeLifted` above — is already a successor of the row's own facts, so a
compensating specification selects it with no new predecessors. There is nothing
to model for an absence and no placeholder to stand in for one.

**A decision that must be unique needs a single writer that serializes
decisions.** An authorization rule decides who may write a fact, not how many
get written: the same principal on two replicas, or a retry after a timeout,
writes two facts and both are authorized.

**Naming premises has a cost.** The premise is a label of the row, so a subject
that more than one premise satisfies is offered once per premise, and each of
those rows can write a decision for it. A handler that reads a premise outside
`row.result` can also write a different fact on a repeat of one row, which
content addressing does not collapse.

**Each decision is its own completion type, and its fields carry detail of that
decision.** What follows an approval and what follows a rejection are different
processes. Each one is a specification that joins to the decision it continues
from and selects it by type, so a decision with a continuation of its own is a
type of its own. Declaring a tuple of completion types is what makes that
possible (§9, decision 9). A field holds detail — the time the decision was
taken, the reviewer who took it, the reason it was taken — and the type holds
the decision.

The rest of the consumer reads a decision the same way. The specification
excludes the row with one `notExists` per decision type, `defineConsumer`
checks each declared type against the specification's retiring types, and a
`stalled` event reports the decision in `completionType` (§2.3).

**The handler's outcome is a function of what it read.** A handler whose
consumer declares more than one completion type returns the same type on every
attempt for the same row. Otherwise a re-run of one row stores
`ApplicationRejected` after `ApplicationApproved` is already in the store; both
facts are permanent, the row stays retired, and its history carries
two contradictory decisions. That is the whole requirement, because the type
holds the decision: two attempts that write one type with different fields
leave one decision on the record, which is what §3.3 already expects of
`completionHash` when it names the fact of a row's latest attempt.

---

## 5. Constraints inherited from jinaga

These are not this package's choices. They are properties of the platform that
its documentation must carry, because every one of them is silent when violated.

- **The given must be byte-stable across restarts.** `RowObserver` hashes it once
  and filters every notification against it; a drifting given goes silently
  empty. A given derived from `beginSingleUse` will not work. Log the hash.
- **Purge conditions are checked on every read and subscribe.** A specification
  over a purgeable fact type must carry the purge condition's `notExists`, or
  every sweep throws.
- **Each change is a transition of the result, decided one save at a time, and
  nothing is ordered across saves.** A change is decided by reading the result
  from the replica's own graph, so after one save's notifications, when no other
  save's re-check overlaps them, the rows the stream has offered and not
  withdrawn are exactly what a read returns. Within one save the delivery order
  decides nothing, and a row whose source fact and completion fact arrive in the
  same save is in the result at neither boundary, so that save produces no change
  for it. Across two saves whose re-checks
  overlap there is no order: the first save's re-check can read before the
  second save lands, so an `added` can arrive behind the `removed` that retired
  its row. This loop is order-insensitive by construction rather than by
  compensation. Still, never infer "the parent completed before this child
  appeared" from delivery order, and see §3.3 for the one place the absence of
  order is visible to the row-state map.
- **Nested projections are not observed.** Only root-path inverses are
  registered, so a projected collection is a snapshot from when the row's own
  notification fired. Do not project a collection a handler needs current; make
  it a layer with its own consumer. This, with a parent's completion fact being
  what makes a child's stage eligible, is the mechanical reason for one consumer
  per layer.
- **Distribution splits loud and silent.** A structural denial throws
  (`DistributionDeniedError`, `reactive: false`), and the worker should fail to
  start. A `reactive: true` diagnostic is the subscription race and self-heals
  once the authorizing fact arrives — it must never be treated as fatal, but it
  should be logged, or a worker that is not yet authorized looks exactly like a
  worker with no work. Register `j.onDistributionDiagnostic` at startup and
  deduplicate per `(feed, code)`.
- **A refusal after start is quiet.** A running feed stream answered 403, or 401
  after reauthentication, stops. A read answered the same way returns what the
  replica holds, so the sweep succeeds and `status()` records it as a success. A
  401 at registration reports a `not-authenticated` diagnostic, which the worker
  logs as an error once.

---

## 6. Defaults

| Option | Home | Default | Why |
| --- | --- | --- | --- |
| `limiter` | worker | `new Limiter(8)` | One budget for the whole worker, sized just under the process's real connection pool. Adding a consumer must not raise total pressure. |
| `startTimeoutMs` | worker | none | The wall clock a boot path spends before it starts serving. Absent, the subscribe stays pending and that same call is answered when the replicator returns: the waiting is the retry, and nothing is torn down or rebuilt. That recovery is what the shapes which do not await `start()` — the right shape for a service with routes of its own — run on. A cold start against a large candidate set can also legitimately take minutes. |
| `shutdownTimeoutMs` | worker | 30_000 | Typically the orchestrator's grace period before SIGKILL. |
| `retry.maxAttempts` | consumer | 5 | |
| `retry.baseMs` | consumer | 1_000 | |
| `retry.capMs` | consumer | 30_000 | Five attempts land in 15–30s, well inside one sweep. |
| `sweepIntervalMs` | consumer | 60_000 | The backstop is cheap against a near-empty set and is only a latency floor for dropped notifications. |
| `handlerTimeoutMs` | consumer | 30_000 | Matches `listenerTimeoutMs` from [#249][249]. |
| `capacity` | consumer | 1024 | `DEFAULT_ROW_STREAM_CAPACITY`. Only the hint path is bounded; rows from a read are never dropped. |

No option appears in two rows of the *Home* column. That is the property to
preserve when this table grows.

---

## 7. Tests

`JinagaTest.create({ model })` exercises the same seam and the same read, so no
replicator is needed. Two rules from jinaga.js's `contributing.md` apply: no
arbitrary timeouts, and test at the level of the mechanism — a green end-to-end
run does not establish that a feed decomposition or a distribution rule works
against a real replicator.

Each of these pins a decision above, and should fail if that decision is
reverted:

- delivers the backlog and later arrivals exactly once
- does not dispatch from inside the notification (no `observable_notify_reentrant`)
- re-attempts a rejected row on backoff and stops at `retry.maxAttempts`
- releases the limiter slot while waiting to retry
- asserts the fact the handler returns, once per successful attempt
- rejects at `defineConsumer` a specification with no `notExists` on a declared type in `completes`, for each position in the tuple, and one with no `notExists` on a declared `quarantine.produces.Type`
- retires a row through each declared type, when the handler returns a fact of that type
- refuses a handler returning a fact outside the declared set, under inference and with the type arguments written out
- reports `failed`, carrying the rejection, when the completion fact is rejected
- calls `quarantine.fact` exactly once when attempts are exhausted, and asserts what it returns
- quarantines even when `quarantine.fact` throws, and when its assertion is rejected
- skips a quarantined row on every later sweep, and emits `onNoProgress` once
- reports `stalled` when the completion fact is stored and a later sweep still returns the row
- clears row state when a row leaves the set by either path
- dispatches a row once when its `added` arrives after its `removed`
- bounds total in-flight work across several consumers by one shared limiter
- `stop()` drains settled handlers and reports the abandoned count
- a timed-out handler counts as a rejection, not as progress
- counts consecutive sweep failures, keeps the last one beside the last successful pass, and clears the count on the next success
- starts no second pass while one is pending, and reads again on the first tick after it settles
- reports the pending pass's start while it reads, and nothing once it settles either way
- `status()` counts agree with the row-state map after every transition above

The last one is the constitution's Article 2 as an executable check: if a count
can disagree with the map, it was being maintained rather than derived.

---

## 8. Out of scope

- **Sharding.** Bounding the outstanding set by construction is the
  application's job — one consumer per shard, each with its own given. The
  library only makes it expressible: the row methods take multiple givens.
- **A bounded read.** Withdrawn in the RFC's paging comment: a limit bounds the
  last and cheapest stage, "any N" without an order blocks the queue head, a
  cursor is unsound for `exists(parent completion)` composition, and an optional
  parameter type-checks while lying to the caller.
- **A durable local store.** A server-side client gets a `MemoryStore`, so the
  sweep is an unindexed interpretation. A SQL-backed store is the mitigation and
  it needs [#252][252] first, which is why that issue gates scale rather than
  this package.

[252]: https://github.com/jinaga/jinaga.js/issues/252

---

## 9. Decisions recorded

Settled after the RFC, in the order they were taken:

1. **The fact types are the application's; the assertion is the library's.** The
   completion and quarantine fact types, their meaning, and the `notExists` that
   excludes each belong to the application. The callbacks return the facts and
   the library asserts them, because holding the write is what lets a declared
   type be checked against the specification (§2.2). Declining quarantine means
   no dead-letter protection, stated plainly rather than warned about.
2. **A worker host.** `createWorker` owns the Jinaga instance, the shared
   limiter and the diagnostics. Consumers are passed to it. One lifecycle, one
   `stop()`.
3. **Backoff inside the consumer.** A transient failure recovers in seconds
   rather than waiting a sweep interval.
4. **Quarantine is remembered in memory.** The row is skipped for the life of
   the process, `onNoProgress` fires once, and a restart retries.
5. **`stop()` drains to a deadline.** Discovery stops first; `dispatching`
   handlers get `shutdownTimeoutMs`; whatever is left is abandoned and reported.
6. **One shared concurrency budget.** The worker's limiter bounds every
   consumer, matching the process-wide pool the handlers contend for. A consumer
   can pass its own to opt out.
7. **The RFC's vocabulary.** `consume`, `onNoProgress`, `failed` / `stalled`,
   so the code and three comments of design rationale use the same words. The
   verb survives as `defineConsumer`; the nouns are unchanged.
8. **`startTimeoutMs` bounds `start()`, opt-in.** One worker-homed option for
   how long a boot path will wait, absent by default so the shapes that do not
   await `start()` keep the recovery an unbounded wait gives them (§6).
   Consumers still start in order and each is given the budget that remains, so
   the number is a total. Expiry rejects with jinaga's `FeedTimeoutError`,
   releases every stream and sweep timer, and spends the worker. Spent is the
   narrow choice: going from spent to re-startable only widens what is accepted,
   so it stays reachable later without breaking anyone.
9. **A consumer declares its completion types as a tuple.** A queue can retire
   a row on more than one decision. A review queue, for example, retires an
   application when it is approved or when it is rejected. `completes` is a
   non-empty tuple of constructors, and `handle` returns a fact of any of them
   (§2.2).

   A single type is spelled `[X]`, so there is one spelling for any number of
   types (Art. 4, §10.1 question 3). `completes` is the only place `C` is
   inferred from. `NoInfer` keeps `handle`'s return out of inference, so a
   handler that returns a fact outside the declared set is a compile error
   whether or not the caller writes the type arguments. An empty tuple, a
   constructor whose `type` widened to `string`, and a handler that resolves
   without a fact are compile errors too. `defineConsumer` throws for each
   declared type that the specification does not retire a row on, and names
   that type.

   A `stalled` event names the type that was written, and the declared set
   beside it (§2.3). `completionType` and `completionHash` describe the same
   fact, so the event says which decision the handler took and which fact to
   resolve. T2's diagnosis still holds: the written type is among the retiring
   types. Like `completionHash`, `completionType` is primitive, because it
   records which fact this process wrote. `declaredTypes` is read from the
   declaration, as `retiringTypes` is (§10.1 question 2).
10. **The jinaga floor carries the row stream's contract.** `package.json`
    declares the floor. What the floor buys is the row stream that decides
    every change by reading the result, which jinaga/jinaga.js#336 landed and
    jinaga 6.15.0 was the first release to carry. That is what lets §5 state
    the contract as a per-save transition of the result, and it is why a save
    carrying both a row's source fact and its completion fact produces no
    change for that row. The floor buys no order across saves: nothing
    schedules two saves whose re-checks overlap (jinaga/jinaga.js#361), so the
    stale addition of §3.3 remains, by that route alone.
11. **Rows come from the replica's own graph; negation across replicas is the
    application's.** The library offers the rows a read of this replica's graph
    returns, and asserts the fact the handler builds from them. It does not
    reconcile a `notExists` against a replica it has not heard from. Naming the
    premises a decision rested on, and choosing a single writer where a decision
    must be unique, are the application's (§4.7).
12. **A decision is modelled as a completion type, and its fields carry
    detail.** Each decision's continuation is a specification that selects the
    decision by type, so a decision with a continuation of its own is a type of
    its own. Decision 9 is what makes that possible, by letting a consumer
    declare one type per decision. A field holds detail of the decision — a
    time, a reviewer, a reason. This is the handler author's to follow, as the
    rest of §4.7's outcome requirement is: the library asserts the fact the
    handler returns and reports its type, and it does not read the fact's
    fields.

---

## 10. Constitutional conformance

Scored against
[Part IV](../.claude/skills/degrees-of-freedom/degrees-of-freedom-constitution.md#part-iv-evaluation-procedure).
Three tensions remain, recorded as compromises rather than left to be
rediscovered.

### 10.1 The evaluation

| # | Question | Verdict |
| --- | --- | --- |
| 1 | Can I represent a state I would then have to forbid? | No. |
| 2 | Is any value stored that could be computed? | No. Every `ConsumerStatus` row count is tallied from the row-state map on call, and `dropped` is read through to `RowStream`. `sweepFailures`, `lastSweepFailure` and `sweepInFlight` are stored because they are primitive: the map holds phases of rows, not the passes that offered them, so none is computable from it. `completionHash` is primitive for the same reason: which fact an attempt wrote for a row is a fact about this process's history, and no other stored value determines it. The `declaredTypes` and `retiringTypes` a `stalled` event carries are read from the declaration that fixed them, not recomputed per event, and `completionType` is primitive beside `completionHash`, because it records which fact this process wrote. |
| 3 | Do two distinct configurations produce identical behavior? | No. A consumer's `limiter` and the worker's are distinct meanings — private budget versus shared — not two spellings of one. |
| 4 | Does one variable's valid range depend on another's value? | No. `retry` groups the three knobs that are read together, and no knob's meaning depends on another's value. |
| 5 | Do frequently changing decisions live inside rarely changing mechanism? | No. Retry is a `RetryPolicy` value the loop reads (§3.5); the loop has no policy branches. |
| 6 | Does the top layer read as steps rather than intent? | No. A consumer is a declaration — specification, handler, quarantine — and §3.3's table is the mechanism that gives it meaning. |
| 7 | Can a well-formed specification produce a broken system? | **Yes, in one way.** A completion fact of a declared type written against the wrong predecessor. Tension T2. |
| 8 | Does one intended change force coordinated changes elsewhere? | **Yes, in one place**, refused at declaration. Tension T1. |

### 10.2 Tensions

**T1 — The quarantine condition and the quarantine callback co-vary (Art. 8).**
A consumer supplies `quarantine` and the `notExists` in its specification that
excludes the fact it produces. The consistency is maintained by hand across two
sites, which the constitution names as latent redundancy. It is not accidental
coupling: the project has decided the fact type belongs to the application, and
the library cannot compose a condition onto a specification it did not build.
jinaga offers no combinator that composes `notExists` onto a `SpecificationOf`,
so the tension does not close by Article 2. It is bounded instead:
`quarantine.produces` carries the fact's type to declaration time, and
`defineConsumer` refuses a group whose type no `notExists` excludes. The
coupling is expressed once, in the pattern of §4, and breaking it costs a
rejected declaration.

**T2 — The specification language is not closed (Art. 7).** A well-formed
specification can produce a broken system in one way: a completion fact of a
declared type, written against a predecessor the specification does not read.
The library cannot check that one. It does not know which member of the
projection should hold the row, so it cannot say which predecessor the fact was
owed. The case runs, reaches `maxAttempts`, and reports as `stalled`.

Four neighbouring failures are refused earlier. A specification carrying no
`notExists` on a declared type, and one whose condition names a different fact
type, are both refused by `defineConsumer`, which compares each literal against
the specification's inverses. A handler that resolves without producing a fact,
and one that returns a fact outside the declared set, do not compile, because
`handle` returns `Promise<NoInfer<C[number]>>`. What remains is diagnosed in
`stalled` rather than refused by the grammar. The event carries
`completionType`, `declaredTypes`, `retiringTypes` and `completionHash`, which
state the residual case precisely: the type the attempt stored is among the
retiring types, so the shape of the specification is right and the fact was
written, and the hash names the fact whose predecessor is the thing left to
check. Making that comparison is the
tension. The library holds both halves and reports them, and cannot close a
language it does not own.

**T3 — The `completed` phase duplicates the graph (Appendix).** Whether a row
has been handled is already recorded in the fact graph by the completion fact.
Holding it in memory is redundant storage, permitted because it is a pure
function of the graph, regenerable by the next sweep, and never authoritative:
dropping the map costs a redelivery, which at-least-once already allows. The
test in §7 that `status()` agrees with the map is what keeps it non-authoritative
in practice.
