import { Fact, Jinaga, RowStream, SpecificationRow } from "jinaga";
import { Consumer } from "./consumer";
import { Limiter } from "./limiter";
import { Logger } from "./logger";
import { NoProgressEvent } from "./no-progress";
import { backoffMs } from "./retry";
import { applyRowEvent, countRows, RowEvent, RowState, RowStateMap } from "./row-state";
import { ConsumerStatus } from "./status";
import { withTimeout } from "./timeout";

/** A promise that settles on a later turn, never on the caller's own. */
function nextTurn(): Promise<void> {
    return new Promise(resume => setTimeout(resume, 0));
}

/**
 * One consumer, running inside a worker.
 *
 * It holds the consumer's row-state map and the attempts in flight against it,
 * opens and releases the row stream, and owns the backstop sweep's timer.
 */
export class ConsumerRuntime {
    /** This consumer's rows, keyed by `rowHash`. */
    readonly rows: RowStateMap<unknown> = new Map();

    /**
     * The hash of the consumer's givens. It is a function of the givens alone,
     * so it is known before `start()` and `status()` can always report it.
     */
    readonly givenHash: string;

    /**
     * The budget this consumer's attempts run under: its own when it declared
     * one, and the worker's shared budget otherwise.
     */
    private readonly limiter: Limiter;

    private readonly inFlight = new Map<string, Promise<void>>();
    private readonly retries = new Map<string, ReturnType<typeof setTimeout>>();
    private stream: RowStream<unknown> | undefined;
    private sweepTimer: ReturnType<typeof setInterval> | undefined;
    private lastSweep: { at: Date; size: number } | undefined;
    private lastSweepFailure: { at: Date; error: unknown } | undefined;
    private sweepFailures = 0;

    /**
     * The pass that has not settled yet: when it started, and the rows whose
     * entries have been written since. One field does all three jobs — a tick
     * reads it to decide whether to start a pass, `status()` reports when that
     * pass began, and the pass withholds its verdict from the rows it names —
     * so what the timer acts on, what an operator sees, and what the verdict
     * covers cannot disagree. A record of writes with no pass to apply it to is
     * not a state the problem contains, so the set lives and dies with the pass.
     *
     * It holds one key per row whose entry changed while the read was in
     * flight, the rows that left during it included, because those are the ones
     * a stale read would otherwise admit as new. So it costs the churn of one
     * read rather than the outstanding set, and the pass releases it on every
     * exit. A read that never settles is the case where that churn has no end,
     * and it is already the case where no later pass reads at all (§3.2), which
     * is what this field's age reports to an operator (§2.4).
     */
    private sweepInFlight: { since: Date; written: Set<string> } | undefined;

    /**
     * Where this consumer is in the arc of discovery. Three situations, one
     * field: it has not subscribed yet, its stream is running, or discovery has
     * ended for good. The interval between the subscribe and its answer is
     * `idle`, which is why it is not a boolean.
     *
     * `ended` is terminal. `stop()` is terminal for a worker, so nothing moves
     * this back.
     */
    private discovery: "idle" | "running" | "ended" = "idle";

    constructor(
        private readonly j: Jinaga,
        private readonly consumer: Consumer,
        limiter: Limiter,
        private readonly logger: Logger,
        private readonly onNoProgress?: (event: NoProgressEvent) => void | Promise<void>
    ) {
        this.givenHash = consumer.givenHash(j);
        this.limiter = consumer.limiter ?? limiter;
    }

    get name(): string {
        return this.consumer.name;
    }

    /** Whether this consumer's stream is running. */
    get discovering(): boolean {
        return this.discovery === "running";
    }

    /**
     * Log the given hash, open the row stream, and schedule the backstop sweep.
     *
     * It rejects when `subscribeRows` rejects: a structural distribution
     * denial, because a worker not authorized for its own specification should
     * fail to start rather than idle, an `HttpError` when the replicator answers
     * 401 or 403, or a `FeedTimeoutError` when
     * `feedTimeoutMs` is given and the replicator does not answer inside it.
     * The timer is scheduled only after the stream is running, so a rejection
     * leaves nothing behind.
     *
     * `feedTimeoutMs` is what remains of the worker's start budget when this
     * consumer's turn comes, and is absent when the worker set no bound. An
     * unbounded subscribe is outstanding across an await the caller may never
     * see the end of, and jinaga offers no way to cancel one, so the answer may
     * arrive on a worker that has since been stopped. The record is read once
     * it returns: a stream handed to a stopped consumer is released where it
     * arrives, and nothing is assigned and no timer is scheduled behind it.
     */
    async start(feedTimeoutMs?: number): Promise<void> {
        this.logger.info(
            `${this.consumer.name}: given hash ${this.givenHash}`,
            { consumer: this.consumer.name, givenHash: this.givenHash }
        );
        const stream = await this.consumer.subscribe(this.j, feedTimeoutMs);
        if (this.discovery === "ended") {
            stream.stop();
            return;
        }
        this.stream = stream;
        this.discovery = "running";
        // The loop runs for the life of the stream and ends when `stop()`
        // releases it. It reports its own failure, so there is nothing to await.
        void this.iterate(stream);
        this.sweepTimer = setInterval(() => void this.sweep(), this.consumer.sweepIntervalMs);
    }

    /**
     * The stream path: an `added` change offers a row, a `removed` change
     * retracts one.
     *
     * Each change is applied as it arrives. One save can produce both an
     * `added` and a `removed` for the same `rowHash` in either order, and this
     * loop neither buffers nor reorders to compensate — the gate's outcome for
     * whichever arrives last is the state the map is left in.
     *
     * The change carries an `operation` alongside the row, and only the row is
     * offered, so a row admitted by the stream is the same value as the one the
     * sweep offers.
     */
    private async iterate(stream: RowStream<unknown>): Promise<void> {
        try {
            for await (const change of stream) {
                const row = { result: change.result, rowHash: change.rowHash };
                this.offer(change.rowHash, change.operation === "added"
                    ? { kind: "added", row, at: Date.now() }
                    : { kind: "removed" });
            }
        }
        catch (error) {
            this.logger.error(
                `${this.consumer.name}: row stream failed`,
                { consumer: this.consumer.name, error }
            );
        }
    }

    /**
     * One backstop pass over the outstanding set.
     *
     * Every row the read returns is offered, and every row the map held when
     * the read began and the read did not return is retracted. That retraction
     * is how a `completed` row is released without a removal notification.
     *
     * A pass's verdict covers only the rows whose entries stood still while its
     * read was in flight. The read is a snapshot of the moment it was taken: a
     * row the map gained after that moment was never omitted from it, and a row
     * whose entry was written since is one the read describes as it no longer
     * is — a completion stored behind the read leaves it returning a row it
     * never saw complete, and a re-admission behind the read leaves it omitting
     * a row that is outstanding again. Either way the entry is left as it
     * stands, and the next pass decides it from a read that began after the
     * change (§3.3). `written` on the pending pass is that record, and it is
     * released with the pass.
     *
     * A sweep reports its own failure and settles either way, so the timer that
     * schedules it has no rejection to handle and one pass that fails does not
     * end the series. A failure is counted and kept as well as logged, because
     * a backstop that offers nothing leaves no mark on the rows it would have
     * offered, and `status()` is where an operator looks (§2.4).
     *
     * A pass that outlives discovery is neither, on both paths alike: what it
     * found may not be admitted, and what it failed with is a fact about a
     * backstop the consumer no longer has.
     *
     * At most one pass reads at a time: a tick that finds one pending skips,
     * and the first tick after that pass settles reads again (§3.2). The
     * pending pass is what `status()` reports while it reads (§2.4).
     */
    private async sweep(): Promise<void> {
        if (this.sweepInFlight !== undefined) {
            return;
        }
        const held = new Set(this.rows.keys());
        const at = Date.now();
        const pass = { since: new Date(at), written: new Set<string>() };
        this.sweepInFlight = pass;
        try {
            const rows = await this.consumer.query(this.j);
            if (!this.discovering) {
                // Discovery ended while the read was in flight. Nothing this
                // sweep found may be admitted, and its verdict is stale.
                return;
            }
            for (const row of rows) {
                held.delete(row.rowHash);
                if (!pass.written.has(row.rowHash)) {
                    this.offer(row.rowHash, {
                        kind: "swept",
                        row,
                        at,
                        maxAttempts: this.consumer.retry.maxAttempts
                    });
                }
            }
            for (const rowHash of held) {
                if (!pass.written.has(rowHash)) {
                    this.offer(rowHash, { kind: "removed" });
                }
            }
            this.lastSweep = { at: new Date(at), size: rows.length };
            this.sweepFailures = 0;
        }
        catch (error) {
            if (this.discovering) {
                this.sweepFailures += 1;
                this.lastSweepFailure = { at: new Date(at), error };
            }
            this.logger.error(
                `${this.consumer.name}: sweep failed`,
                { consumer: this.consumer.name, error }
            );
        }
        finally {
            // Every exit the read has, including the early return a pass that
            // outlived discovery takes, releases the next tick to read.
            this.sweepInFlight = undefined;
        }
    }

    /**
     * Release the stream and cancel the sweep timer. Nothing is discovered
     * after this, and the process is free to exit once the drain finishes.
     *
     * The stopped stream is still held, because `status()` reads its `dropped`
     * count through rather than keeping a copy of it.
     */
    endDiscovery(): void {
        this.discovery = "ended";
        this.stream?.stop();
        if (this.sweepTimer !== undefined) {
            clearInterval(this.sweepTimer);
            this.sweepTimer = undefined;
        }
    }

    /**
     * Drop every row waiting to be retried, and cancel the timer that would
     * have re-attempted it. A waiting row has no attempt to drain, and the next
     * process rediscovers it.
     */
    dropWaiting(): void {
        for (const [rowHash, state] of this.rows) {
            if (state.phase === "waiting") {
                this.cancelRetry(rowHash);
                this.write(rowHash, { kind: "removed" });
            }
        }
    }

    /**
     * Write a row's transition to the map, and record it against the pass that
     * is reading.
     *
     * A pass's verdict is a function of its read together with the writes made
     * while that read was in flight, and `applyRowEvent` is the one place the
     * map is written, so this is where the second half of that verdict is
     * collected. An event the table answers with the entry it was given writes
     * nothing, and records nothing.
     */
    private write(rowHash: string, event: RowEvent<unknown>): RowState<unknown> | undefined {
        const previous = this.rows.get(rowHash);
        const next = applyRowEvent(this.rows, rowHash, event);
        if (next !== previous) {
            this.sweepInFlight?.written.add(rowHash);
        }
        return next;
    }

    /**
     * The admission gate. Both discovery paths funnel through it, and it is the
     * only place a row is admitted: the transition table decides, and a row is
     * dispatched exactly when that decision moves it into `dispatching` from
     * some other state. A sweep therefore cannot admit a row the stream would
     * have rejected, because neither path decides anything of its own.
     *
     * It returns the attempt it started, and nothing when it started none.
     */
    private offer(rowHash: string, event: RowEvent<unknown>): Promise<void> | undefined {
        const previous = this.rows.get(rowHash);
        const next = this.write(rowHash, event);
        if (next === undefined) {
            // The row left the outstanding set, so the retry it was due has
            // nothing left to re-attempt.
            this.cancelRetry(rowHash);
            return undefined;
        }
        if (next.phase === "quarantined" && previous?.phase === "completed") {
            // The handler resolved for this row as many times as it is asked
            // to, and the sweep still returns it. That is the one path to
            // `stalled`, and it is the sweep that decides it.
            this.exhausted(rowHash, previous, {
                kind: "stalled",
                completionHash: previous.completionHash,
                completionType: previous.completionType
            });
            return undefined;
        }
        if (next.phase !== "dispatching" || previous?.phase === "dispatching") {
            return undefined;
        }
        return this.runAttempt(rowHash, next.row);
    }

    /**
     * Admit a row and dispatch it, holding the attempt while it runs so
     * `stop()` awaits exactly the rows the map reports as `dispatching`.
     *
     * The row moves to `completed` once the completion fact is stored, and to
     * `waiting` or `quarantined` when the attempt rejects, on the terms its
     * retry policy sets.
     *
     * An offer the map already holds an entry for is suppressed, and there is
     * no attempt to return.
     */
    attempt(rowHash: string, row: SpecificationRow<unknown>): Promise<void> | undefined {
        return this.offer(rowHash, { kind: "added", row, at: Date.now() });
    }

    /**
     * One attempt at one row, on a turn of its own.
     *
     * The first `await` is what keeps the handler off the notification turn:
     * whichever discovery path offered the row has returned before the handler
     * is called. A slot is held for the handler and the assertion of the fact it
     * returns, and released when they settle, so the backoff wait that may
     * follow holds nothing.
     *
     * The attempt is not done until the completion fact is stored, so the
     * deadline bounds the handler and that write together and a rejection from
     * either is a rejection of the attempt. An authorization rule that refuses
     * the fact therefore reaches the map as this attempt's error.
     *
     * A handler that throws where it could have rejected is the same failure
     * and reaches the map by the same path, because it throws inside this
     * attempt rather than on the caller's turn.
     *
     * The attempt held for a row is the one whose outcome the map takes. A row
     * removed and re-admitted while its handler runs is being attempted twice,
     * and the attempt that replaced this one is the one the map is about; this
     * one reports nothing, and the abandoned handler runs to its own end.
     *
     * The attempt settles either way. `stop()` awaits it to decide what
     * drained, and a rejection is the map's business rather than the caller's.
     */
    private runAttempt(rowHash: string, row: SpecificationRow<unknown>): Promise<void> {
        const current = () => this.inFlight.get(rowHash) === attempt;
        const attempt: Promise<void> = this.dispatch(rowHash, row, current)
            .catch(error => this.logger.error(
                `${this.consumer.name}: dispatching ${rowHash} failed`,
                { consumer: this.consumer.name, rowHash, error }
            ))
            .then(() => {
                if (current()) {
                    this.inFlight.delete(rowHash);
                }
            });
        this.inFlight.set(rowHash, attempt);
        return attempt;
    }

    private async dispatch(
        rowHash: string,
        row: SpecificationRow<unknown>,
        current: () => boolean
    ): Promise<void> {
        await nextTurn();
        let completion: Fact;
        try {
            completion = await this.limiter.run(() => withTimeout(
                this.consumer.handle(row).then(fact => this.j.fact(fact)),
                this.consumer.handlerTimeoutMs
            ));
        }
        catch (error) {
            if (current()) {
                this.rejectAttempt(rowHash, error);
            }
            return;
        }
        if (current()) {
            // The hash is taken from the write's own answer, so it names the
            // fact the store holds rather than the prototype offered to it.
            this.write(rowHash, {
                kind: "resolved",
                completionHash: this.j.hash(completion),
                completionType: completion.type
            });
        }
    }

    /**
     * Account for an attempt that rejected, a handler that outran its deadline
     * included. The policy decides how long the row waits and how many times it
     * is asked; this reads that value and schedules the wait it names.
     *
     * The row is quarantined instead once its attempts are exhausted, which the
     * transition table decides from the same policy.
     */
    private rejectAttempt(rowHash: string, error: unknown): void {
        const state = this.rows.get(rowHash);
        if (state?.phase !== "dispatching") {
            // The row left the outstanding set, or was re-admitted, while the
            // handler ran. Either way this attempt has nothing left to report.
            return;
        }
        this.logger.warn(
            `${this.consumer.name}: attempt ${state.attempts} failed for ${rowHash}`,
            { consumer: this.consumer.name, rowHash, attempts: state.attempts, error }
        );
        const next = this.write(rowHash, {
            kind: "rejected",
            retryAt: Date.now() + backoffMs(this.consumer.retry, state.attempts),
            maxAttempts: this.consumer.retry.maxAttempts
        });
        if (next?.phase === "quarantined") {
            this.exhausted(rowHash, state, { kind: "failed", error });
            return;
        }
        if (next?.phase !== "waiting") {
            return;
        }
        if (!this.discovering) {
            // Discovery has ended, so nothing will offer this row again. Drop
            // it as `stop()` drops the rows already waiting.
            this.write(rowHash, { kind: "removed" });
            return;
        }
        // The wait is read from the state that records it, so the row is
        // re-attempted when the map says it is due.
        this.retries.set(rowHash, setTimeout(() => {
            this.retries.delete(rowHash);
            this.offer(rowHash, { kind: "retryDue" });
        }, next.retryAt - Date.now()));
    }

    /**
     * A row has run out of attempts. Build the report and hand it on.
     *
     * The row is already `quarantined`: the transition that brought it here
     * moved it, so nothing the application does from here can put it back in
     * circulation. Every field of the event comes from the state the row was in
     * when it was exhausted, which is why that state is passed in rather than
     * read back.
     */
    private exhausted(
        rowHash: string,
        state: { row: SpecificationRow<unknown>; attempts: number; firstAttemptAt: number },
        diagnosis:
            | { kind: "failed"; error: unknown }
            | { kind: "stalled"; completionHash: string; completionType: string }
    ): void {
        const noProgress = {
            consumer: this.consumer.name,
            result: state.row.result,
            rowHash,
            attempts: state.attempts,
            elapsedMs: Date.now() - state.firstAttemptAt,
            quarantineDepth: countRows(this.rows).quarantined
        };
        const event: NoProgressEvent = diagnosis.kind === "failed"
            ? { ...noProgress, kind: "failed", error: diagnosis.error }
            : {
                ...noProgress,
                kind: "stalled",
                completionType: diagnosis.completionType,
                declaredTypes: this.consumer.declaredTypes,
                retiringTypes: this.consumer.retiringTypes,
                completionHash: diagnosis.completionHash
            };
        // It runs on its own turns and is never awaited: whichever path
        // exhausted the row has a loop to get back to.
        void this.report(state.row, event);
    }

    /**
     * Write the application's quarantine record, then emit the event once.
     *
     * The factory builds the fact and this asserts it, as dispatch does for the
     * completion fact. Both callbacks are the application's, and both are
     * bounded by `handlerTimeoutMs` — the factory and its write together — so
     * neither can wedge the loop it is reporting on. A factory that throws, and
     * a write the store refuses, are logged alike; the row stays quarantined
     * and the report still goes out, because the failure of a write is not
     * evidence that the row can make progress.
     *
     * The library's own line goes out first, so a slow callback does not delay
     * the diagnostic. It names the consumer, which is what an operator follows
     * back to the completion fact type a `stalled` row is missing.
     */
    private async report(
        row: SpecificationRow<unknown>,
        event: NoProgressEvent
    ): Promise<void> {
        this.logger.warn(
            `${this.consumer.name}: ${event.kind} on ${event.rowHash} after ${event.attempts} attempts`,
            { ...event }
        );
        if (this.consumer.quarantine !== undefined) {
            try {
                await withTimeout(
                    this.consumer.quarantine(row, event).then(fact => this.j.fact(fact)),
                    this.consumer.handlerTimeoutMs
                );
            }
            catch (error) {
                this.logger.error(
                    `${this.consumer.name}: quarantine fact failed for ${event.rowHash}`,
                    { consumer: this.consumer.name, rowHash: event.rowHash, error }
                );
            }
        }
        if (this.onNoProgress === undefined) {
            return;
        }
        try {
            await withTimeout(
                Promise.resolve(this.onNoProgress(event)),
                this.consumer.handlerTimeoutMs
            );
        }
        catch (error) {
            this.logger.error(
                `${this.consumer.name}: onNoProgress failed for ${event.rowHash}`,
                { consumer: this.consumer.name, rowHash: event.rowHash, error }
            );
        }
    }

    private cancelRetry(rowHash: string): void {
        const timer = this.retries.get(rowHash);
        if (timer !== undefined) {
            clearTimeout(timer);
            this.retries.delete(rowHash);
        }
    }

    /** The rows this consumer is dispatching right now. */
    dispatchingRows(): string[] {
        return [...this.rows]
            .filter(([, state]) => state.phase === "dispatching")
            .map(([rowHash]) => rowHash);
    }

    /** Whether the map still reports this row as `dispatching`. */
    isDispatching(rowHash: string): boolean {
        return this.rows.get(rowHash)?.phase === "dispatching";
    }

    /**
     * The attempt held for a row, which settles when the handler does and never
     * rejects. Absent once the attempt has settled.
     */
    attemptFor(rowHash: string): Promise<void> | undefined {
        return this.inFlight.get(rowHash);
    }

    status(): ConsumerStatus {
        return {
            name: this.consumer.name,
            givenHash: this.givenHash,
            ...countRows(this.rows),
            dropped: this.stream?.dropped ?? 0,
            ...(this.sweepInFlight === undefined
                ? {}
                : { sweepInFlight: { since: this.sweepInFlight.since } }),
            sweepFailures: this.sweepFailures,
            ...(this.lastSweep === undefined ? {} : { lastSweep: this.lastSweep }),
            ...(this.lastSweepFailure === undefined
                ? {}
                : { lastSweepFailure: this.lastSweepFailure })
        };
    }
}
