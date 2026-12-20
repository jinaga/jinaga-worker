# Constraints inherited from jinaga

These are properties of the platform the worker runs on, not choices this
package made. Each one is silent when violated: the worker keeps running, the
logs stay clean, and no work gets done. That is why they are written down here
rather than left to be discovered.

## The given must be byte-stable across restarts

`RowObserver` hashes the given once and filters every notification against that
hash. A given that differs by any field after a restart sends both discovery
paths silently empty: the stream delivers nothing and the sweep returns nothing,
which looks exactly like an empty backlog. A given derived from
`beginSingleUse` will not work.

Every consumer logs its given hash at startup. Compare that line across restarts
when a worker goes quiet.

## A purgeable fact type needs its purge condition

Purge conditions are checked on every read and every subscribe. A specification
over a purgeable fact type must carry the purge condition's `notExists`, or
every sweep throws.

## Changes are decided per save, and nothing is ordered across saves

Each change is decided by reading the result from the replica's own graph, so
after one save's notifications, when no other save's re-check overlaps them, the
rows the stream has offered and not withdrawn are exactly what a read returns.
Within one save the delivery order decides nothing, and a row whose source fact
and completion fact arrive in the same save is in the result at neither
boundary, so that save produces no change for it.

Across two saves whose re-checks overlap there is no order. The first save's
re-check can read before the second save lands, so an `added` can arrive behind
the `removed` that retired its row.

The loop is order-insensitive by construction. Two things still follow for you:
never infer "the parent completed before this child appeared" from delivery
order, and read [the handler contract](handler-contract.md), because the one
place the absence of order is visible is that stale `added` behind a `removed`,
which dispatches a row that has already left the set.

## Nested projections are not observed

Only root-path inverses are registered, so a projected collection is a snapshot
from when the row's own notification fired. Do not project a collection a
handler needs current. Make it a layer with its own consumer, whose stage
becomes eligible when the parent's completion fact is written.

## Distribution splits loud and silent

A structural denial throws `DistributionDeniedError`, and the worker fails to
start. That is the loud half, and it is the right outcome: a worker not
authorized for its own specification should not idle.

The silent half is a `reactive: true` diagnostic. It means the subscription
race: the feed is denied for this principal right now and will self-heal once
the authorizing fact arrives. It must never be treated as fatal, and a worker
that swallows it looks exactly like a worker with no work. The worker registers
`j.onDistributionDiagnostic` before its first subscribe and reports each
`(feed, code)` once: a `reactive` decision as a warning, and a denial that will
not self-heal as an error. A feed that begins delivering retires its report, so
a decision raised again later is reported again.

## A refusal after start is quiet

A running feed stream that the replicator answers with 403, or with 401 after
reauthentication, stops. A sweep's read answered the same way returns what the
replica already holds, so the sweep succeeds and `status()` records it as a
success. The worker keeps running on local rows. A 401 at registration reports a
`not-authenticated` diagnostic, which the worker logs as an error once per
process. Watch the replicator's own logs for refusals, and restart the worker
after you correct its credentials or the distribution rule.

## An unbounded start waits as long as the replicator takes

`subscribeRows` awaits the feed's first response, so a replicator that
accepts the connection and never answers leaves `start()` pending
indefinitely. Do not await `start()` in a boot path unless the process is
supposed to fail when the replicator is unreachable. A service whose routes
read its own local mirror holds every one of them behind that wait,
`/health` included.

That wait is what a worker does when it is given no bound, and it is its own
recovery: the same call is answered when the replicator returns, with nothing
torn down and nothing rebuilt. A boot path that would rather wait a fixed
while sets `startTimeoutMs`, which bounds the whole `start()` call and rejects
with jinaga's `FeedTimeoutError`, releasing every stream and sweep timer.
