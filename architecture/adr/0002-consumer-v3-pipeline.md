# ADR 0002 Consumer v3 write-behind and recovery

**Status** Accepted on November 30, 2026. [ADR-0001](0001-consumer-v3-deduplication.md) remains in force. The [reviewed proposal](../CONSUMER_V3_PROPOSAL.md) preserves the discussion, interfaces, and diagrams. The [implementation plan](../CONSUMER_V3_IMPLEMENTATION_PLAN.md) tracks increments and verification gates.

## Accepted decisions and rationale

| Decision | Rationale |
|---|---|
| Three independent pools for ordered per-resort intake, serial aggregation, and PostgreSQL writes | Preserves A2 resort ordering, meets the A3 pool requirement, and keeps database I/O away from visible standings. Different resorts parse and aggregate concurrently. |
| One batch scheduler over per-resort FIFOs | Reuses A2 round-robin collection and size-or-age flush. Mixed-resort batches are the default for useful fill under sparse traffic. Single-resort batches use the same scheduler for comparison. PostgreSQL transactions may commit out of order because distinct event contributions add atomically. |
| One global lifecycle permit and per-resort outstanding quotas | Bounds admitted events across aggregate queues, write queues, active and uncertain writes, retries, and settlement. An event can mutate the board only after admission guarantees downstream space. |
| Separate intake and completion queues served by one resort drain | Reserved completion capacity lets accepted work finish at saturation. Bounded completion priority and a configurable drain quantum provide progress for intake and other resorts. A round-robin arbiter grants new permits, and broker prefetch bounds parked, unacknowledged deliveries. |
| One ordered live notification per top-N change | Preserves A2 live behavior while writes proceed independently. Full replacement snapshots serve recovery and reconciliation. Version coverage, push latency, and source-to-client latency are measured separately. |
| Transaction-scoped PostgreSQL generation fence | Establishes a safe recovery cut even if an older JDBC session survives shutdown. Shared locks let normal writers run concurrently. |

## Capacity and correctness invariants

- Under one short process-wide critical section, check exact committed membership, claim the event ID, and reserve lifecycle, resort, and publication capacity. Roll back any partial reservation before a failed handoff can mutate state. A claim reserves one path through the write buffer and one per-event outcome slot in its resort's completion queue. A single token-matched terminal transition returns capacity after reconciliation and bounded ACK or failure-settlement handoff.
- Reserve two publication credits before mutation, for a possible live update and a possible later correction. Return unused credits when the corresponding outcome is known. A used credit tracks the immutable notification until broker confirmation. Keep PostgreSQL, publisher, and ACK network operations outside the aggregation lane and shared claim lock.
- First valid claim wins. Duplicate deliveries share that outcome and add zero vertical. Reject detectable pending payload conflicts through the DLQ. Committed IDs are recognized from the exact set without reading historical payloads. Producers preserve `eventId` and the business payload across retries. Ingest timestamp and server metadata may differ. Historical conflicts are therefore not actively detected.
- Maintain one active starter and subscription owner. A confirmed commit settles a claim without reapplying it. An uncertain commit retains the same claim and permit and can be replayed idempotently. A permanent failure is compensated only once and only after its write cannot still commit. A failed event reaches the configured durable DLQ before its original delivery is settled.
- Source ACKs are channel-generation scoped and cumulative ACKs stop at the first gap. Stop new admission before draining writes and completions. At a shutdown deadline, outstanding deliveries remain unacknowledged and the next owner's fence establishes the recovery boundary.

## Publication and recovery

Normal initialized subscriptions receive live top-N transitions in order. The A3 ingest host probes the ready consumer's generation when the snapshot channel connects and then every five seconds, with a two-second timeout and at most one request in flight. Both timings are configurable. A newer generation triggers a fresh snapshot for each active subscription. Reject older generations, superseded subscription replies, and regressions in the installed version. A fenced process disables new admission and publication when it detects a stale generation. Subscribers that learn the new generation also reject delayed frames from the old owner. Broker publisher confirms and client receipt are separate observations.

Encode `version = generation × 1,000,000,000 + counter`, where the counter runs from `0` through `999,999,999`. The exact integer ceiling for JavaScript JSON numbers is `2^53 − 1`. Reserving the **entire** last range gives `floor((2^53 − 1 − 999,999,999) / 1,000,000,000) = 9,007,198`. Generation `0` is an unowned database seed. Database constraints, owner acquisition, and version encoding all enforce the bound. The process needs a new generation before it exceeds the in-generation counter limit.

## PostgreSQL protocol

1. On every batch attempt or retry, borrow one JDBC connection, disable autocommit, and begin at `READ COMMITTED`. Select the singleton owner row `FOR SHARE`. Check the expected generation. On mismatch, retire the local writer and roll back before invoking `record_swipes`. On a match, invoke it and commit on the same connection. Shared locks remain held until commit or rollback.
2. A new owner increments the singleton generation using `UPDATE ... RETURNING generation`. The row update waits for earlier shared locks. Confirm the transition commit before recovery. Old writers that obtain their lock later see the new generation and cannot call the write function through the v3 writer.
3. Open a separate read-only `REPEATABLE READ` transaction **after** the transition. Verify the acquired generation and stream committed IDs and daily skier totals from that same snapshot. Finish hydration before allowing intake or serving the recovered board. A failed or ambiguous ownership transition leaves startup unready.

[Exact SQL protocol](../CONSUMER_V3_PROPOSAL.md#postgresql-restart-fence) · [Preserved fencing experiment](../../results/database-validation/fencing-probe/README.md)

## Stage 6 retry budget and verified recovery

The December 1 review approved exponential jitter starting at a 100 ms ceiling, a 5 s cap, and six total attempts or 30 elapsed seconds from the first JDBC attempt. Breaker waiting consumes time only. An in-flight transaction can still provide terminal evidence when the deadline passes. An isolated exhausted claim retains its permit, contribution, and unresolved delivery while unrelated claims continue. Only a systemic breaker pause gates new unique admissions globally. Deterministic input rejection and ownership loss have their own paths.

One shared breaker opens after three consecutive retryable transaction failures and waits two seconds before a single independent, fenced recovery write. The write exercises the function and commits a separate singleton row. A confirmed probe enters half-open verification. One eligible real batch uses the existing scheduler. When there is no eligible buffered work, one new claim may reserve ordinary capacity and flush immediately. No lifecycle quota is bypassed. A zero-insert replay can confirm that claim's durable presence. Normal writer concurrency resumes only after a confirmed new swipe insert. Each recovery phase has its own epoch so old results cannot reopen or close the current breaker.

An exhausted claim can settle when a bounded primary lookup finds its exact event ID under matching ownership. Absence or lookup failure leaves earlier commit uncertainty intact. An operator may approve a single additional attempt without renewing the existing budget. When permits are all held, supervised takeover waits for old transactions and hydrates a consistent snapshot. Supervisors must explicitly decide whether absent redeliveries get another budget before restarting. Retry counters are process-local. Automatic runtime restart and a durable retry ledger are out of scope. [Operator procedure](../../consumer-v3/README.md#supervised-recovery) · [Database migration](../../database/sql/consumer-recovery-probe.sql)

## Rejected alternatives

- **Publish only after commit with an outbox.** It would couple live latency to the batch flush interval. Durable replay of intermediate notifications across outages remains a stronger contract than the recovery snapshot contract.
- **Coalesce routine live snapshots.** It drops transitions required by the A2 normal publication path and changes the latency sample population.
- **Check the generation once without a lock or rely on process termination alone.** An already-started transaction could commit across recovery unless all older writer sessions are proven terminated. A shared lock on one leader connection would leave other JDBC sessions outside the fence.
- **Separate batch implementations, blocking stage semaphores, or one intake FIFO for all callbacks.** A shared selector and lifecycle reservations carry the same correctness arguments with fewer independent queues and waiting conditions.

## Limitations and verification

This design retains exact committed IDs in memory. It assumes the approved single active deployment, stable event identity, and use of the fence by every v3 writer. An old process can have messages in flight before it observes the fence. Ingest generation checks reject those after discovery. The publish contract restores current standings after outages. Notification history across a crash has no durable replay guarantee.

Validate version bounds, exact text identity, claim rollback and release, guarded concurrency and takeover, lost ACK and uncertain commit replay, full-queue completion liveness, ordered normal publication, stale generation responses, quiet-subscriber resnapshot, permanent-failure compensation, DLQ confirmation, and bounded shutdown. Run unit and deterministic concurrency cases first, isolated PostgreSQL and RabbitMQ integration next, and A3 load tests after those pass. [Required test matrix](../CONSUMER_V3_PROPOSAL.md#required-verification-before-load-testing)
