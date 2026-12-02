# Consumer v3 proposed architecture

**Status** Proposed for review on November 30, 2026. [ADR-0001](adr/0001-consumer-v3-deduplication.md) is accepted. This specification is the basis for ADR-0002 after approval.

**Decision history** The final proposal below is retained as reviewed. The approved decisions are recorded in [ADR-0002](adr/0002-consumer-v3-pipeline.md).

**Classification** **A3** marks an assignment requirement. **Correctness** marks a rule needed for the guarantees of this design. **Tuning** marks a configurable optimization or benchmark choice.

## Architecture

Use one active Consumer v3 process, one ordered intake lane and one state owner per resort, and three independent application pools. The visible leaderboard advances from memory; PostgreSQL writes and WebSocket fanout run asynchronously. A2 remains the SQLite comparison baseline.

```mermaid
flowchart LR
    R["RabbitMQ resort queues"] --> H["Bounded delivery FIFO per resort"]
    H --> I["Intake pool<br/>ordered parsing and validation"]
    I --> C["Global admission<br/>exact committed IDs and pending claims"]
    C --> A["Aggregation pool<br/>one serial executor per resort"]
    A --> V["Visible leaderboard and versioned snapshot"]
    V --> P["Async publisher and snapshot responder"]
    P --> S["A2 backplane and WebSocket sessions"]
    A --> Q["Per-resort write FIFOs<br/>shared batch scheduler"]
    Q --> W["Database writer pool"]
    W --> D["PostgreSQL<br/>fenced batch transaction"]
    W --> M["Reserved resort completion queue"]
    M --> A
    A --> K["Bounded channel ACK tracker"]
    K --> R
    I --> F["Async failure settlement"]
    A --> F
    F --> M
    F --> L["Durable RabbitMQ DLQ"]
```

The DLQ result returns to its origin. An admitted event uses its reserved resort completion slot. An unadmitted invalid delivery uses its existing delivery record and channel settlement path.

| Component and owner | Interface contract | Class |
|---|---|---|
| RabbitMQ callback and intake pool | `onDelivery(ChannelGeneration, Tag, Body)` registers the gap-aware delivery record and appends it to that resort's FIFO. One parser drain per resort processes arrivals in order. Other resorts parse in parallel on the shared intake pool. | A3, Correctness |
| Admission controller | `tryClaim(ValidatedHead)` resolves committed duplicates, attaches pending duplicates, or reserves and creates a new claim. `settle(ClaimToken, TerminalOutcome)` releases it once. An admission arbiter on the intake pool grants capacity to ready resorts round-robin. | Correctness |
| Resort executor and aggregation pool | `offerAdmitted(Claim)` and `postOutcome(ClaimToken, Attempt, Outcome)` use separate bounded queues served by one drain owner. `readSnapshot(Resort, Day)` reads an immutable versioned snapshot. This is the only owner that mutates rankings or settles an admitted event. | A3, Correctness |
| Batch scheduler and writer pool | `offerReserved(WriteRequest)` consumes the claim's reserved space. `takeReadyBatch()` selects work by size, age, or drain state. A writer returns immutable per-event outcomes only after the transaction outcome is known or classified as uncertain. | A3, Correctness |
| Channel settlement and publication I/O | `markReady(DeliveryRef)` marks an existing record in the original channel tracker. `deadLetter(DeliveryRef, Reason)` confirms a durable failure handoff. `offerReservedUpdate(Snapshot)` queues an ordered live notification for publication outside the aggregation pool. RabbitMQ I/O and timers support the three application pools. | Correctness |

## Admission and delivery order

**Correctness.** Use one manual-ACK consumer and one channel generation per resort. Establish receipt order in the RabbitMQ callback, then parse one head at a time per resort. If a valid head cannot be admitted, park it in place. Later deliveries from that resort cannot overtake it. The aggregation intake FIFO preserves that order through ranking mutations. On reconnect, process redeliveries using the broker's new delivery order and the original `eventId`. Delivery tags are scoped to a channel generation. [RabbitMQ delivery tags and cumulative ACKs](https://www.rabbitmq.com/docs/confirms)

**Correctness.** Let `Pᵣ` be prefetch, `C` the global unique-event limit, and `Lᵣ` the unique-event limit for a resort. Each active channel has at most `Pᵣ` local delivery records covering held, parsing, attached, and settlement-pending deliveries. The holding FIFO contains references to those records. Size the payload budget using prefetch and a maximum message size. The intake gate uses broker prefetch and a parked head to absorb saturation without repeated NACK and requeue. Pause delivery on shutdown through channel cancellation. [RabbitMQ prefetch](https://www.rabbitmq.com/docs/consumer-prefetch) · [RabbitMQ consumer cancellation](https://www.rabbitmq.com/docs/consumers)

Use a single `Semaphore(C)` and an integer outstanding count per resort. In the short ADR-0001 critical section, inspect committed membership and pending claims, check the resort and publication quotas, call `tryAcquire()` for a new unique ID, and install the pending record with its reservations. No waiting or external calls occur inside that section. A failed partial reservation or initial handoff before any mutation unwinds the exact token's claim, event and resort capacity, and any publication reservations already taken. The delivery remains held or recoverable. A successful claim owns the event and resort capacity until terminal settlement.

- A committed ID adds zero vertical and becomes ACK-eligible after validation. A same-payload pending duplicate attaches to the original claim with no additional event permit. Its delivery record remains charged to the broker window.
- **Approved conflict policy.** First valid claim wins. While the canonical payload is pending, a repeat with a different resort, day, skier, lift, vertical, or ride time is a conflict and goes to the DLQ. Producers must preserve the original event ID and these business fields across retries. Ingest timestamp and server ID can change on HTTP retries. The committed `HashSet<String>` carries identity only. Valid committed repeats are treated as duplicates without a lookup, so historical payload conflicts are not actively detected. [A2 producer payload](../server-v2/src/main/java/model/SwipeEventMessage.java)
- The round-robin arbiter keeps at most one ready ticket per resort. Parking a head, returning event or publication capacity, or opening a new channel generation updates readiness and the scheduling flag under the same lock. A drain that sees no eligible head marks itself idle under that lock. If all credits are occupied, the arbiter waits for a state-change signal. A hot resort's quota limits how much of `C` it can use, and the rotating arbiter shares newly available credits among eligible heads.
- Channel failure invalidates that generation's ACK tags and discards its unadmitted local references once intake callbacks have relinquished them. Already admitted claims retain their permits and can finish. Remove old-generation delivery references from those claims before opening the new subscription. A redelivery can attach to a surviving claim or be recognized as committed. V3 must control resubscription when recovery is automatic so old delivery records cannot accumulate across generations.

## Reservation and drain rules

**Correctness.** Count an event from admission through aggregation, write buffering, transaction execution, delayed retry, uncertain outcome resolution, completion, and reconciliation. Each resort can have at most `Lᵣ` admitted unique IDs. Its aggregation intake queue has `Lᵣ` event slots and its completion queue has `Lᵣ` event slots. The global write queues contain at most `C` event records. Those structural bounds reserve one write path and one completion position per claim without additional blocking semaphores. A claim has at most one scheduled or active write attempt and one queued outcome for its current step. During the initial aggregation handoff it may be executing on the resort worker while a fast write outcome is already queued.

**Correctness.** Reserve capacity **per event**. Mixed batches can return outcomes to several resorts, and retry or permanent failure can split a batch. One outcome per event keeps the reservation valid under either batch mode. A writer validates `(claim token, attempt, step)` and records the outcome with a short synchronized offer. It never waits for mailbox space. Coalesce duplicate notices before they occupy a slot. Consume the prior outcome before enabling another attempt or asynchronous DLQ step. Reserve bounded control state separately for shutdown and recovery signals, so a control task cannot use an event's slot. A full reserved queue is an invariant violation. Quiesce intake and surface the error without acknowledging affected claims.

**Correctness.** Enqueue and update `idle / scheduled / running` under the resort mailbox lock. Schedule only on the idle-to-scheduled transition. The drain polls under the lock and executes work after releasing it. At the end of its quantum, it relinquishes the running state under the lock and either reserves exactly one continuation at the tail of the shared pool queue or marks itself idle if empty. An arrival racing with that transition sees a reserved continuation or schedules its own drain. Once a worker relinquishes ownership, it performs no more resort state work. Keep the aggregation pool open until all such continuations and outcomes drain.

**Tuning.** As an unmeasured starting point, serve up to eight ready completions before one available intake task, then repeat. When one queue is empty, serve the other. Yield after 32 tasks or 2 ms, whichever comes first at a task boundary. Carry the completion streak across yields. This gives both queues service and prevents one busy resort from holding a worker indefinitely. Configure all three limits. The A2 executor currently rejects at one shared queue cap and drains until empty, so its scheduling internals need a v3 adaptation. [A2 resort executor](../consumer/src/main/java/concurrency/ResortSerialExecutor.java)

## Batch scheduling and transaction outcomes

**A3.** Use size-or-time flushing with configurable writer concurrency. **Correctness.** Keep logical FIFO queues per resort and a single round-robin scheduler. In `mixed` mode collect one eligible head per turn across resorts. In `single-resort` mode select one ready resort round-robin and drain its FIFO up to the same target. Start the timer from the oldest eligible record. Forced drains bypass the size wait. Idle writers pull batches, so submitted transactions cannot accumulate in a separate unbounded executor queue. A2 already has mixed round-robin collection. V3 can reuse its selection and timer concepts while replacing dequeue-based capacity accounting and its single blocking retry loop. [A2 batcher](../consumer/src/main/java/service/BatchingSwipeProcessor.java)

**Correctness.** PostgreSQL writers may commit out of order, including within a resort. The SQL deduplicates by the global event key and atomically adds runs and vertical for newly inserted rows. Commit order can change what `/stats` sees during a flush. It does not determine the visible leaderboard version or authorize an ACK across a gap. Keep one immutable payload per claim and map `record_swipes` output by `eventId`, not by array position. At `READ COMMITTED`, concurrent upserts can contend on a skier's totals row. Return each JDBC connection before entering backoff. [PostgreSQL writer](../database/sql/write.sql) · [PostgreSQL transaction isolation](https://www.postgresql.org/docs/17/transaction-iso.html)

| Database outcome | Handling | Class |
|---|---|---|
| Confirmed commit | Every valid submitted ID is durable, including IDs the function skipped because they already existed. The resort executor atomically moves the matching claim into committed membership, leaves its contribution in place, hands delivery references to the ACK tracker, and releases the permit once. | A3, Correctness |
| Confirmed transient rollback | Retry the same immutable request with exponential backoff. Keep its permit and use a delayed schedule rather than sleeping on a writer. Use the circuit breaker to stop new DB attempts during an outage and allow a controlled write probe. | A3, Correctness |
| Commit outcome uncertain | Keep the claim, permit, and visible contribution. Retry idempotently or confirm via PostgreSQL. A successful replay that inserts zero can confirm durable presence. Do not compensate or dead-letter on a timeout alone. | Correctness |
| Deterministic invalid record after confirmed rollback | The current function validates the array before any write and reports a one-based position for a bad element. Isolate that claim and retry the other events. Split only when the failure is established as input-specific and the prior transaction is known to have rolled back. Database permission or schema failures stop the pipeline for diagnosis. | A3, Correctness |
| Permanent event failure | After all attempts are conclusively settled, reverse the applied contribution once on the resort executor. Publish a newer snapshot when standings change. Send the failed delivery to a durable DLQ and require a successful routed publish confirmation before marking its original delivery eligible for settlement. The claim releases its permit after compensation and successful settlement handoff. A crash between DLQ confirmation and source ACK can duplicate the DLQ entry. | A3, Correctness |

The ACK tracker holds each still outstanding delivery's eligibility on its channel generation. A cumulative ACK stops at the first gap. Transfer and retire a ready prefix under the tracker lock before serialized channel I/O sends the frame. Allow one in-flight frame per channel. This prevents fresh deliveries from using broker credit before the local tracker has made room. ACK I/O runs outside the resort executor and tracker lock, even for threshold-triggered flushes. If settlement is uncertain, fail the affected channel and let the broker redeliver unresolved work. PostgreSQL deduplication and the restored ID set make committed replays safe. [A2 ACK tracker](../consumer/src/main/java/rabbitmq/BatchAcknowledgements.java) · [RabbitMQ acknowledgements and confirms](https://www.rabbitmq.com/docs/confirms)

## Event lifecycle

```mermaid
flowchart TD
    D["Delivered and unacknowledged"] --> V{"Validate ordered head"}
    V -->|Invalid| X["Confirm DLQ handoff without event permit"]
    V -->|Valid| C{"Check ID and capacity"}
    C -->|Already committed| A["Mark delivery ACK-eligible"]
    C -->|Matching pending claim| J["Attach delivery and await original outcome"]
    C -->|Conflicting pending payload| X
    C -->|Capacity full| H["Park at FIFO head"]
    H -->|Credit available| C
    C -->|New claim| R["Acquire permit and reserve write and completion"]
    R --> L["Apply once and expose versioned snapshot"]
    L --> B["Buffer then attempt PostgreSQL transaction"]
    B -->|Transient or uncertain| T["Hold permit and retry or verify"]
    T --> B
    B -->|Commit confirmed| S["Resort settles claim into committed IDs"]
    B -->|Permanent failure confirmed| F["Resort reverses contribution and confirms DLQ"]
    S --> E["Handoff settlement and release permit once"]
    F --> E
    J -.-> S
    J -.-> F
    X --> A
    E --> A
    A --> G["Flush ACK up to first channel gap"]
```

**Correctness.** Pending records own exactly-once release. A terminal transition removes the matching token and returns both credits. Stale completions and repeated settlement callbacks have no effect. A successful database result never adds vertical a second time. A full-board reconciliation pauses admission for the affected resort, waits for a consistent cut of outstanding writes, and installs the replacement through the resort executor. Ordinary permanent failures use per-event compensation so newer contributions remain in place.

## Live publication, recovery snapshots, and latency

**A3 and A2 compatibility.** The A2 aggregation instructions call for a broadcast whenever a swipe changes the top N. A3 requires keeping that leaderboard working while adding persistence behind it. Emit **one ordered live update for each top-N change** during normal operation. Preserve its `eventId`, `sourceTimestamp`, and `aggregatedTimestamp`. Use a full current snapshot to recover a subscription after a restart or reconnect. A recovery snapshot restores current state and does not replay every missed transition. A transactional outbox for intermediate replay is outside this design. [A2 brief](</Users/lincai/.codex/attachments/f3bf1d1b-f62b-4fde-893c-11a3141b8c6f/Pasted text.txt>) · [A3 brief](</Users/lincai/.codex/attachments/63c84e2f-05e0-4d32-8f75-3ba1606e2da9/Pasted text.txt>)

**Correctness.** Before an event mutates the board, reserve two notification credits from a bounded publication budget, one for its live update and one for a possible failure correction. Use nonblocking accounting in the existing admission section. Return an unused live credit once the top-N comparison shows no change. Return an unused correction credit at terminal settlement. A used credit follows its immutable notification until RabbitMQ confirms the publish. Queue and publish updates in board order, and retry with the original version. Publisher I/O runs separately from aggregation and JDBC. If publication remains blocked, pause new admissions as credits fill. Already admitted work can still persist, reconcile, and hand off ACKs. Event permit release is independent of any notification credits already transferred to the publisher.

**Correctness.** Encode the durable generation and in-generation board counter in the existing numeric version. Use `version = generation × 1,000,000,000 + counter`. Start the recovered snapshot at counter `0` and increment for each new standings version. Enforce `0 ≤ counter < 1,000,000,000` and `1 ≤ generation ≤ 9,007,198` before serving frames to keep versions within the exact JSON integer range. Stop or rotate the generation before a range is exhausted.

**Correctness and tuning.** An A3 ingest host sends a lightweight `generation_probe` over the existing snapshot RPC channel immediately after that channel becomes ready and every **5 seconds** afterward, configurable. Keep at most one probe in flight, with a **2-second** reply timeout and correlated responses. The responder reads the ready consumer's generation from memory. A timeout keeps the last known generation and the current display. Discovering a higher generation from either a reply or a live update requests fresh snapshots for all active subscriptions, including quiet or empty ones. One probe is sent per host per interval, independent of subscriber count. With a healthy RPC path, quiet boards discover a restart at the next poll plus RPC and snapshot time. An outage can extend that delay.

On discovering a newer generation, advance the host's minimum generation before resubscribing. Accept a snapshot only when its request token still belongs to the current subscription attempt, its generation is at least that minimum, and its version cannot regress the installed view. Keep the last applied version through resubscription. Drop lower-generation frames, even if they arrive on an older RPC after recovery began. While a fresh snapshot is outstanding, use the existing recovery pattern of retaining the newest eligible live update and applying it if it is newer than the returned snapshot. Normal initialized subscriptions receive live notifications in board order. The current A2 snapshot callback checks subscription identity and then installs the returned version. A3 needs the generation and version guards as well. [A2 snapshot and resync](../server-v2/src/main/java/leaderboard/LeaderboardSessions.java)

**Measurements.** Preserve the A2 metric of ingest `serverTimestamp` to WebSocket client receipt and label it push latency. It starts immediately before the ingest host sends to its WebSocket session, so it omits consumer and backplane time. For the live path, separately measure A2 event `sourceTimestamp` to client receipt and aggregate-to-client delay using the original version and timestamps. Report versions generated, sent to the broker, and actually received by the subscribed client. Count duplicate, missing, and recovery frames explicitly. Compare version coverage within each generation and subscription interval. Keep recovery snapshots and corrections outside the normal swipe-update latency cohort. If a later experiment enables coalescing, report coalesced counts and delivered-update latency as a separate cohort. [A2 WebSocket latency calculation](../client-part2/src/main/java/websocket/LeaderboardSubscriber.java) · [Notification payload](../leaderboard-common/src/main/java/model/LeaderboardUpdate.java)

## PostgreSQL restart fence

**Correctness.** Create `skitrak.consumer_owner` with exactly one seeded row, `singleton = TRUE` as a checked primary key and `generation bigint NOT NULL` initially `0`. Every v3 write path, including a retry, must use the same fence on the same JDBC connection and transaction. The examples below use `$1` for the bound JSON batch.

**Ordinary writer transaction**

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT generation FROM skitrak.consumer_owner WHERE singleton FOR SHARE;
-- Require exactly one row and equality with the writer's startup generation.
-- On mismatch or missing row, ROLLBACK and retire the stale writer.
SELECT * FROM skitrak.record_swipes($1::jsonb);
COMMIT;
```

`FOR SHARE` locks are compatible with other writers' shared locks and conflict with an update of the generation. The lock remains held through the swipe transaction's commit or rollback. Keep JDBC autocommit off for the whole block. `FOR KEY SHARE` would allow a non-key update to `generation`, so it would leave the race open. The shared row lock can add per-batch overhead. Concurrent writes can still contend on the same skier totals independently of the fence. [PostgreSQL row locks](https://www.postgresql.org/docs/17/explicit-locking.html)

**New owner transition**

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
UPDATE skitrak.consumer_owner
SET generation = generation + 1
WHERE singleton AND generation < 9007198
RETURNING generation;
-- Require one returned generation and confirmed COMMIT before activation.
COMMIT;
```

The update waits until previous writers holding `FOR SHARE` commit or roll back. A transaction that began earlier but takes the fence lock later sees the new value at `READ COMMITTED` and fails its generation check. A wait timeout or ambiguous transition commit leaves startup unready. With one authorized starter, resolve startup by obtaining another generation with a confirmed transition before hydrating. Skipping a generation is safe. An older instance that detects a mismatch closes intake and stops publishing and retrying. Supervise one subscription owner and one starter at a time. The database fence protects durable writes even if an old transaction survives the shutdown deadline. [PostgreSQL Read Committed behavior](https://www.postgresql.org/docs/17/transaction-iso.html)

**Startup hydration after the transition commits**

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT generation FROM skitrak.consumer_owner WHERE singleton;
-- Require the successfully acquired generation before using the snapshot.
SELECT resort_id, day_id, skier_id, total_vertical FROM skitrak.skier_daily_totals;
SELECT event_id FROM skitrak.swipe_events;
COMMIT;
```

Stream both reads into private state, then activate snapshots, probes, and intake. This snapshot begins after old-generation writes have drained. Starting it before the owner transition could exclude writes that commit while the transition is waiting. Keep a resort admission barrier for any later full rebuild. [PostgreSQL Repeatable Read behavior](https://www.postgresql.org/docs/17/transaction-iso.html)

The row fence needs one small schema migration and a shared transaction wrapper. A simpler operational alternative is to start v3 only after proving the previous process and all its PostgreSQL writer sessions have terminated. That is sufficient under strict stop-before-start supervision, but it cannot give a database-enforced boundary when an old pooled connection is still alive. A standalone generation read or a lock on one leader connection leaves other writer transactions exposed. Shared and exclusive transaction-scoped advisory locks could provide the same barrier if every writer participates, but they would still need a durable generation value for snapshots.

**Isolated SQL verification.** On local PostgreSQL 17.12, two generation-1 connections held `FOR SHARE` together and each staged a real `record_swipes` call. Takeover remained blocked after the first committed and succeeded after the second committed. A generation-1 transaction opened before takeover but taking its lock afterward observed generation 2 and rolled back. The subsequent hydration snapshot contained both committed IDs and totals of two runs and 274 feet. This verifies the SQL locking mechanics. The v3 JDBC wrapper and restart path are implementation tests.

## Shutdown and channel failure

**Correctness.** Close admission and cancel consumers first. Held deliveries stay unacknowledged. Keep the channels, aggregation pool, writer pool, publisher, timers, and failure and ACK settlement open. Process all queued admitted aggregation work while forcing partial batches out, including those submitted after drain began. Continue posting and executing outcomes until accepted work is settled or the deadline expires. Flush ready ACK prefixes before closing healthy channels. Drain live notifications within the same deadline. If it expires, stop new attempts and close channels to allow redelivery of unresolved work. Stop executors and close the connection pool after draining or aborting their owned work. The next owner's fence waits for old transactions and rejects old future attempts before hydration. Generation-specific held deliveries and ACK records follow [the channel failure rule](#admission-and-delivery-order). [RabbitMQ consumer cancellation](https://www.rabbitmq.com/docs/consumers)

Shutdown must avoid three dependencies. Writers cannot stop while accepted aggregation tasks can still enqueue writes. Aggregation cannot stop while a writer or DLQ task can still post a result. Channel closure cannot precede the final safe ACK flush except at the deadline or on connection failure. A JDBC timeout does not establish that the old transaction rolled back. The database fence provides that recovery boundary.

## Configuration and measurements

| Dimension | Proposed configuration and checks | Class |
|---|---|---|
| Intake and aggregation pools | Separate positive pool sizes `consumer.threads` and `aggregation.threads`. Start with four each on the local test configuration. Per-resort serialization applies independently of pool size. | A3, Tuning |
| Capacity and prefetch | Configure `prefetch`, `globalCapacity`, `resortCapacity`, publication credits, and delivery payload budget. An illustrative ten-resort start uses `Pᵣ = 250`, `C = 2,000`, `Lᵣ = 250`, and a base publication budget of `2 × C` credits. Prior unconfirmed notifications can reduce admission headroom. These are unmeasured starting points. | Correctness, Tuning |
| Batch composition and flush | Default `mixed` with `single-resort` as an alternative. Start with target 500 and 100 ms. In a healthy generation, filling a single-resort batch needs `B ≤ min(Pᵣ, Lᵣ, C)`. Filling a mixed batch needs `B ≤ min(C, Σ min(Pᵣ, Lᵣ))` over eligible resorts. Actual arrivals, outstanding retries, and ACK gaps lower available capacity. | A3, Tuning |
| Writers and JDBC | Start with two writer threads and two dedicated connections. One connection per active transaction. `W × B` permits are needed for `W` full batches simultaneously in flight. Leave room for reads or use a separate read pool. Configure connection, statement, retry, breaker, and shutdown deadlines. | Correctness, Tuning |
| Fairness and benchmark design | Configure the completion burst, drain task and time quantum, limits, and retry delays. A3 calls for up to five configurations across sizes 100, 500, 1,000, and 5,000 and intervals 100, 500, and 1,000 ms. Raise credit for larger runs if measuring size-triggered batches. Count actual batch sizes and size, timer, and forced flushes separately. | A3, Tuning |

Measure pending count and age by stage and resort, holding depth, completion wait, pool utilization, database transaction and connection wait, retries, circuit state, ACK gaps, committed swipes per second, and live publication latency. Record the ratio of size-triggered and timer-triggered batches with the workload and writer count. To make one 5,000-row mixed batch possible with ten equally busy resorts, prefetch and resort caps of 600 with global capacity at least 5,000 meet the size bound. A single-resort run needs prefetch and a cap of at least 5,000 at that resort, and global capacity above its cap if other resorts need reserved room. Both examples still need sufficient arrivals. A 5,000 target that consistently flushes by timer is evidence about arrivals and credit.

## Reuse and implementation boundaries

| Reuse from A2 | Consumer v3 change |
|---|---|
| RabbitMQ routing and the A2 nine-field payload | Put receipt, ordered parsing, and validation on v3 intake lanes. Add controlled channel generations and durable failure settlement. |
| `ResortSerialExecutor` and existing ranking and snapshot concepts | Keep one resort state owner, adapt its bounded queues and drain quantum, and restore state under ADR-0001. |
| `BatchingSwipeProcessor` FIFO, round-robin, and size-or-time logic | Use one selector for both batch compositions. Add a concurrent PostgreSQL writer pool and lifecycle reservations through outcome settlement. |
| `BatchAcknowledgements`, publisher, snapshot responder, and backplane | Preserve channel-scoped gap handling and the existing standings payload. Separate ACK I/O from state updates. Add generation-aware recovery in A3. |
| Tested PostgreSQL schema and `record_swipes` | Use the existing event and totals transaction. Add the owner fence around each v3 write transaction and bootstrap. |

## Required verification before load testing

| Test level | Required cases |
|---|---|
| Unit | Exact string IDs including case variants, matching duplicates, pending conflicts, partial-reservation unwind, duplicate or stale callbacks, exactly-once release, both batch selectors, flush reasons, timer and drain behavior, SQL error classification, version overflow guard, stale snapshot rejection, and ACK gaps. |
| Concurrency | Parallel resorts with FIFO parsing, simultaneous callbacks from both writers, one active resort drain, an enqueue racing with yield or idle, completions admitted at full intake, round-robin admission under a hot resort, retry preserving a claim, reconnect generation invalidation, and shutdown during concurrent intake, DB commit, and DLQ settlement. Verify that exhausted publication credits pause new admissions while existing compensations and settlements can finish. |
| Isolated PostgreSQL and RabbitMQ integration | Mixed-batch rollback with bad input, overlapping commits to the same skier totals, commit followed by lost ACK and restart, uncertain commit replay, failure before commit and correction, DLQ confirm before source settlement, breaker recovery with bounded memory, and deadline shutdown with an old writer fenced. Exercise the actual JDBC transaction wrapper with one writer holding the fence while another begins before takeover and obtains its lock afterward. Verify an initialized WebSocket subscriber receives every ordered top-N transition in a fault-free run and a quiet subscriber receives a corrected or empty snapshot after restart. Delay an older probe and snapshot reply until after the new generation is known, then verify both are ignored. |
| A3 performance | Run the schema suite, then the batch comparisons and the 500K baseline, 1M stress, and endurance workload. Verify unique durable rows, live standings, queue drain, actual batch mix, and latency for publication and database commit separately. |

## Decisions for approval

1. **Publication contract.** Approve the conservative A2-compatible live path with one update per changed top N and the A3 generation probe for snapshot recovery. The probe interval is a configuration value.
2. **Restart fence.** Approve the singleton PostgreSQL owner row and the `FOR SHARE` protocol tied to each writer transaction. All v3 write paths must use it, and deployment must supervise one owner during startup. The hydration and restart tests must exercise this same wrapper before the implementation can claim the guarantee.

The batch mode defaults and scheduling values are starting configurations. Benchmark results will determine production-sized settings.

[Assignment 3 brief](</Users/lincai/.codex/attachments/63c84e2f-05e0-4d32-8f75-3ba1606e2da9/Pasted text.txt>) · [Database validation report](../results/database-validation/DATABASE_VALIDATION_REPORT.md)
