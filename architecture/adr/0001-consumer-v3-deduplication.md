# ADR 0001 Consumer v3 leaderboard state and event deduplication

**Status** Accepted on November 29, 2026. Implementation pending.

## Context

Consumer v3 updates the visible in-memory leaderboard while PostgreSQL persists swipes in batches. The inbound RabbitMQ delivery becomes eligible for acknowledgement once the required aggregation and durable write succeed. PostgreSQL supplies the committed state for recovery. A2 and its SQLite database remain a separate performance baseline.

Rebuilding standings from totals alone loses event identity. If a swipe takes a skier from 1,000 to 1,200 and the consumer crashes after commit but before ACK, a redelivery could otherwise make a restored board display 1,400 even though PostgreSQL still stores 1,200.

## Decision

1. Maintain **one visible in-memory leaderboard**. Keep a pending registry keyed by `eventId`, with the contribution applied to the board, a processing token, and the deliveries awaiting resolution. A pending entry is also the global claim on its ID.
2. Keep the committed IDs in an exact `HashSet<String>`. Use the original `eventId` and Java `String.equals` semantics. The PostgreSQL key is `text COLLATE "C"`, so case variants of the accepted UUID text remain distinct in both layers. [PostgreSQL schema](../../database/sql/schema.sql)
3. Restore committed totals and committed IDs from **the same consistent PostgreSQL snapshot** before accepting new events. Start a single active Consumer v3 owner after the previous writer has stopped or been fenced. Stream the rows during recovery and make the restored state available once both reads are complete.
4. Protect pending claims and committed membership with **one short process-wide critical section**. The check and claim form one operation across all resort queues. When a write is confirmed, add the ID to committed membership and remove the pending claim in the same critical section. The visible contribution stays in place. A duplicate waiting on the same claim receives the original outcome and adds zero vertical.
5. Serialize ranking mutations, commit and failure completions, and reconciliation on the corresponding `ResortSerialExecutor`. Reject stale completions by matching the processing token. Assign snapshot state and version together. Keep JDBC and network work outside the critical section, and hand immutable write and publication work to their appropriate workers. [A2 resort executor](../../consumer/src/main/java/concurrency/ResortSerialExecutor.java)
6. Keep the claim and contribution while a commit outcome is uncertain. Resolve it through idempotent retry or durable verification before settling it. Once a permanent failure is confirmed and no attempt can still commit, subtract its applied contribution once and issue a newer snapshot if standings changed. ACK eligibility follows the completed state transition and confirmed persistence. [PostgreSQL batch writer](../../database/sql/write.sql)
7. Defer Bloom filtering until Consumer v3 measurements show that retained-ID heap, GC, or restart time materially limits the workload.

## Rationale

A2 already uses exact string membership. Extending that pattern with startup hydration makes the duplicate decision local and exact while keeping PostgreSQL lookups off the normal live path. The standalone JVM experiment measured 58.43 MiB for 500,000 IDs and 116.07 MiB for 1,000,000 IDs. Those sizes support starting with the simpler representation. The pending registry tracks only unresolved events and lets the board reconcile a failure without maintaining a second full ranking. [A2 in-memory store](../../consumer/src/main/java/storage/InMemoryLeaderboardStore.java) · [JVM experiment](../../results/consumer-memory/event-id-set/README.md)

## Alternatives considered

| Alternative | Reason for deferral or rejection |
|---|---|
| PostgreSQL lookup before every aggregation | Adds a database round trip and an availability dependency to the live path. A local claim would still be needed for concurrent deliveries. |
| Bounded exact cache as the sole membership check | A cache miss after eviction or restart cannot establish that the event is new. This would require an enforceable replay horizon. |
| Optimistic handling of unknown duplicate IDs | Can briefly double-count after restart. The existing writer returns newly inserted IDs, so recovery from an uncertain commit would need a way to distinguish an earlier successful attempt from a pre-existing duplicate. |
| Bloom filter with exact checks | Uses much less heap, but possible matches need PostgreSQL verification. That adds lookup queues, outage behavior, and filter sizing and rebuild work. |
| Two full standings structures | The pending contribution supplies enough information to settle or compensate an event on one board. Duplicating the ranking would add memory and synchronization work. |

## Consequences and limits

- Committed membership grows with the **total retained A3 event history**. The standalone measurements exclude pending work, standings, heap peaks, and process RSS. Endurance testing must measure whole-consumer heap, GC pauses, and startup hydration time.
- Initial recovery depends on PostgreSQL availability. Correctness assumes one authoritative writer and a consistent snapshot. Multi-owner recovery needs a separate coordination design.
- A hot snapshot can temporarily include uncommitted contributions. Recovery needs a version or resynchronization policy that lets connected subscribers accept a rebuilt or corrected board. This decision covers current standings and leaves durable replay of intermediate WebSocket updates to a separate design.
- Pool sizing, buffer topology, admission rules, and how completion callbacks always get service at saturation are open for the next architecture decision.
