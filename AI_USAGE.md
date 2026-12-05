# AI Usage Reflection — CS6650 Assignments 2 and 3

For this submission, see the [Assignment 3 decision and evidence log](#11-assignment-3-decision-and-evidence-log) and the [shared transcript reference](transcripts/README.md). Sections 1–10 preserve the Assignment 2 reflection.

## 1. Overview

**AI Tool:** OpenAI ChatGPT  
**Project:** CS6650 Assignment 2 — Message Distribution and the Real Leaderboard

I used ChatGPT as a technical learning assistant, architecture discussion partner, and debugging aid while developing this distributed system.

My use of AI focused on understanding system behavior, evaluating concurrency and reliability trade-offs, interpreting test results, and reviewing implementation strategies. I did not treat AI-generated explanations as automatically correct. I questioned recommendations, compared them with assignment requirements, and used testing evidence to evaluate their validity.

This reflection distinguishes actual discussions (summarized in English) from retrospective technical analysis written after implementation. The summaries are not verbatim chat transcripts.

## 2. Areas Where AI Was Used

| Area | Purpose |
|---|---|
| System architecture | Understand the data flow between Ingest, RabbitMQ, Consumer, SQLite, and WebSocket |
| RabbitMQ | Discuss connection pooling, channel ownership, message acknowledgment, and recovery |
| Concurrency | Reason about consumer threading, per-resort ordering, and shutdown behavior |
| Reliability | Evaluate idempotency and at-least-once delivery guarantees |
| WebSocket | Investigate connection locality, message delivery, and push latency |
| Performance | Interpret 500K request results, queue backlog, and SQLite persistence |
| AWS deployment | Troubleshoot EC2, ALB, service configurations, and instance consistency |

## 3. Selected Technical Discussions

### Question #3 — Why Should Idempotency Be Tested Separately?

**Category:** Actual discussion, summarized in English.

**My question:**

"I do not want to skip idempotency validation. I only want to avoid repeating infrastructure startup and health checks unnecessarily at this point."

**Technical reasoning:**

RabbitMQ consumers using at-least-once delivery may receive a message more than once, for example when a consumer processes a message but disconnects before its acknowledgment reaches the broker.

Therefore, successful HTTP requests alone do not establish exactly-once aggregation.

I wanted a focused test to ensure that two deliveries with the same event ID resulted in only one database aggregation.

**My decision:** I rejected skipping the idempotency test merely because infrastructure health checks had already passed.

**Validation:** Two HTTP requests using the same `X-Event-ID` returned HTTP 201, while the database contained one corresponding processed-event record.

**What I learned:** Testing infrastructure availability and testing application correctness are separate responsibilities.

### Question #4 — Why Was the Consumer Shutdown Test Omitted?

**Category:** Actual discussion, summarized in English.

**My question:**

"Why was `ResortConsumerShutdownTest` omitted? Shouldn't it be run in addition to `TaskAdmissionGateTest`?"

**Technical reasoning:**

A shutdown mechanism must address multiple possible concurrency problems.

`TaskAdmissionGateTest` can verify whether new work is rejected after shutdown begins. However, that alone does not prove that previously accepted tasks finish safely or that the consumer stops without races.

A more comprehensive shutdown test should consider in-flight tasks, acknowledgments, executor termination, and resource cleanup.

**My decision:** I challenged the incomplete test plan and insisted that consumer shutdown behavior be evaluated separately.

**Verification status:** The project includes shutdown-related tests, but a successful independent shutdown-race execution must be documented before claiming the complete scenario passed.

**What I learned:** Passing one concurrency test does not necessarily establish correctness across an entire service lifecycle.

### Question #5 — Does Increasing WebSocket Drain Time Fix the Problem?

**Category:** Actual discussion, summarized in English.

**My question:**

"Is increasing the WebSocket drain timeout really required by the assignment? Would it fix the underlying issue, or only make the client wait longer?"

**Technical reasoning:**

The WebSocket drain period keeps subscriptions open after HTTP traffic ends, allowing delayed notifications to arrive.

Increasing this interval may increase the number of observed updates, but does not necessarily resolve slow consumer processing, delayed broadcasts, or inefficient notification delivery.

The assignment requires real leaderboard notifications, not merely a longer waiting period.

**My decision:** I questioned treating a longer timeout as a system-level performance fix. I retained the drain period as an observation mechanism and analyzed push latency separately.

**Validation:** In the single-ingest 500K run, 401,949 updates were observed after the 120-second drain, with WebSocket P95 push latency of 77,917 ms.

**What I learned:** A measurement workaround should not be confused with correcting the underlying bottleneck.

## 4. Retrospective Technical Analysis

The following questions were written after implementation to document the technical reasoning and trade-offs I studied. They are not presented as verbatim historical AI conversations.

### Question #7 — Why Use a RabbitMQ Channel Pool?

RabbitMQ channels should not be shared concurrently by multiple publishing threads.

Opening a new channel for every HTTP request would introduce avoidable overhead and resource consumption. A channel pool allows threads to borrow and return channels while maintaining exclusive ownership during publishing.

**Design rationale:** Use reusable connections and a bounded channel pool instead of opening a channel for every operation.

**Critical consideration:** Pool size, acquisition blocking, channel invalidation, and connection recovery can influence request throughput and failure behavior.

### Question #8 — Does HTTP 201 Guarantee Message Persistence?

HTTP 201 indicates that the server accepted a request according to its response logic. It does not automatically prove that the consumer has persisted the event.

Publishing to RabbitMQ, receiving a broker confirmation, consuming the message, and committing the database transaction are distinct stages.

**Critical distinction:** A positive HTTP response must not be treated as evidence that the complete asynchronous pipeline has finished.

**Verification approach:** Compare successful client requests with the eventual SQLite event count and RabbitMQ queue state.

### Question #10 — How Should At-Least-Once Delivery Interact with SQLite Idempotency?

At-least-once delivery supports retry and recovery but permits duplicate delivery.

The consumer must therefore identify previously processed event IDs and avoid applying their vertical totals again.

**Design rationale:** Persistent deduplication is preferable to relying only on an in-memory set because it can survive consumer restarts.

**Critical consideration:** Deduplication and aggregation must be coordinated transactionally so that a crash cannot leave an event marked processed without its corresponding state update, or vice versa.

### Question #12 — Why Is a WebSocket Backplane Necessary?

A WebSocket connection belongs to a particular server process, while the consumer calculating the leaderboard may execute elsewhere.

The consumer cannot assume that a subscriber is locally connected.

**Design rationale:** Separate the event-processing service from WebSocket connection management and use a messaging backplane to distribute leaderboard updates.

**Critical consideration:** The notification path must deliver updates to the server holding each relevant subscription. Connection routing, message ordering, and broadcast overhead all affect correctness and scalability.

### Question #13 — How Can We Verify a 500K Load Test Beyond HTTP Success?

A successful HTTP load test provides useful throughput and latency measurements, but does not independently prove that every event was processed.

**Validation method:**

1. Confirm the HTTP status distribution and expected request count.
2. Record the SQLite `processed_events` count before and after the test.
3. Confirm that RabbitMQ business queues eventually drain.
4. Check for unexpected increases in the dead-letter queue.
5. Evaluate WebSocket delivery and push latency independently.

**Observed result:** The two-ingest 500K test returned 500,000 successful HTTP 201 responses. SQLite increased from 13,027 to 513,027 processed events, and the RabbitMQ business queues eventually drained.

**What I learned:** Distributed correctness must be demonstrated across system boundaries, not inferred from a single API response.

## 5. Suggestions I Accepted, Modified, or Rejected

| AI-related recommendation | My response | Reason |
|---|---|---|
| Use pooled RabbitMQ channels | Accepted as an implementation approach | Avoid per-request channel creation and unsafe concurrent channel sharing |
| Use event-ID-based deduplication | Accepted and tested | Prevent duplicate aggregation under redelivery |
| Skip or defer focused idempotency validation | Rejected | Infrastructure health does not establish duplicate-processing correctness |
| Treat a longer WebSocket drain period as the solution | Challenged | More waiting does not remove processing or delivery bottlenecks |
| Use a limited shutdown test set | Corrected | Shutdown admission and in-flight termination require separate verification |
| Validate 500K through multiple system layers | Accepted | HTTP 201, RabbitMQ state, and SQLite persistence measure different stages |

## 6. An Example of Critical Thinking

One of the most important lessons from working with AI was that a technically plausible suggestion is not necessarily sufficient for a distributed system.

For example, increasing WebSocket drain time could produce a larger observed update count, but it would not necessarily improve real-time delivery.

Similarly, HTTP 201 responses could all succeed while messages remained queued and unprocessed.

I therefore emphasized evidence-based validation rather than assuming correctness from a successful API response or a single passing test.

## 7. Limitations and Transparency

This document records technical reasoning and decisions associated with my AI-assisted development process.

The actual-discussion section contains English paraphrases rather than complete verbatim transcripts. The retrospective section contains reconstructed study questions and technical analysis, not conversations claimed to have occurred.

I have not treated unverified tests as passed or invented missing experimental results.

I remain responsible for reviewing the code, understanding the implementation, validating system behavior, and explaining the engineering decisions included in this assignment.

## 8. Repository

https://github.com/LinCai-prog/CS6650-Assignment2

## 9. Final benchmark follow-up

Codex helped implement and review the ingest-local WebSocket backplane, transactional aggregation/outbox, split consumer timing, guarded benchmark runner and independent warmup pacing. The final metrics and screenshots came from measured runs; the 1M report distinguishes the 236 recorded update frames from 237 database version changes.

Two accepted decisions in the final work were using a broadcast backplane to reach the ingest host that owns a subscription, and validating data integrity by matching event IDs after drain rather than treating HTTP 201 as proof of aggregation. The measured evidence includes real snapshots and completed event-ID checks.

Two recommendations had to be corrected by testing. A passing 900/s 50K screen was not enough to certify 500K: the long run averaged 140.957 ms. Also, the two-ingest 800/s success did not justify assuming the same rate would pass with four ingests: the four-ingest attempt stopped during warmup at depth 1,004. The next accepted plan included a 300/s warmup and 600/s main phase, verified first at 100K and then at 1M. The comparison does not isolate the effect of pacing from all other run-to-run conditions. All warmup events were included in the final statistics.

## 10. Codex conversation reference

[Inspect leaderboard WebSocket updates](codex://threads/01a1c23b-731f-7a10-a6b4-a76748d21ecb)

Copyable Codex address: `codex://threads/01a1c23b-731f-7a10-a6b4-a76748d21ecb`

## 11. Assignment 3 decision and evidence log

This section records actual decisions from the Assignment 3 conversation in paraphrase. The earlier sections describe A2.

| Discussion | Decision and reasoning |
|---|---|
| SQLite and historical swipes | **Accepted the separate-runtime design.** Lin proposed keeping the original A2 consumer and SQLite as a reproducible baseline, then writing new swipes with Consumer v3. A2's stored IDs and totals cannot reconstruct lift history and event timestamps. |
| Commit before live publication | **Rejected the original AI suggestion.** Lin pointed out that waiting for PostgreSQL commit could put the 100, 500, or 1,000 ms flush interval on the live leaderboard path. The accepted design publishes from memory and retains the source delivery until persistence and aggregation succeed. |
| Bloom filter for restart-safe deduplication | **Deferred the AI suggestion.** Lin asked to measure the simpler exact set first. The standalone probe measured 58.43 MiB at 500K string IDs and 116.07 MiB at 1M. Exact membership and consistent startup hydration were accepted for A3. [Measurements and source](results/consumer-memory/event-id-set/README.md) |
| Coalescing normal WebSocket updates | **Corrected after checking the A2 handout.** The earlier AI proposal allowed coalescing. The handout calls for broadcasting a changed top N, so the accepted path emits each normal live transition. Replacement snapshots are for recovery and reconciliation. |
| Admission and old writers | **Accepted with changes from Lin's review.** Lin proposed lifecycle-held permits and separate completion capacity. Lin also raised the check-then-act race in generation validation. The accepted `FOR SHARE` fence stays on each writer's own JDBC transaction through commit. [ADR-0002](architecture/adr/0002-consumer-v3-pipeline.md) |

AI helped translate those decisions into the database migration, Stage 1 JDBC transaction boundary, and tests. The original and reproduced SQL lock experiments are filed separately from the Java integration runs. The evidence covers PostgreSQL fencing and hydration. RabbitMQ, WebSocket recovery, and full workload behavior are later checks. [SQL experiment](results/database-validation/fencing-probe/README.md) · [Stage 1 results](results/consumer-v3/stage1/README.md)

### Stage 3 batching review

| Discussion | Decision and reasoning |
|---|---|
| Queue layout and batch composition | Lin kept A2's per-resort FIFO queues and round-robin pattern. We implemented both mixed and single-resort composition over the same queues, with mixed as the default. |
| Capacity after dequeue | Lin emphasized that moving a request into a transaction must leave its lifecycle permit charged. Stage 3 uses Stage 2's claim reservation across buffering, in-flight work and retained outcomes. The A2 batcher's dequeue-based accounting and inline retry loop were left in the A2 baseline. |
| Empty PostgreSQL result | Lin clarified that `record_swipes` returns newly inserted IDs and that an empty successful result can resolve an earlier uncertain commit. AI added per-event result identity and separate dispositions. The disposable PostgreSQL test hid a successful commit response, replayed the same claims, and verified unchanged totals. |
| Configured versus observed batch size | Lin asked to measure actual batch sizes and distinguish time waiting on the buffer, writer, connection checkout, and transaction. Stage 3 exposes those timings and actual flush counts. The 5,000-event controlled test demonstrates reachability when capacity permits. Production fill rates and throughput remain workload measurements. |

[Stage 3 implementation and execution evidence](results/consumer-v3/stage3/README.md)

### Stage 4 review

- Lin approved Stage 3 after asking for source and log evidence and reiterating that a controlled 5,000-event batch cannot establish real fill rates. The review distinguished PostgreSQL inserts, durable replay confirmations, and duplicate broker deliveries. The HikariCP integration also verified that adding A2's matching SLF4J binding restored the pool logs.
- Stage 4 followed Lin's earlier correction to publish each normal top-ten change in order. The publisher retries the same version. The host uses generation-aware replacement snapshots for recovery. The consumer and publisher now reference the owner session directly, so those gates do not keep the startup collections alive after hydration.
- Lin clarified that a definite failure should reverse one pending contribution and deliver any changed top ten as a newer replacement snapshot. The Stage 4 follow-up connected the batch result token to the reserved correction path. It preserved the contribution when a later failed attempt followed an uncertain commit. The regression injected a lost JDBC reply after a real PostgreSQL commit and kept the simulated DLQ handoff distinct from broker integration.
- Lin asked the final Stage 4 review to distinguish a slow transaction from a batch still waiting in memory. The strengthened PostgreSQL test holds an active JDBC commit with a latch and observes live versions and publisher progress during that hold. A separate controlled scheduler tests the boundary between an in-flight send and queued frames after fencing. This adds evidence without changing the approved ordering or settlement design.

[Stage 4 validation](results/consumer-v3/stage4/README.md)

### Stage 5 settlement review

Lin approved the Stage 4 handoff after the tests held both a PostgreSQL transaction and a publisher. Lin asked to distinguish gaps in Stage 2 and Stage 3 evidence from missing implementation. For Stage 5, the implementation reused A2's contiguous-prefix idea and the approved channel-failure rule. The existing prefetch records became the ACK tracker, and separate channel workers took ready prefixes before network I/O. The new integration test used real RabbitMQ redeliveries with an injected ACK transport error and tested blocked ACK I/O separately from database completion. [Stage 5 results](results/consumer-v3/stage5/README.md)

Lin raised the head-of-line cost of cumulative ACKs and chose to keep the contiguous prefix while measuring it. The implementation records how long an unresolved delivery blocks completed successors, counts ready and in-flight deliveries separately from local prefetch occupancy, and measures deliveries per ACK frame. The metrics distinguish an unresolved delivery gap from a slow ACK transport and keep successful local sends separate from broker confirmation. [ACK metrics validation](results/consumer-v3/stage5/08-ack-metrics-validation.log)

Lin asked about reused channel tags and a crash after commit but before ACK. The follow-up tested a late old-generation callback at the exact same numeric tag and killed a dedicated consumer JVM behind a pre-ACK barrier. The successor consumed RabbitMQ's real redelivery using the restored committed set. The process test also exercised intake cancellation after a real fence. [Restart evidence](results/consumer-v3/stage5/10-process-crash-and-fence-integration.log)

Lin asked for the full Stage 5 fault checklist and a rerun against disposable RabbitMQ and PostgreSQL. The review kept the existing deterministic tests for exact permit release, callback identity, and completion under saturation. It extended the broker checks to establish that opening a contiguous ACK gap fills real prefetch capacity and closing it releases broker credit. It also used an explicit test replay to confirm an uncertain commit with zero inserts, and held that replay's resort completion to verify that the ACK could not run early. The restart test then transferred ownership while a durable replay's ACK was held. The retiring channel settled that replay and cancelled intake. These changes strengthened evidence without changing the accepted implementation. [Broker and PostgreSQL reruns](results/consumer-v3/stage5/12-checklist-disposable-regressions.log) · [Fence during settlement](results/consumer-v3/stage5/14-fence-during-settlement.log)

### Stage 6 recovery and bounded retries

- Lin approved moving from Stage 5 after asking for specific evidence on elapsed-time scheduling, idle transition, and mixed-batch callback routing. The follow-up used a controlled clock, latches, and independently advanced resort drains. The Stage 5 review reused the actual broker and process-crash logs for old delivery tags, fencing during settlement, and the ACK metrics. [Stage 6 review](results/consumer-v3/stage6/README.md)
- Lin requested different actions for transient rollback, permanent failure, uncertain commit, and ownership loss. Lin preferred capped exponential backoff with jitter and asked that retries retain their lifecycle permit and processing identity without occupying JDBC or writer capacity while waiting. The implementation uses one delayed timer entry per claim, then re-enters the existing batch selector with a fresh attempt token after the prior result drains. The implementation uses jitter between half the current capped delay and its full value.
- Lin preferred one database breaker shared across writers and limited probes. The implementation uses one half-open fenced batch and ignores older circuit epochs. A positional data rejection goes through correction and confirmed DLQ settlement without opening the circuit. Disposable runs held a half-open write, injected a lost reply after a real commit, forced a mandatory broker return, and held a PostgreSQL fence across a shutdown deadline. [Recovery execution log](results/consumer-v3/stage6/06-final-disposable-recovery-and-regressions.log)
- Lin asked how a mixed batch isolates one invalid event and stressed that retry exhaustion provides no evidence about an earlier commit. The review confirmed the existing conservative uncertain-commit behavior and added the original database rejection reason, SQLSTATE, and retry counts to the DLQ headers. The disposable follow-up observed another resort ACK while the rejected swipe's DLQ publish was held. It distinguished that tested handoff from the remaining possibility of a duplicate DLQ entry after a crash. [Mixed-resort DLQ evidence](results/consumer-v3/stage6/09-mixed-resort-dlq-metadata.log)
- Lin asked to keep Stage 4 correction, channel identity, fenced hydration, and deadline recovery. The follow-up identified the idle-owner detection gap and added a periodic PostgreSQL check outside the leaderboard send path. It kept the approved protection for frames already in flight and used the owner latch to block queued corrections and new sends. It also retired the local writer at shutdown so an operation waiting to start its write cannot rely on the old local authority. [Fencing and shutdown follow-up](results/consumer-v3/stage6/README.md#fencing-and-shutdown-follow-up)
- Lin pointed out that six total attempts never reach a 5 s backoff ceiling and rejected pausing the whole consumer for one exhausted event. The accepted design counts only actual JDBC attempts and includes breaker waiting in the elapsed deadline. Lin also identified the circular dependency when all claims exhaust during an outage and half-open blocks fresh claims. The accepted correction uses one independent fenced recovery write, then one real batch with normal lifecycle reservations if capacity is available. A zero-insert replay settles its own claim and leaves half-open verification in place. Positive exact lookups may resolve exhausted claims. Further replay requires explicit authorization and leaves the old attempt count intact. Lin kept automatic restart and durable retry counters outside Stage 6. [Final Stage 6 tests and evidence](results/consumer-v3/stage6/README.md#retry-budgets-and-independent-recovery)

### Stage 7 local end-to-end integration

- Lin directed the remaining development and tests to stay local after AWS credits ran out and reserved approval for any AWS use or formal benchmark. AI reviewed checked-in A2 infrastructure as historical evidence and used public pricing pages for planning only. Assignment 2 AWS results and A3 local correctness results remain separate.
- AI reused the eight validated PostgreSQL functions behind the Stats and Metrics APIs. The implementation keeps committed read semantics. The deterministic test made the tradeoff observable by accepting a swipe while the consumer was stopped and checking that stats advanced only after persistence resumed. The load client writes the Metrics API result and preserves independent payload evidence for PostgreSQL and WebSocket checks.
- AI initially treated a brief Tomcat startup disconnect as fatal. The first retry then exposed an incorrect readiness dependency. Ingest health waits for a snapshot responder, and the consumer needs the source topology. The correction initializes topology, starts the consumer, then checks ingest health. Failed logs were retained alongside the successful deterministic, 1K and 10K executions. [Stage 7 evidence](results/stage7/README.md)

### Local Assignment 3 performance experiments

- Lin approved the five workload configurations and the local 500K, 1M and endurance experiments, and kept AWS outside the approved scope. Lin asked to treat the results as submission-quality evidence. The benchmark kept the same A3 schema and Consumer v3 and used a fresh PostgreSQL and RabbitMQ stack for each run, with two local ingest instances and an NGINX edge.
- Lin's earlier distinction between a configured batch target and realized batch size shaped the analysis. AI kept the same input rate across the five profiles and recorded actual size distributions and flush triggers. The selection rule treats commit throughput and delay as separate observations. HTTP success, database commits, and WebSocket latency have different boundaries.
- The first AI-written runner mistakenly required the lazy dead-letter queue to exist and launched on an error sample. The guard stopped the attempted benchmark. All 2,308 captured HTTP successes were present in PostgreSQL, along with seven events that had no captured client outcome. The corrected sampler differentiates an absent DLQ from incomplete resort metrics, and admission to the benchmark requires a valid initial sample. The partial data, rerun, and exact payload comparisons are preserved. [Benchmark session](results/local-benchmarks/20261201-local/README.md)
- AI checked both copies of the A3 handout independently of the A2 AWS instructions. A3 specifies the workload and evidence, so local measurements are reported as local. AWS and the historical A2 measurements remain separate.
- The five completed comparisons showed that a 100 ms flush reduced waiting substantially at 600/s. The size-100 and size-500 variants filled almost identical timer batches at that rate, so the small score difference could be run variation. The higher-rate probe exercised the selected 100-event trigger and justified the endurance pace better than an input-rate assumption.
- AI inspected the broad query plans and isolated a read-only work_mem experiment. The participation sort continued to spill at 1M and 1.904M even when allowed more memory, and the endurance samples showed I/O pressure concentrated in non-time-leading indexes. The report separates those observations from the application's throughput and keeps the deployed PostgreSQL settings unchanged. [Bottleneck evidence](results/local-benchmarks/20261201-local/investigation.md)
- The post-run Maven check initially failed on Mockito's self-attach restriction. A second run preloaded the same Byte Buddy agent and passed. The evidence retains both outcomes. [Initial Maven log](results/local-benchmarks/20261201-local/jdk11-verify.log) · [Passing rerun](results/local-benchmarks/20261201-local/jdk11-verify-with-agent.log)


### AWS evaluation and monitoring correction

- I confirmed directly with the instructor that the 500K, 1M and 30-minute endurance workloads must be completed on AWS. The earlier reading of the written handout missed that clarification. I asked to make AWS the primary evaluation and retain the earlier local report as supporting evidence. We retained the original PDF for provenance and revised the scope statement in the new local appendix.
- The first AWS baseline and stress attempts stopped on the stale-telemetry guard. I challenged the inference that regular broker timestamps ruled out a client-side freshness problem. I asked to inspect the complete path and test any fix before using it. With a paused dummy sender, AI reproduced the original reader stopping at an expired buffered row even though a fresh row was already waiting. The corrected reader checks available records before evaluating the same five-second limit, preserves the resort depth limit and logs both source and client timestamps. I decided to keep the interrupted runs as failures and the exact cause of those historical delays unverified. [Guard experiment](results/aws-benchmarks/20261204T232133Z/TELEMETRY_INVESTIGATION.md)
- I asked whether two ingest instances could account for the telemetry delays or limit throughput. The monitoring path bypasses both ingest nodes and the ALB. The captured target request counts were nearly equal and ingest CPU was materially lower than CPU on shared Processing. I agreed to keep two targets and asked that the report flag unavailable Tomcat busy-thread, per-target latency, and broker-confirm latency measurements. This avoided drawing a scaling conclusion from aggregate HTTP response time. [Layer evidence](results/aws-benchmarks/20261204T232133Z/MONITORING_RELIABILITY.md)
- I kept the same offered rates and full event counts after removing the submission-clock constraint. I asked to repeat all five batch comparisons on AWS, keep the local comparisons separate, and discuss any materially different AWS preference before changing the deployed configuration or doing more test runs. The analysis uses the measured batch distribution, flush triggers and latency rather than treating the configured target as the number of events in a transaction. [Tuning protocol](results/aws-benchmarks/20261204T232133Z/TUNING_METHODOLOGY.md)
- I chose to keep the existing in-memory leaderboard and PostgreSQL aggregates and defer a separate Redis result cache. The AWS skier Stats, top-100 and visited-resort queries had no measured latency need for it. Broad analytics can still be expensive, which led us to discuss window reuse, commit-aware freshness, and future rollups without altering the benchmark. [Cache decision](results/aws-benchmarks/20261204T232133Z/CACHE_DECISION.md)
- I considered Ethernet after a stress interruption and then decided to keep Wi-Fi because Ethernet was unavailable. I volunteered that I might have moved the MacBook during an earlier run. Before the retry, I kept it stationary and connected to power and asked for another preflight. The measured connection checks passed. The automated preflight flagged a generic diagnostic burst, so AI checked it against the active interface and nearby HTTP and broker samples, and saved both assessments. The benchmark's rate, infrastructure and five-second guard stayed fixed. [Stationary Wi-Fi evidence](results/aws-benchmarks/20261204T232133Z/wifi-preflight-013250/reviewed-result.json)
