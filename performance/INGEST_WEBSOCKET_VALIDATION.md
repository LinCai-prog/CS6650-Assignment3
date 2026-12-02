# Ingest WebSocket deployment verification

Date: November 9, 2026

## Assignment pipeline

`Client -> ALB -> [ingest servers] -> Queue -> Consumers -> (backplane) -> WebSocket subscribers`

The subscriber initiates a persistent WebSocket connection through the ALB to one
ingest host. Changed standings flow from the processing consumer through RabbitMQ
to all ingest hosts; each sends them along its existing subscriber connections.
The ALB routes a swipe to one host; RabbitMQ copies leaderboard updates to every
host's separate notification queue.

## Deployment

All four ingest hosts run the same verified WAR:

| Host | Public IP | Readiness |
|---|---|---|
| Ingest 1 (lab1) | 35.162.133.192 | Real backplane and snapshot service ready |
| Ingest 2 | 54.190.168.84 | Real backplane and snapshot service ready |
| Ingest 3 | 35.95.71.228 | Real backplane and snapshot service ready |
| Ingest 4 | 34.216.60.33 | Real backplane and snapshot service ready |

WAR SHA-256: `df0f9337f2f8df994d8898e98a29a268d13b4a485e71831d34946cdd80b8500d`

The processing consumer also runs the new authoritative snapshot responder.
Initial snapshots come from SQLite over RabbitMQ request/reply; the ingest hosts
have no separate SQLite copies. The old dedicated `cs6650-websocket` service is
stopped and disabled. Its Java process exited with normal SIGTERM status 143;
its retired systemd failure flag was cleared after confirming graceful cleanup.
The processing consumer remains active.

Every replaced WAR and the processing JAR/database have rollback backups. Their
exact remote paths are recorded in `deployment-results.json`.

## Verification

- **68 automated tests passed:** shared protocol 2, ingest sessions 8, consumer 58.
- The dependency-free client validation checks passed.
- Eight clients connected through the ALB, covering **all four** ingest hosts.
- 14 controlled HTTP requests produced 13 unique swipes and 12 changed standings.
- Every connected subscriber received every controlled change: **96 deliveries**.
- A below-cutoff swipe and a replayed event produced no extra broadcast.
- A fresh subscriber received the correct already-persisted nonempty snapshot.
- Receiving host IDs stayed consistent for each connection across all updates.
- The rebuilt client ran a single **1,000-swipe** smoke test through the ALB.
- HTTP success: **1,000**; HTTP failures: **0**; unique database increase: **1,000**.
- Smoke throughput: **405.84 requests/second**.
- Actual leaderboard changes: **1**; delivered updates: **1**; invalid payloads: **0**.
- Pending outbox notifications after drain: **0**.
- Final processed-event count: **1,419,122**.

The RabbitMQ check found exactly four queues bound to leaderboard updates, one
per ingest host. All resort, live update, reply and snapshot queues had zero ready
or unacknowledged messages. The dead-letter queue contained one message and was
left untouched; it was not included in claims about active-queue drain.

## Endpoint

`ws://cs6650-ingest-alb-972956563.us-west-2.elb.amazonaws.com/server-v2/leaderboard`

No SSH tunnel is needed by the updated client. Each subscriber has its own cookie
jar, ready to use ALB cookie affinity when enabled.

## Scope and remaining work

ALB listener/target attributes were not modified. A prior health request returned
no AWS stickiness cookie, so cookie affinity on reconnection and the configured
idle-timeout value have not been verified. Persistent connection routing and
all-host backplane delivery were verified. Full target-failure testing, dynamic
consumer scaling, latency tuning and the larger benchmark matrix remain separate
work. This small smoke test is not a scalability benchmark.

## Evidence

`deployment-results.json`, `alb-controlled-checks.json`, `verification.json`,
`alb-smoke-client.log`, and `swipe_metrics_smoke.csv` contain the source results.
