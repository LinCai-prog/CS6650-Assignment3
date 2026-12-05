# Assignment 3 AWS deployment and integration results

The four existing Amazon Linux 2023 instances in Oregon were deployed through SSH. Deployment started 2026-12-04 at 22:44:50 UTC. The integration assertions finished at 22:55:51 UTC, about 11 minutes later. The deployed code is Git revision `6e3c92f8ed6adbac65b9fa820a853af2f80fa7c1`. Application source and existing local benchmark artifacts were unchanged. [Build](jdk11-build.log) · [Artifact hashes](artifacts.sha256) · [Redacted commands and configuration](REPRODUCE.md)

## Deployment checklist

| Status | Requirement | Evidence |
| --- | --- | --- |
| PASS | PostgreSQL 17.12 initialized or migrated with repository SQL. HBA accepts only the approved app role and host combinations over TLS. Existing local administrator access worked. | [Schema, HBA, grants and rollback smoke test](postgres-deploy.log) |
| PASS | PostgreSQL monitoring and durability settings verified. `pg_stat_statements` 1.11 is collecting. `track_io_timing`, `log_lock_waits`, TLS, `fsync` and `synchronous_commit` are on. | [PostgreSQL deployment](postgres-deploy.log) · [Runtime snapshot](postgres-runtime.log) |
| PASS | Actual database logins and role permissions from all three app hosts. The Processing writer acquired the fence and performed writes inside a rolled-back transaction. Both ingest readers executed queries and received permission denied on an update. PostgreSQL rejected non-TLS connection attempts from every app host. | [Processing](processing-db-role.log) · [Ingest 1](ingest1-db-role.log) · [Ingest 2](ingest2-db-role.log) |
| PASS | Private RabbitMQ 4.4.1 and ten dedicated swipe queues. Consumer v3 started as one owner and recovered as generation 2 after the test restart. | [Broker startup](rabbit-deploy.log) · [First owner](consumer-start.log) · [Consumer restart and metrics](integration/consumer-final-journal.log) · [Final queue topology](rabbit-final-topology.log) |
| PASS | Two Java 11/Tomcat 9.0.124 ingest services. Both health responses report `leaderboardReady: true` after validation. | [Ingest 1](integration/ingest1-final-health.json) · [Ingest 2](integration/ingest2-final-health.json) · [Tomcat version check](ingest1-tomcat-retry.log) |
| PASS | Deterministic, 1K, and 10K end-to-end integration through SSH tunnels. | [Assertions](aws-integration.log) · [Suite result](integration/result.json) · [Final database counts](integration/final-database-counts.txt) |
| BLOCKED | ALB discovery and configuration through AWS CLI. No usable local profile was present and the existing instances returned `NoCredentials`. Per the deployment instruction, configuration is left to the Console. | [Console settings](ALB_CONSOLE.md) · [CLI identity result](db-inventory.log) |
| NOT RUN | ALB target health, public HTTP/WebSocket traffic, and listener routing. | [Post-Console verification](ALB_CONSOLE.md) |
| NOT RUN | AWS performance benchmarks at 500K, 1M, or endurance scale. AWS fault injection and a DLQ publish were outside this validation. The DLQ is declared lazily on the first handoff. | [Integration scope](aws-integration.py) |
| FAIL | No outstanding failure in the executed deployment checks. See the preserved failed attempts below. | [Suite result](integration/result.json) |

## Deployment endpoints and active settings

| Role | Endpoint | Instance |
| --- | --- | --- |
| PostgreSQL | `172.31.24.245:5432`, database `skitrak`, server certificate verified against the A3 CA | `i-086546c293df6a149`, t3.large |
| Processing | RabbitMQ AMQP `172.31.16.7:5672`, vhost `skitrak-a3`. Management binds only to Processing loopback on port 15672. | `i-07532ccc443446e07`, t3.large |
| Ingest 1 | `http://172.31.29.0:8080/server-v2` on the private network | `i-0d702ca66b7832ef6`, t3.medium |
| Ingest 2 | `http://172.31.45.39:8080/server-v2` on the private network | `i-0083b51aece3b1e2c`, t3.medium |

The APIs are at `/server-v2/health`, `/server-v2/skiers/{id}/stats` and `/server-v2/metrics`. WebSocket upgrades use `/server-v2/leaderboard`. Ingest publishes swipes to RabbitMQ and executes Stats and Metrics queries with the restricted PostgreSQL reader. Consumer v3 consumes the swipe queues, maintains the live leaderboard, and uses fenced PostgreSQL writer transactions. Ingest serves WebSocket frames from the RabbitMQ leaderboard feeds.

Consumer v3 uses mixed-resort batches of 100 with a 100 ms flush interval, four intake threads, four aggregation threads, four writers, six write connections, prefetch and per-resort capacity of 1,200, and global lifecycle capacity of 12,000. The breaker threshold is 3 with 2,000 ms cooldown. Writes have a six-attempt limit and a 30-second retry window, with 100 ms initial backoff and 5,000 ms cap. Each ingest has four reader connections and a 24-channel RabbitMQ pool. WebSocket generation probes are enabled and use the application defaults of 5-second intervals and 2-second timeouts. JDBC uses `sslmode=verify-full` and `/etc/cs6650/postgres-ca.crt`. [Processing snapshot](processing-runtime.log) · [Ingest 1 snapshot](ingest1-runtime.log) · [Ingest 2 snapshot](ingest2-runtime.log)

## Verified integration results

| Run | Successful swipe HTTP responses | Persisted unique swipes | Replayed events | Evidence |
| --- | --- | --- | --- | --- |
| Deterministic | 9 HTTP 201 responses including two replays. Three malformed GETs were separately expected to receive HTTP 400. | 7 | 2 | [Live and recovered WebSockets](integration/deterministic/live-and-recovery.json) · [Metrics API](integration/deterministic/metrics.json) · [SQL rows](integration/deterministic/postgres-swipes.csv) |
| 1K | 1,000 HTTP 201 responses and zero unsuccessful load responses. One additional replay got HTTP 201. | 1,000 | 1 | [Summary](integration/smoke/summary.json) · [Client log](integration/smoke/client.log) · [Request CSV](integration/smoke/swipe_metrics_smoke.csv) |
| 10K | 10,000 HTTP 201 responses and zero unsuccessful load responses. One additional replay got HTTP 201. | 10,000 | 1 | [Summary](integration/medium/summary.json) · [Client log](integration/medium/client.log) · [Request CSV](integration/medium/swipe_metrics_medium.csv) |

The integration suite checked PostgreSQL payload equality and daily totals for all 11,007 unique swipes. It verified zero ready and zero unacknowledged messages for all ten swipe queues. Both ingest hosts served the expected top ten for all ten resorts after recovery and after each paced run. The load client received real live leaderboard updates in all ten resorts in both paced cases. [PostgreSQL row counts](integration/final-database-counts.txt) · [RabbitMQ final queue snapshot](rabbit-final-topology.log)

Skier 42 had four committed runs and 752 vertical while the consumer was stopped and two accepted deliveries were waiting in the queues. Following restart and drainage, the standalone Stats API returned five runs and 1,025 vertical and matched the Metrics API `skierStats` in second and minute bucket queries. The original subscription received five ordered live updates and then a generation-2 replacement snapshot with the expected top ten. [Restart evidence](integration/deterministic/live-and-recovery.json) · [Metrics response](integration/deterministic/metrics.json)

## Recovered setup issues

- The first PostgreSQL script checked a protected file as the SSH user. The corrected run checked access using `sudo` and validated the HBA before reload. [First attempt](postgres-deploy-first-attempt.log) · [Successful run](postgres-deploy.log)
- Initial Tomcat verification ran without access to the application tree. Verification succeeded under the Tomcat service user after assigning the required group access. The staging digest check also initially lacked access to both WARs. Checks under the service user matched both copies. [Initial Tomcat check](ingest1-tomcat.log) · [Version check](ingest1-tomcat-retry.log) · [Initial WAR check](app-artifact-deploy.log) · [Verified WAR 1](ingest1-start.log) · [Verified WAR 2](ingest2-start.log)
- Ingest first checked for the snapshot responder queue before Consumer v3 declared it. Health showed ready after the consumer started, and the restart/WebSocket assertions passed. [Broker startup timeline](integration/rabbit-final.log) · [Health](ingest1-health.log)
- SSH reported an OpenSSH warning that the negotiated key exchange was not post-quantum. Host-key checking remained enabled and SSH authenticated successfully. [Example connection log](integration/ssh-ingest1.log)

## AWS use and remaining operations

The test used the four already-running EC2 instances, two t3.large and two t3.medium, with their existing root filesystems. The sampled usable root filesystems were about 40 GiB on PostgreSQL and about 20 GiB on each application host. RabbitMQ uses a persistent Docker volume on Processing. Host memory, load, disk, and selected service metrics were captured as point-in-time checks. The 11-minute deployment and validation window does not measure total instance uptime or charges. Account billing, CPU credits, and ALB LCUs could not be queried. The services and instances remain running. [Runtime evidence](processing-runtime.log) · [PostgreSQL monitoring](postgres-runtime.log)

1. Set up or reuse the dedicated A3 ALB and target group in the Console, then verify both targets and the public health and WebSocket routes. [Exact settings](ALB_CONSOLE.md)
2. Once the deployed service environment files are verified and no more transfers are needed, remove the temporary password staging files you created. Keep the protected runtime files and approved password records for any continued deployment. Dispose of the private local broker staging copy when no further automated validation needs it.
3. After submission or approved teardown, remove dedicated A3 load-balancer resources if provisioned, and stop or terminate the four dedicated EC2 instances as appropriate. Check and release unused Elastic IPs, orphaned EBS volumes and snapshots, and dedicated security groups after dependency review. Retain the database snapshot or evidence required for grading before terminating its host. Preserve shared VPCs, subnets, resources used by other deployments, and a live grading endpoint if required.
