# SkiTrak database validation

The inputs are synthetic PostgreSQL test data. The base and supplemental fixtures use the nine A2 swipe fields and the A2 lift lookup. Their `serverId` values identify them as fabricated fixtures.

## Run the full suite

Use Python 3.9 or later and a running Docker engine. From the Assignment3 root, run the following commands. Docker can also pull the image automatically if it is missing.

```sh
docker version
docker pull postgres:17
python3 database/tests/run-swipe-contract.py --all
```

The runner starts a fresh container with networking disabled, no published port, and an anonymous data volume. It mounts only `setup.sql` and the schema SQL directory read-only. It creates the write and query test databases from `template0`, then applies `database/setup.sql` in both. Setup loads schema and indexes, the owner and recovery probe rows, the batch writer, and the query functions in that order. The runner removes its container and anonymous volume in a cleanup step. Existing PostgreSQL instances and RabbitMQ queues are outside this test path.

Every full run creates a new timestamped directory in `results/database-validation/`. `run.log` records setup, assertions, errors, cleanup, and the overall result. `query-results.md` records expected and actual rows with PASS or FAIL. `query-plans.txt` contains the PostgreSQL configuration, workload counts, and full `EXPLAIN (ANALYZE, BUFFERS)` output. A failed run exits nonzero and retains the log and any completed results.

## Test files and scope

| File | Coverage |
|---|---|
| [`fixtures/synthetic-swipes.json`](fixtures/synthetic-swipes.json) | Eight messages and seven unique IDs, including an exact replay, repeated lifts, and a timestamp with a UTC offset. |
| [`fixtures/synthetic-query-swipes.json`](fixtures/synthetic-query-swipes.json) | Three additional events for ranking ties and the UTC midnight boundary. |
| [`swipe-contract.sql`](swipe-contract.sql) | Standalone JSON parsing, batch insertion, duplicate handling, exact aggregation, malformed input, and rollback when aggregate updates fail. |
| [`run-swipe-contract.py`](run-swipe-contract.py) | Replays a committed batch, verifies transaction rollback across connections, and races two writers on the same event ID. |
| [`query-correctness.sql`](query-correctness.sql) | All eight query functions with exact expected rows, empty results, tie order, limits, and time boundaries. |
| [`query-plans.sql`](query-plans.sql) | A separate 500,000-swipe synthetic scale workload and ten execution plans. |

To run only the write contract, omit `--all`. Use `--queries-only` for the functional query cases. Use `--query-plans` to verify functional queries and then collect plans. These focused modes print their results to the terminal. RabbitMQ ACK and retry testing requires a separate broker integration test.
