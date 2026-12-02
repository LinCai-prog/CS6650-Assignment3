# PostgreSQL owner fence experiment

The original design-review probe ran on PostgreSQL 17.12 in a disposable, network-isolated Docker container. It used synthetic events from the existing [A3 fixture](../../../database/tests/fixtures/synthetic-swipes.json). [Original output](original-output.txt) · [Passing reproduction](reproduction-rerun.log)

## Reproduce

From the Assignment3 root, with Docker running and Python 3 available:

```sh
python3 database/tests/run-fence-probe.py
```

The [driver](../../../database/tests/run-fence-probe.py) starts the official PostgreSQL 17 image with a new volume, applies the schema, uses separate `psql` connections, and cleans up the container. The preserved [migration](../../../database/sql/consumer-owner.sql) seeds generation 0. The driver advances it to 1 to match the original probe's initial state.

1. Use [stage-writer.sql](../../../database/tests/fencing/stage-writer.sql) in two connections. Both obtain `FOR SHARE` and call the real `record_swipes` function for different synthetic skier totals. Hold both transactions open.
2. Begin an old-generation transaction without taking the fence yet. In another connection, run [takeover.sql](../../../database/tests/fencing/takeover.sql). Observe that the update blocks.
3. Commit the first writer, verify the second still blocks takeover with `pg_blocking_pids`, and commit the second. The takeover can now commit generation 2.
4. Use [check-late-writer.sql](../../../database/tests/fencing/check-late-writer.sql) in the old transaction that had not yet taken the fence. Its lock reads generation 2, so the test rolls it back.
5. Run [hydrate.sql](../../../database/tests/fencing/hydrate.sql) in a fresh read-only `REPEATABLE READ` transaction. Expect generation 2, both exact event IDs, and two runs totaling 274 feet.

The SQL probe verifies lock and snapshot mechanics. The Stage 1 integration runner verifies the Java JDBC wrapper separately. A broker or WebSocket server is outside this experiment.

The [first reproduction attempt](reproduction.log) timed out in the monitor even though its writer staged correctly. The monitor searched for a contiguous staging marker while the server's recorded query contained a string concatenation expression. The driver now passes the complete marker as one SQL literal. The rerun reproduced all four original assertions.
