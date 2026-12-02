"""Validate SkiTrak in a disposable, network-isolated PostgreSQL 17 container."""

import argparse
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryFile
from time import monotonic, sleep
import traceback
from uuid import uuid4


TESTS = Path(__file__).resolve().parent
ROOT = TESTS.parents[1]
RUN_ID = uuid4().hex[:12]
CONTAINER = f"skitrak-db-validation-{RUN_ID}"
IMAGE = "postgres:17"
TEST_DATABASE = "skitrak_swipe_test"
QUERY_DATABASE = "skitrak_query_test"


def docker(*arguments, timeout=40):
    return subprocess.run(["docker", *arguments], text=True, capture_output=True, cwd=ROOT, timeout=timeout)


@contextmanager
def isolated_postgres():
    launch = docker(
        "run", "--detach", "--rm", "--name", CONTAINER, "--network", "none",
        "--env", "POSTGRES_HOST_AUTH_METHOD=trust",
        "--mount", f"type=bind,source={ROOT / 'database/setup.sql'},target=/validation/setup.sql,readonly",
        "--mount", f"type=bind,source={ROOT / 'database/sql'},target=/validation/sql,readonly",
        IMAGE, timeout=180,
    )
    if launch.returncode:
        raise RuntimeError(f"Could not start isolated PostgreSQL ({IMAGE}):\n{launch.stderr}")
    container_id = launch.stdout.strip()
    try:
        print(f"Started {CONTAINER} ({container_id}) with a fresh anonymous volume and no network.",
              file=sys.stderr, flush=True)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            # The image's bootstrap server listens only on Unix sockets. Wait for the final server.
            ready = docker("exec", CONTAINER, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", timeout=5)
            if ready.returncode == 0:
                break
            sleep(0.25)
        else:
            logs = docker("logs", container_id)
            raise RuntimeError(f"Isolated PostgreSQL did not become ready:\n{logs.stdout}{logs.stderr}")
        print(run_sql("SELECT version();", database="postgres"), file=sys.stderr, flush=True)
        image_info = docker("inspect", "--format", "{{.Image}}", container_id)
        if image_info.returncode == 0:
            print(f"Image ID: {image_info.stdout.strip()}", file=sys.stderr, flush=True)
        yield
    finally:
        cleanup = docker("rm", "-f", "-v", container_id)
        if cleanup.returncode and "No such container" not in cleanup.stderr:
            raise RuntimeError(f"Could not remove test container {container_id}:\n{cleanup.stderr}")
        print(f"Removed isolated test container {CONTAINER} and its anonymous volume.", file=sys.stderr, flush=True)


def psql(database, **variables):
    command = ["docker", "exec", "-i", CONTAINER, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
               "-U", "postgres", "-d", database]
    for key, value in variables.items():
        command.extend(["-v", f"{key}={value}"])
    return command


def run_sql(sql, database=TEST_DATABASE, expected_error=None, timeout=40, **variables):
    result = subprocess.run(psql(database, **variables), input=sql, text=True, cwd=ROOT,
                            capture_output=True, timeout=timeout)
    if expected_error is not None and result.returncode == 3 and expected_error in result.stderr:
        print(result.stderr.rstrip(), flush=True)
        return result.stdout.strip()
    if result.returncode or expected_error is not None:
        raise RuntimeError(f"Expected SQL error {expected_error or 'none'}, exit {result.returncode}:\n"
                           f"{result.stdout}{result.stderr}")
    if result.stderr:
        print(result.stderr.rstrip(), flush=True)
    return result.stdout.strip()


def initialize_database(database):
    run_sql(f'CREATE DATABASE "{database}" TEMPLATE template0;', database="postgres")
    run_sql("\\i /validation/setup.sql\n", database=database)
    print(f"Initialized {database}: schema, batch write function, then query functions.", file=sys.stderr, flush=True)


def wait_until(query, description):
    deadline = monotonic() + 12
    while monotonic() < deadline:
        if run_sql(query) == "t":
            return
        sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {description}")


def competing_writers(batch):
    with TemporaryFile(mode="w+") as first_log, TemporaryFile(mode="w+") as second_log:
        writers = []
        try:
            for name, log, expected_count in (("first", first_log, 1), ("second", second_log, 0)):
                writer = subprocess.Popen(psql(TEST_DATABASE, batch=batch), cwd=ROOT, text=True,
                                          stdin=subprocess.PIPE, stdout=log, stderr=log)
                writers.append(writer)
                writer.stdin.write(f"""
                    BEGIN;
                    SET LOCAL application_name = 'skitrak_contract_{name}';
                    SET LOCAL idle_in_transaction_session_timeout = '30s';
                    SET LOCAL lock_timeout = '20s';
                    SET LOCAL skitrak.test_batch TO :'batch';
                    DO $race$
                    DECLARE inserted bigint;
                    BEGIN
                        SELECT count(*) INTO inserted
                        FROM skitrak.record_swipes(current_setting('skitrak.test_batch')::jsonb);
                        IF inserted <> {expected_count} THEN
                            RAISE EXCEPTION '{name} writer: expected {expected_count} inserts, got %', inserted;
                        END IF;
                    END;
                    $race$;
                """)
                if name == "first":
                    writer.stdin.flush()
                    wait_until("""
                        SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE application_name = 'skitrak_contract_first'
                              AND datname = current_database()
                              AND state = 'idle in transaction' AND query LIKE 'DO $race$%');
                    """, "the first writer to stage its insert")
                else:
                    writer.stdin.write("COMMIT;\n")
                    writer.stdin.close()

            wait_until("""
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity AS first_writer
                    JOIN pg_stat_activity AS second_writer ON second_writer.datid = first_writer.datid
                    WHERE first_writer.datname = current_database()
                      AND first_writer.application_name = 'skitrak_contract_first'
                      AND second_writer.application_name = 'skitrak_contract_second'
                      AND first_writer.pid = ANY(pg_blocking_pids(second_writer.pid))
                );
            """, "the second writer to block on the first writer's transaction")
            print("Observed the second writer blocked by the first writer in pg_blocking_pids().", flush=True)
            writers[0].stdin.write("COMMIT;\n")
            writers[0].stdin.close()
            for writer in writers:
                if writer.wait(timeout=25):
                    raise RuntimeError("A concurrent writer failed")
        except Exception:
            for writer in writers:
                if writer.poll() is None:
                    writer.terminate()
                    writer.wait(timeout=5)
            for log in (first_log, second_log):
                log.seek(0)
                print(log.read(), end="", flush=True)
            raise


def run_query_tests(fixture, show_results, output=None):
    result = run_sql((TESTS / "query-correctness.sql").read_text(), database=QUERY_DATABASE,
                     synthetic_swipes=json.dumps(fixture))
    cases = [json.loads(row) for row in result.splitlines()]
    passed = sum(case["status"] == "PASS" for case in cases)
    lines = [
        "# PostgreSQL query correctness results", "",
        f"**{passed}/{len(cases)} cases passed.** Synthetic fixtures loaded 10 unique swipes from {len(fixture)} messages.",
        "", "| Function | Case | Arguments | Expected rows | Actual rows | Result |", "|---|---|---|---|---|---|",
    ]
    for case in cases:
        expected = json.dumps(case["expected"], separators=(",", ":"))
        actual = json.dumps(case["actual"], separators=(",", ":")).replace("|", r"\|")
        lines.append(f"| `{case['function_name']}` | {case['test_case']} | `{case['arguments']}` | "
                     f"`{expected}` | `{actual}` | {case['status']} |")
    report = "\n".join(lines) + "\n"
    if output:
        output.write_text(report, encoding="utf-8")
    if show_results or passed != len(cases):
        print(report, end="")
    if not cases or passed != len(cases):
        raise AssertionError(f"PostgreSQL query tests: {passed}/{len(cases)} passed")
    return passed


def run_write_tests(fixture):
    fixture_json = json.dumps(fixture)
    rollback_sample = fixture[0] | {"eventId": "8ff00880-e928-4f20-a748-000000000011", "skierID": "00087"}
    race_sample = fixture[0] | {"eventId": "8ff00880-e928-4f20-a748-000000000010", "skierID": "00099"}

    run_sql((TESTS / "swipe-contract.sql").read_text(), synthetic_swipes=fixture_json)
    run_sql("""
        BEGIN;
        SET LOCAL skitrak.test_batch TO :'batch';
        DO $replay$
        DECLARE
            fixture constant jsonb := current_setting('skitrak.test_batch')::jsonb;
            committed_batch_inserts bigint;
            whole_fixture_inserts bigint;
            raw_count bigint;
        BEGIN
            SELECT count(*) INTO committed_batch_inserts
            FROM skitrak.record_swipes(jsonb_build_array(fixture->0, fixture->7, fixture->1, fixture->2, fixture->3));
            SELECT count(*) INTO whole_fixture_inserts FROM skitrak.record_swipes(fixture);
            SELECT count(*) INTO raw_count FROM skitrak.swipe_events;
            IF (committed_batch_inserts, whole_fixture_inserts, raw_count) IS DISTINCT FROM (0, 0, 7) THEN
                RAISE EXCEPTION 'Replays: expected 0/0 inserts and 7 raw rows, got %/% inserts and % raw rows',
                    committed_batch_inserts, whole_fixture_inserts, raw_count;
            END IF;
            PERFORM public.assert_synthetic_totals();
            RAISE NOTICE 'Committed batch and full-fixture replays: expected 0/0 inserts and 7 raw rows, actual 0/0 and 7; all totals matched';
        END;
        $replay$;
        COMMIT;
    """, batch=fixture_json)

    raw_result = run_sql("""
        \\set VERBOSITY verbose
        BEGIN;
        SELECT count(*) FROM skitrak.record_swipes(:'batch'::jsonb);
        SELECT * FROM skitrak.record_swipes('[{}]'::jsonb);
    """, expected_error="22023: Invalid or missing eventId", batch=json.dumps([rollback_sample]))
    if raw_result != "1":
        raise AssertionError(f"Rollback setup: expected 1 staged insert, got {raw_result!r}")

    competing_writers(json.dumps([race_sample]))
    run_sql("""
        DO $committed$
        DECLARE raw_count bigint; totals_count bigint; race_total jsonb;
        BEGIN
            IF EXISTS (SELECT 1 FROM skitrak.swipe_events
                       WHERE event_id = '8ff00880-e928-4f20-a748-000000000011')
                OR EXISTS (SELECT 1 FROM skitrak.skier_daily_totals WHERE skier_id = '00087') THEN
                RAISE EXCEPTION 'Aborted transaction: expected zero committed raw rows and totals for the staged swipe';
            END IF;
            SELECT count(*) INTO raw_count FROM skitrak.swipe_events
            WHERE event_id = '8ff00880-e928-4f20-a748-000000000010';
            SELECT jsonb_build_array(run_count, total_vertical) INTO race_total FROM skitrak.skier_daily_totals
            WHERE (resort_id, day_id, skier_id) = ('1', '017', '00099');
            IF raw_count <> 1 OR race_total IS DISTINCT FROM '[1,74]'::jsonb THEN
                RAISE EXCEPTION 'Concurrent commits: expected 1 raw row and [1,74], got % and %', raw_count, race_total;
            END IF;
            SELECT count(*) INTO raw_count FROM skitrak.swipe_events;
            SELECT count(*) INTO totals_count FROM skitrak.skier_daily_totals;
            IF (raw_count, totals_count) IS DISTINCT FROM (8, 5) THEN
                RAISE EXCEPTION 'Final state: expected 8 raw rows and 5 totals, got % and %', raw_count, totals_count;
            END IF;
            PERFORM public.assert_synthetic_totals();
            RAISE NOTICE 'A separate connection verified the rollback and concurrent commits: one race event, one run, 74 vertical';
        END;
        $committed$;
    """)


def validate(options, results=None):
    fixture = json.loads((TESTS / "fixtures/synthetic-swipes.json").read_text())
    supplemental = json.loads((TESTS / "fixtures/synthetic-query-swipes.json").read_text())
    lift_table = json.loads((ROOT / "server-v2/src/main/resources/lift_vertical.json").read_text())["lifts"]
    for swipe in fixture + supplemental:
        if swipe["vertical"] != lift_table[swipe["liftID"]]:
            raise AssertionError(f"Synthetic swipe vertical disagrees with A2 lift table: {swipe}")

    with isolated_postgres():
        if options.all or not (options.queries_only or options.query_plans):
            initialize_database(TEST_DATABASE)
            run_write_tests(fixture)
            print("PASS: JSON parser, batch inserts, idempotency, aggregation, rollback, and concurrent writers.", flush=True)

        if options.all or options.queries_only or options.query_plans:
            initialize_database(QUERY_DATABASE)
            count = run_query_tests(fixture + supplemental, show_results=options.queries_only,
                                    output=results / "query-results.md" if results else None)
            print(f"PASS: {count} query correctness cases.", file=sys.stderr, flush=True)

        if options.all or options.query_plans:
            plans = run_sql((TESTS / "query-plans.sql").read_text(), database=QUERY_DATABASE,
                            timeout=180, lift_verticals=json.dumps(lift_table))
            if results:
                (results / "query-plans.txt").write_text(plans + "\n", encoding="utf-8")
            else:
                print(plans)
            print("PASS: collected EXPLAIN ANALYZE and buffers for the 500,000-swipe workload.",
                  file=sys.stderr, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--all", action="store_true", help="run all tests and save logs and results")
    mode.add_argument("--queries-only", action="store_true", help="run the eight query functions against a small fixture")
    mode.add_argument("--query-plans", action="store_true", help="verify query correctness, then explain larger-data queries")
    options = parser.parse_args()
    if not options.all:
        validate(options)
        return 0

    started = datetime.now(timezone.utc)
    results = ROOT / "results/database-validation" / f"{started:%Y%m%dT%H%M%SZ}-{RUN_ID}"
    results.mkdir(parents=True)
    print(f"Validation output: {results.relative_to(ROOT)}", flush=True)
    with (results / "run.log").open("x", encoding="utf-8", buffering=1) as log:
        with redirect_stdout(log), redirect_stderr(log):
            print(f"Started at {started.isoformat(timespec='seconds')} with --all.", flush=True)
            try:
                validate(options, results)
            except Exception:
                traceback.print_exc()
                print("FAIL: database validation.", flush=True)
                status = 1
            else:
                print("PASS: database validation.", flush=True)
                status = 0
    print(f"{'FAIL' if status else 'PASS'}: database validation. See {results.relative_to(ROOT) / 'run.log'}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
