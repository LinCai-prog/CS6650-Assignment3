"""Reproduce the owner-fence experiment using separate psql connections."""

import json
from pathlib import Path
from runpy import run_path
import subprocess
import sys
from tempfile import TemporaryFile
from types import SimpleNamespace


TESTS = Path(__file__).resolve().parent
validation = SimpleNamespace(**run_path(str(TESTS / "run-swipe-contract.py")))


def sql(name):
    return (TESTS / "fencing" / name).read_text()


def send(process, command):
    process.stdin.write(command + "\n")
    process.stdin.flush()


def finish(process):
    process.stdin.close()
    status = process.wait(timeout=15)
    if status:
        raise RuntimeError(f"psql exited with status {status}")


def wait_for_staging(name):
    validation.wait_until(f"""
        SELECT EXISTS (SELECT 1 FROM pg_stat_activity
            WHERE application_name = '{name}' AND state = 'idle in transaction'
              AND query LIKE '%{name} staged%');
    """, f"{name} to stage a write")


def verify_locks(fixture):
    with TemporaryFile(mode="w+") as log:
        processes = []

        def launch(**variables):
            process = subprocess.Popen(validation.psql(validation.TEST_DATABASE, **variables), text=True,
                                       stdin=subprocess.PIPE, stdout=log, stderr=log)
            processes.append(process)
            return process

        try:
            first = launch(writer_name="writer_a", staging_marker="writer_a staged", batch=json.dumps([fixture[0]]))
            send(first, sql("stage-writer.sql"))
            wait_for_staging("writer_a")
            second = launch(writer_name="writer_b", staging_marker="writer_b staged", batch=json.dumps([fixture[4]]))
            send(second, sql("stage-writer.sql"))
            wait_for_staging("writer_b")
            print("PASS: two writers staged real record_swipes transactions concurrently while both held FOR SHARE.")

            stale = launch()
            send(stale, """
                BEGIN ISOLATION LEVEL READ COMMITTED;
                SET LOCAL application_name = 'late_writer';
                SELECT 'late_writer staged';
            """)
            wait_for_staging("late_writer")
            owner = launch()
            send(owner, sql("takeover.sql"))
            validation.wait_until("""
                SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE application_name = 'takeover' AND wait_event_type = 'Lock');
            """, "takeover to wait for the old writers")
            send(first, "COMMIT;")
            finish(first)
            validation.wait_until("""
                SELECT EXISTS (SELECT 1 FROM pg_stat_activity AS owner
                    CROSS JOIN pg_stat_activity AS writer
                    WHERE owner.application_name = 'takeover' AND writer.application_name = 'writer_b'
                      AND writer.pid = ANY (pg_blocking_pids(owner.pid)));
            """, "takeover to remain blocked by the second writer")
            send(second, "COMMIT;")
            finish(second)
            finish(owner)
            print("PASS: takeover waited until both old writers committed.")

            send(stale, sql("check-late-writer.sql"))
            finish(stale)
            print("PASS: the old transaction that began before takeover but acquired its lock afterward observed generation 2.")
        except BaseException:
            log.seek(0)
            print(log.read(), file=sys.stderr)
            raise
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=5)


def main():
    fixture = json.loads((TESTS / "fixtures/synthetic-swipes.json").read_text())
    with validation.isolated_postgres():
        validation.initialize_database(validation.TEST_DATABASE)
        validation.run_sql("UPDATE skitrak.consumer_owner SET generation = 1 WHERE singleton AND generation = 0;")
        verify_locks(fixture)
        expected = ["2", *sorted([fixture[0]["eventId"], fixture[4]["eventId"]]), "2/274"]
        actual = validation.run_sql(sql("hydrate.sql")).splitlines()
        if actual != expected:
            raise AssertionError(f"Hydration expected {expected!r}, got {actual!r}")
        print("PASS: the post-transition recovery snapshot contained generation 2, both committed IDs, and totals of 2 runs / 274 ft.")


if __name__ == "__main__":
    main()
