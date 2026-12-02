"""Build and test Consumer v3 against a disposable loopback-only PostgreSQL instance."""

import argparse
import os
from pathlib import Path
import secrets
import subprocess
from time import monotonic, sleep
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
DATABASE = "skitrak_v3_stage1"


def run(*command, **options):
    return subprocess.run(command, cwd=ROOT, text=True, check=True, **options)


def main():
    options = argparse.ArgumentParser(description=__doc__)
    options.add_argument("--tests", default="LeaderboardVersionTest,PostgresConsumerStoreTest",
                         help="Maven test selection to run after setting up the isolated database")
    tests = options.parse_args().tests
    name = f"skitrak-v3-stage1-{uuid4().hex[:12]}"
    password = secrets.token_hex(24)
    container = run(
        "docker", "run", "--detach", "--rm", "--name", name,
        "--publish", "127.0.0.1::5432", "--env", "POSTGRES_PASSWORD", "--env", f"POSTGRES_DB={DATABASE}",
        "--mount", f"type=bind,source={ROOT / 'database/setup.sql'},target=/validation/setup.sql,readonly",
        "--mount", f"type=bind,source={ROOT / 'database/sql'},target=/validation/sql,readonly", "postgres:17",
        env={**os.environ, "POSTGRES_PASSWORD": password}, capture_output=True, timeout=180,
    ).stdout.strip()
    try:
        print(f"Started disposable PostgreSQL container {name} ({container}).", flush=True)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            ready = subprocess.run(["docker", "exec", container, "pg_isready", "-h", "127.0.0.1",
                                    "-U", "postgres", "-d", DATABASE], capture_output=True, timeout=5)
            if ready.returncode == 0:
                break
            sleep(0.25)
        else:
            run("docker", "logs", container, timeout=10)
            raise RuntimeError("Disposable PostgreSQL did not become ready")

        run("docker", "exec", container, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", DATABASE,
            "-c", "SELECT version()", "-f", "/validation/setup.sql", timeout=20)
        endpoint = run("docker", "port", container, "5432/tcp", capture_output=True, timeout=5).stdout.strip()
        if not endpoint.startswith("127.0.0.1:") or not endpoint.split(":")[-1].isdigit():
            raise RuntimeError(f"Unexpected PostgreSQL endpoint: {endpoint}")
        environment = {**os.environ, "SKITRAK_V3_TEST_URL": f"jdbc:postgresql://{endpoint}/{DATABASE}",
                       "SKITRAK_V3_TEST_PASSWORD": password}
        command = [os.getenv("MVN", "mvn"), "-B", "-pl", "consumer-v3", "-am", "-Dsurefire.failIfNoSpecifiedTests=false",
                   f"-Dtest={tests}"]
        if os.getenv("MAVEN_REPO_LOCAL"):
            command.append(f"-Dmaven.repo.local={os.environ['MAVEN_REPO_LOCAL']}")
        run(*command, "package", env=environment, timeout=300)
    finally:
        run("docker", "rm", "-f", "-v", container, timeout=20, stdout=subprocess.DEVNULL)
        print(f"Removed disposable PostgreSQL container {name} and its volume.", flush=True)


if __name__ == "__main__":
    main()
