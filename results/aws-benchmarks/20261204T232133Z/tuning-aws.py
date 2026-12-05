"""Run the five local tuning profiles on isolated logical state on the existing EC2 hosts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import shlex
import sys
import subprocess
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def module(name, file):
    spec = importlib.util.spec_from_file_location(name, HERE / file)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


bench = module("aws_bench", "benchmark-aws.py")
queries = module("aws_queries", "queries-aws.py")
it = bench.it
deploy = bench.deploy
LABEL = HERE.name
PREFIX = f"a3t_{LABEL[:8]}_"
RUNDIR = f"/run/cs6650-a3-tuning-{LABEL}"
CONSUMER = "consumer-v3.service"
INGEST = "tomcat9.service"
PSQL = "sudo -n -u postgres psql -XAt -v ON_ERROR_STOP=1"
REMOTE_SQL = "/opt/cs6650/a3-db"
PROFILES = bench.PROFILES["batchTuning"]
NETWORK = tuple((ip, INGEST) for ip, _ in deploy.INGEST)
NODES = ((deploy.PROCESSING, CONSUMER), *NETWORK)
CONTROL_SSH = None
FIXED_CONSUMER = {
    "SKITRAK_PREFETCH":"1200", "SKITRAK_RESORT_CAPACITY":"1200", "SKITRAK_GLOBAL_CAPACITY":"12000",
    "SKITRAK_PUBLICATION_CAPACITY":"24000", "SKITRAK_INTAKE_THREADS":"4", "SKITRAK_AGGREGATION_THREADS":"4",
    "SKITRAK_WRITERS":"4", "SKITRAK_WRITE_CONNECTIONS":"6", "SKITRAK_CHECKOUT_MS":"2000",
    "SKITRAK_BREAKER_THRESHOLD":"3", "SKITRAK_BREAKER_COOLDOWN_MS":"2000", "SKITRAK_ATTEMPTS":"6",
    "SKITRAK_RETRY_WINDOW_MS":"30000", "SKITRAK_RETRY_INITIAL_MS":"100", "SKITRAK_RETRY_CAP_MS":"5000",
}
FIXED_INGEST = {"SKITRAK_READ_CONNECTIONS":"4", "RABBITMQ_CHANNEL_POOL_SIZE":"24",
                 "SKITRAK_DECLARE_SWIPE_TOPOLOGY":"true", "SKITRAK_SWIPE_QUEUE_TTL_MS":"0",
                 "SKITRAK_LEADERBOARD_GENERATION_PROBES":"true"}


def profile_database(profile):
    return PREFIX + profile["id"].replace("-", "_")


def runtime_paths(unit):
    return f"{RUNDIR}/{unit}.env", f"/run/systemd/system/{unit}.d/zz-cs6650-tuning-{LABEL}.conf"


def administrative_ssh(host, command, *, input=None, check=True):
    return subprocess.run([*CONTROL_SSH, "ec2-user@" + host, command], input=input, text=True,
                          stdout=subprocess.PIPE, check=check, timeout=90)


def remote(host, *command, input=None):
    return administrative_ssh(host, shlex.join(command), input=input).stdout.strip()


def broker_admin(*command):
    return remote(deploy.PROCESSING, "sudo", "-n", "docker", "exec", "cs6650-a3-rabbitmq", *command)


def parallel(nodes, operation):
    with ThreadPoolExecutor(max_workers=len(nodes)) as pool:
        futures = [pool.submit(operation, host, unit) for host, unit in nodes]
        return [future.result() for future in futures]


def control(host, unit, action):
    return remote(host, "sudo", "-n", "systemctl", action, unit)


def read_effective(host, unit, expected):
    source = """import json,subprocess,sys
from pathlib import Path
unit,keys=sys.argv[1:]
keys=set(keys.split(","))
pid=subprocess.check_output(["systemctl","show","-p","MainPID","--value",unit],text=True).strip()
assert int(pid)>0, (unit,pid)
env={}
for entry in (Path("/proc")/pid/"environ").read_bytes().split(b"\\0"):
    name,_,value=entry.partition(b"=")
    key=name.decode(errors="ignore")
    if key in keys: env[key]=value.decode()
print(json.dumps({"pid":int(pid),"environment":env}))"""
    observed = json.loads(remote(host, "sudo", "-n", "python3", "-", unit, ",".join(expected), input=source))
    assert observed["environment"] == expected, (host, unit, observed["environment"], expected)
    return observed


def environment(database, vhost, profile, unit):
    settings = {"SKITRAK_JDBC_URL": (
        f"jdbc:postgresql://172.31.24.245:5432/{database}"
        "?sslmode=verify-full&sslrootcert=/etc/cs6650/postgres-ca.crt"), "RABBITMQ_VHOST": vhost}
    if unit == CONSUMER:
        settings.update(SKITRAK_BATCH_MODE="MIXED", SKITRAK_BATCH_SIZE=str(profile["batchSize"]),
                        SKITRAK_FLUSH_MS=str(profile["flushMs"]))
    return settings


def expected_effective(database, vhost, profile, unit):
    fixed = FIXED_CONSUMER if unit == CONSUMER else FIXED_INGEST
    return {**environment(database, vhost, profile, unit), **fixed}


def apply_override(host, unit, settings):
    env_file, dropin = runtime_paths(unit)
    env_text = "".join(f'{key}="{value}"' + chr(10) for key, value in settings.items())
    dropin_text = "[Service]" + chr(10) + f"EnvironmentFile={env_file}" + chr(10)
    script = """
set -euo pipefail
runtime=$1
dropin_directory=$2
env_file=$3
dropin=$4
env_text=$5
dropin_text=$6
sudo -n install -d -m 0700 "$runtime"
sudo -n install -d -m 0755 "$dropin_directory"
printf '%s' "$env_text" | sudo -n install -m 0600 /dev/stdin "$env_file"
printf '%s' "$dropin_text" | sudo -n install -m 0644 /dev/stdin "$dropin"
sudo -n systemctl daemon-reload
"""
    remote(host, "bash", "-s", "--", RUNDIR, str(Path(dropin).parent),
           env_file, dropin, env_text, dropin_text, input=script)


def disable_override(host, unit):
    _, dropin = runtime_paths(unit)
    disabled = f"{RUNDIR}/{unit}.dropin.disabled"
    script = "set -eu\nif sudo -n test -e \"$1\"; then sudo -n mv -T -- \"$1\" \"$2\"; fi\nsudo -n systemctl daemon-reload\n"
    remote(host, "bash", "-s", "--", dropin, disabled, input=script)


def pg_admin(database, statement):
    command = PSQL + " -d " + shlex.quote(database)
    return administrative_ssh(deploy.DATABASE, command, input=statement + "\n").stdout.strip()


def scratch_exists(database):
    return database in pg_admin("skitrak", f"SELECT datname FROM pg_database WHERE datname = '{database}';").splitlines()


def assert_fresh_scratch(database):
    if pg_admin(database, "SELECT to_regclass('skitrak.swipe_events') IS NOT NULL;") == "t":
        assert pg_admin(database, "SELECT (SELECT generation FROM skitrak.consumer_owner), "
                        "(SELECT count(*) FROM skitrak.swipe_events), "
                        "(SELECT count(*) FROM skitrak.skier_daily_totals);") == "0|0|0"


def preflight(resume, completed):
    assert LABEL == "20261204T232133Z", LABEL
    files = [ROOT / "database/setup.sql", *sorted((ROOT / "database/sql").glob("*.sql")),
             ROOT / "deployment/a3-role-grants.sql"]
    for file in files:
        name = file.relative_to(ROOT).as_posix()
        expected = hashlib.sha256(file.read_bytes()).hexdigest()
        actual = remote(deploy.DATABASE, "sudo", "-n", "sha256sum", f"{REMOTE_SQL}/{name}").split()[0]
        assert actual == expected, (name, actual, expected)
    for host, unit in NODES:
        _, dropin = runtime_paths(unit)
        result = administrative_ssh(host, shlex.join(["sudo", "-n", "test", "-e", dropin]), check=False)
        assert result.returncode == 1, f"Unexpected existing tuning override for {host}"
        assert remote(host, "systemctl", "is-active", unit) == "active"
    assert all((HERE / ("tuning-" + profile["id"])).exists() == (profile["id"] in completed) for profile in PROFILES)
    vhosts = broker_admin("rabbitmqctl", "-q", "list_vhosts", "name").splitlines()
    for profile in PROFILES:
        db = profile_database(profile)
        if scratch_exists(db):
            assert resume, f"Test database already exists: {db}"
            if profile["id"] in completed:
                assert pg_admin(db, "SELECT (SELECT generation FROM skitrak.consumer_owner), "
                                "(SELECT count(*) FROM skitrak.swipe_events);") == "1|100000"
            else:
                assert_fresh_scratch(db)
        if db in vhosts:
            assert resume, f"Test vhost already exists: {db}"
            state = broker_admin("rabbitmqctl", "-q", "list_queues", "-p", db, "name", "messages", "consumers")
            if profile["id"] in completed:
                queues = [line.split() for line in state.splitlines() if line.startswith("resort.")]
                assert len(queues) == 10 and all(line[1:] == ["0", "0"] for line in queues)
            else:
                assert not state.strip(), f"Tuning vhost already has queues: {db}"
    result = remote(deploy.DATABASE, "df", "-Pk", "/var/lib/pgsql")
    available_kib = int(result.splitlines()[-1].split()[3])
    assert available_kib > 4 * 2**20, f"Less than 4 GiB free on PostgreSQL host: {available_kib} KiB"
    print("PASS preflight using same SQL files, fresh logical identifiers, active apps and adequate DB disk", flush=True)


def set_hba(action):
    code = (HERE / "tuning-hba.py").read_text()
    arguments = [action, LABEL, *(profile_database(profile) for profile in PROFILES)]
    print(remote(deploy.DATABASE, "sudo", "-n", "python3", "-", *arguments, input=code), flush=True)


def provision(profile):
    database = profile_database(profile)
    if not scratch_exists(database):
        print(pg_admin("postgres", f"CREATE DATABASE {database};"), flush=True)
    else:
        assert_fresh_scratch(database)
    print(pg_admin("postgres", f"REVOKE CONNECT ON DATABASE {database} FROM PUBLIC; "
                   f"GRANT CONNECT ON DATABASE {database} TO skitrak_writer, skitrak_reader;"), flush=True)
    setup = PSQL + " -d " + shlex.quote(database) + (
        f" -f {REMOTE_SQL}/database/setup.sql -f {REMOTE_SQL}/deployment/a3-role-grants.sql -f -"
    )
    print(administrative_ssh(deploy.DATABASE, setup,
        input="REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA skitrak FROM PUBLIC;\n"
              "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;\n").stdout, flush=True)
    if database not in broker_admin("rabbitmqctl", "-q", "list_vhosts", "name").splitlines():
        print(broker_admin("rabbitmqctl", "-q", "add_vhost", database), flush=True)
    print(broker_admin("rabbitmqctl", "-q", "set_permissions", "-p", database, "skitrak", ".*", ".*", ".*"),
          flush=True)
    assert_fresh_scratch(database)
    print(f"Verified empty database and vhost {database}", flush=True)


def attach(out, password):
    stack = bench.AwsBenchmarkStack(out, password)
    stack.rabbit = stack.tunnel("tuning-rabbit", deploy.PROCESSING, "127.0.0.1", 15672)
    stack.hosts = [stack.tunnel(f"tuning-ingest-{index}", host, private, 8080) + "/server-v2"
                   for index, (host, private) in enumerate(deploy.INGEST, 1)]
    return stack


def stop_between_cases(stack):
    parallel(NETWORK, lambda host, unit: control(host, unit, "stop"))
    it.wait("previous benchmark vhost drain", lambda: bench.quiet(stack), timeout=90)
    control(deploy.PROCESSING, CONSUMER, "stop")


def start_topology(stack):
    parallel(NETWORK, lambda host, unit: control(host, unit, "start"))
    assert len(stack.hosts) == 2
    for address in stack.hosts:
        it.wait("ingest declares the intended swipe queues", lambda: it.request(address + "/skiers/stats")[0] == 200)
    it.wait("ten fresh swipe queues", lambda: bench.RESORTS <= stack.queue_state().keys())
    control(deploy.PROCESSING, CONSUMER, "start")


def wait_health(stack):
    for address in (*stack.hosts, bench.EDGE):
        it.wait("healthy relayed leaderboard", lambda: it.api(address, "/health").get("leaderboardReady"))


def run(args):
    completed = set()
    if args.resume_provisioning:
        assert (HERE / "tuning-operations-first-provisioning-attempt/before.json").is_file()
    if args.resume_after_first:
        assert json.loads((HERE / "tuning-operations-first-profile/restored.json").read_text())["status"] == "PASS"
        first = json.loads((HERE / "tuning-b100-f100/result.json").read_text())
        assert first["status"] == "PASS" and first["verification"]["complete"] and first["verification"]["persisted"] == 100_000
        completed.add("b100-f100")
    if not args.preflight:
        for prerequisite in ("endurance", "baseline-retry"):
            result = json.loads((HERE / prerequisite / "result.json").read_text())
            assert result["status"] == "PASS", (prerequisite, result["status"])
        stress = [json.loads(path.read_text()) for path in HERE.glob("stress-retry*/result.json")]
        assert any(result["status"] == "PASS" for result in stress), "No completed corrected-guard 1M run"
    preflight(args.resume_provisioning or args.resume_after_first, completed)
    if args.preflight:
        return
    password = Path(os.environ["A3_BROKER_PASSWORD_FILE"]).read_text().strip()
    out = HERE / "tuning-operations"
    out.mkdir()
    stack = attach(out, password)
    hba_ready = False
    touched = False
    restored = False
    selected = PROFILES[0]
    original = {"database": stack.database, "rabbitVhost": stack.env["A3_RABBIT_VHOST"],
                "skier42": it.wait("original public Stats", lambda: it.api(bench.EDGE, "/skiers/42/stats")),
                "generation": int(stack.sql("SELECT generation FROM skitrak.consumer_owner"))}
    effective = parallel(NODES, lambda host, unit: read_effective(
        host, unit, expected_effective(original["database"], original["rabbitVhost"], selected, unit)))
    original["effective"] = dict(zip(("processing","ingest1","ingest2"), effective))
    it.save(out, "before.json", original)
    try:
        hba_action = "reinstall" if args.resume_after_first else "verify" if args.resume_provisioning else "install"
        set_hba(hba_action)
        hba_ready = True
        # Start with the same five logical databases and vhosts present for every timed profile.
        if not args.resume_after_first:
            for profile in PROFILES:
                provision(profile)
        for i, profile in enumerate(PROFILES):
            touched = True
            stop_between_cases(stack)
            database = profile_database(profile)
            stack.database = database
            stack.env["A3_RABBIT_VHOST"] = database
            already_complete = profile["id"] in completed
            previous_generation = 1 if already_complete else 0
            expected_events = 100_000 if already_complete else 0
            assert stack.sql("SELECT (SELECT generation FROM skitrak.consumer_owner), "
                             "(SELECT count(*) FROM skitrak.swipe_events)") == f"{previous_generation}|{expected_events}"
            expected_runs = int(stack.sql("SELECT coalesce(sum(run_count),0) FROM skitrak.skier_daily_totals WHERE skier_id='42'"))
            parallel(NODES, lambda host, unit: apply_override(host, unit, environment(database, database, profile, unit)))
            start_topology(stack)
            it.wait("ownership advanced exactly once in the tuning database",
                    lambda: stack.sql("SELECT generation FROM skitrak.consumer_owner") == str(previous_generation + 1))
            wait_health(stack)
            for address in stack.hosts:
                assert it.api(address, "/skiers/42/stats")["totalRuns"] == expected_runs, "Ingest is still querying the old database"
            effective = parallel(NODES, lambda host, unit: read_effective(host, unit, expected_effective(database, database, profile, unit)))
            it.save(out, profile["id"] + "-effective-processes.json", dict(zip(("processing","ingest1","ingest2"), effective)))
            name = "tuning-" + profile["id"]
            workload = bench.PROFILES["workloads"]["tuning"]
            if already_complete:
                print(f"Retaining verified {name} workload. Collecting missed post-drain query timings only.", flush=True)
            else:
                result = bench.run(stack, name, "", 31 + i, workload["total"], workload["targetRps"], 1,
                                   profile=profile, ws_drain=16)
                if result["status"] != "PASS":
                    raise RuntimeError(f"Profile {profile['id']} did not pass. Review preserved evidence before resuming.")
            try:
                queries.run(HERE / name, database, compact=True)
            except Exception as error:
                it.save(out, profile["id"] + "-queries-error.json", {"error": repr(error)})
                print(f"Query timing failure for {profile['id']}: {error!r}", flush=True)
            it.save(out, "cases-finished.json", {"profiles": [row["id"] for row in PROFILES[:i+1]]})
    finally:
        try:
            if touched:
                parallel(NETWORK, lambda host, unit: control(host, unit, "stop"))
                current_queues = stack.queue_state()
                if bench.RESORTS <= current_queues.keys():
                    it.wait("drain final tuning vhost before restoring production settings",
                            lambda: bench.quiet(stack), timeout=90)
                control(deploy.PROCESSING, CONSUMER, "stop")
                parallel(NODES, disable_override)
                stack.database = original["database"]
                stack.env["A3_RABBIT_VHOST"] = original["rabbitVhost"]
                start_topology(stack)
                it.wait("new owner on the restored original database",
                        lambda: int(stack.sql("SELECT generation FROM skitrak.consumer_owner")) > original["generation"])
                wait_health(stack)
                effective = parallel(NODES, lambda host, unit: read_effective(
                    host, unit, expected_effective(stack.database, original["rabbitVhost"], selected, unit)))
                actual = it.api(bench.EDGE, "/skiers/42/stats")
                assert actual == original["skier42"], "Original application state changed while tuning"
                it.save(out, "restored.json", {"expected": original["skier42"], "actual": actual,
                        "generation": int(stack.sql("SELECT generation FROM skitrak.consumer_owner")),
                        "effective": dict(zip(("processing","ingest1","ingest2"), effective)),
                        "status": "PASS"})
            restored = True
        finally:
            try:
                if hba_ready and restored:
                    set_hba("remove")
            finally:
                stack.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preflight", action="store_true")
    resume = parser.add_mutually_exclusive_group()
    resume.add_argument("--resume-provisioning", action="store_true")
    resume.add_argument("--resume-after-first", action="store_true")
    args = parser.parse_args()
    global CONTROL_SSH
    with TemporaryDirectory(prefix="a3-tuning-ssh-", dir="/tmp") as controls:
        control_path = str(Path(controls) / "%C")
        CONTROL_SSH = [*deploy.SSH, "-o", "ControlMaster=auto", "-o", "ControlPersist=15", "-o",
                       "ControlPath=" + control_path]
        try:
            run(args)
        finally:
            for host in (deploy.DATABASE, *(ip for ip, _ in NODES)):
                subprocess.run([*CONTROL_SSH, "-O", "exit", "ec2-user@" + host],
                               capture_output=True, timeout=8, check=False)


if __name__ == "__main__":
    main()
