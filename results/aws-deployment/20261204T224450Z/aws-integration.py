"""Run the existing deterministic, 1K and 10K checks against deployed A3 hosts."""
import os
from pathlib import Path
import socket
import subprocess
import sys

DIRECTORY = Path(__file__).resolve().parent
ROOT = DIRECTORY.parents[2]
sys.path.insert(0, str(ROOT / "load-tests"))
import integration

DATABASE = "35.88.146.200"
PROCESSING = "16.146.99.160"
INGEST = (("34.217.45.87", "172.31.29.0"), ("44.244.119.144", "172.31.45.39"))
SSH = ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", "-o",
       "StrictHostKeyChecking=yes", "-i", str(Path.home() / ".ssh/cs6650-a3-key.pem")]


def remote(host, command, stdin=None, check=True, capture=True):
    return subprocess.run([*SSH, "ec2-user@" + host, command], input=stdin, text=True,
                          stdout=subprocess.PIPE if capture else None, check=check, timeout=90)


class AwsStack(integration.Stack):
    def __init__(self, directory, password):
        self.directory = directory
        self.env = {"A3_RABBIT_PASSWORD": password, "A3_RABBIT_VHOST": "skitrak-a3"}
        self.tunnels = []
        self.consumer_stopped = False

    def tunnel(self, name, host, target, target_port):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        with (self.directory / ("ssh-" + name + ".log")).open("w") as log:
            process = subprocess.Popen([*SSH, "-o", "ExitOnForwardFailure=yes", "-N", "-L",
                f"127.0.0.1:{port}:{target}:{target_port}", "ec2-user@" + host],
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        self.tunnels.append(process)
        return f"http://127.0.0.1:{port}"

    def start(self):
        self.hosts = [self.tunnel(f"ingest{index}", ip, private, 8080) + "/server-v2"
                      for index, (ip, private) in enumerate(INGEST, 1)]
        self.rabbit = self.tunnel("rabbit-management", PROCESSING, "127.0.0.1", 15672)
        for index, host in enumerate(self.hosts, 1):
            health = integration.wait("private ingest health", lambda: integration.request(host + "/health")[1])
            assert health["leaderboardReady"], health
            integration.save(self.directory, f"ingest{index}-initial-health.json", health)
        self.drained(self.directory)
        initial = self.sql("SELECT (SELECT generation FROM skitrak.consumer_owner), "
                           "(SELECT count(*) FROM skitrak.swipe_events), "
                           "(SELECT count(*) FROM skitrak.skier_daily_totals)")
        assert initial == "1|0|0", f"Expected original owner and a clean AWS A3 schema, got {initial}"
        integration.save(self.directory, "pre-integration-database.json",
                         {"version": self.sql("SHOW server_version"), "generation": 1,
                          "swipeCount": 0, "dailyTotalsCount": 0})

    def sql(self, statement):
        result = remote(DATABASE, "sudo -n -u postgres psql -XAt -v ON_ERROR_STOP=1 -d skitrak", stdin=statement + "\n")
        return result.stdout.strip()

    def run(self, *args, capture=False, check=True):
        action = args[0]
        if action == "logs":
            return remote(PROCESSING, "sudo -n journalctl -u consumer-v3.service --no-pager -o cat -n 90").stdout
        if action not in ("start", "stop") or args[1:] != ("consumer",):
            raise ValueError(f"Unsupported deployment test action {args}")
        if action == "stop":
            self.consumer_stopped = True
        outcome = remote(PROCESSING, f"sudo -n systemctl {action} consumer-v3.service", check=check)
        if action == "start" and outcome.returncode == 0:
            self.consumer_stopped = False
        return outcome.stdout

    def save_logs(self):
        for host, unit, filename in (
                (DATABASE, "postgresql.service", "postgres-final-journal.log"),
                (PROCESSING, "consumer-v3.service", "consumer-final-journal.log"),
                (INGEST[0][0], "tomcat9.service", "ingest1-final-journal.log"),
                (INGEST[1][0], "tomcat9.service", "ingest2-final-journal.log")):
            result = remote(host, f"sudo -n journalctl -u {unit} --no-pager -o cat -n 100", check=False)
            (self.directory / filename).write_text(result.stdout)
        (self.directory / "rabbit-final.log").write_text(
            remote(PROCESSING, "sudo -n docker logs --tail 100 cs6650-a3-rabbitmq 2>&1").stdout)

    def close(self):
        for process in self.tunnels:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=5)


def main():
    output = DIRECTORY / "integration"
    output.mkdir()
    password_path = Path(os.environ["A3_BROKER_PASSWORD_FILE"])
    java = os.environ.get("A3_JAVA", "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home/bin/java")
    stack = AwsStack(output, password_path.read_text().strip())
    passed = []
    try:
        stack.start()
        for case, day, count in (("deterministic", None, None), ("smoke", 21, 1000), ("medium", 22, 10000)):
            evidence = output / case
            evidence.mkdir()
            if case == "deterministic":
                integration.deterministic(stack, evidence)
            else:
                integration.run_load(stack, evidence, java, case, day, count, 2)
            passed.append(case)
        stack.drained(output)
        final = stack.sql("SELECT day_id, count(*), count(DISTINCT event_id) FROM skitrak.swipe_events "
                          "GROUP BY day_id ORDER BY day_id")
        assert final == "17|5|5\n18|2|2\n21|1000|1000\n22|10000|10000", final
        (output / "final-database-counts.txt").write_text("day_id|rows|unique_event_ids\n" + final + "\n")
        for index, host in enumerate(stack.hosts, 1):
            health = integration.request(host + "/health")[1]
            assert health["leaderboardReady"], health
            integration.save(output, f"ingest{index}-final-health.json", health)
        integration.save(output, "result.json", {"status": "PASS", "cases": passed,
                                               "finishedUtc": integration.iso(integration.now())})
    except BaseException as error:
        integration.save(output, "result.json", {"status": "FAIL", "passed": passed, "error": repr(error)})
        raise
    finally:
        try:
            if stack.consumer_stopped:
                stack.run("start", "consumer")
            stack.save_logs()
        finally:
            stack.close()


if __name__ == "__main__":
    main()
