"""Run Consumer v3 broker checks on disposable loopback services."""

import argparse
import os
from pathlib import Path
import secrets
import subprocess
import sys
from time import monotonic, sleep
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
RECOVERY_TESTS = {
    "breaker": "uncertainCommitRetriesAndOnlyOneWriterProbesTheOpenCircuit",
    "classification": "confirmedTransientRollbackRetriesButAConfigurationErrorStopsIntake",
    "outage": "databaseOutageExhaustsAllClaimsAndIndependentProbeRestartsProcessing",
    "presence": "positiveExactLookupSettlesExhaustedUncertainCommitWithoutAnotherWrite",
    "absence": "absentLookupKeepsExhaustedClaimWhileEarlierTransactionCanStillCommit",
    "dlq": "permanentRollbackIsCorrectedAndSourceAckWaitsForAConfirmedDeadLetter",
    "dlq-crash": "crashAfterConfirmedDeadLetterCanDuplicateTheDlqRecordWithoutLosingSourceDelivery",
    "reconnect": "runtimeReopensAWholeConnectionAndForceFlushesOnGracefulShutdown",
    "fence": "idleRuntimeObservesOwnershipTransferWithoutWaitingForAnotherWrite",
    "deadline": "deadlineReturnsWhileJdbcStillHoldsTheFenceAndTheSuccessorReplaysSafely",
    "deadline-prepare": "deadlineRetiresWriterBeforeAPreparedWriteCanExecute",
}


def run(*command, **options):
    return subprocess.run(command, cwd=ROOT, text=True, check=True, **options)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--settlement", action="store_true", help="Run the Stage 5 swipe ACK integration with PostgreSQL")
    mode.add_argument("--settlement-restart", action="store_true",
                      help="Run the Stage 5 process-crash and ownership-loss integration")
    mode.add_argument("--settlement-replay", action="store_true",
                      help="Run the Stage 5 uncertain-commit and zero-insert ACK integration")
    mode.add_argument("--recovery", choices=RECOVERY_TESTS,
                      help="Run one Stage 6 recovery case with a fresh PostgreSQL database and broker")
    options = parser.parse_args()
    name = f"skitrak-v3-stage4-{uuid4().hex[:12]}"
    password = secrets.token_hex(24)
    container = run("docker", "run", "--detach", "--name", name, "--publish", "127.0.0.1::5672",
                    "--user", "999:999", "--tmpfs", "/var/lib/rabbitmq:uid=999,gid=999,mode=0700",
                    "--env", "RABBITMQ_DEFAULT_USER=stage4", "--env", "RABBITMQ_DEFAULT_PASS",
                    "rabbitmq:4-management", env={**os.environ, "RABBITMQ_DEFAULT_PASS": password},
                    capture_output=True, timeout=180).stdout.strip()
    try:
        print(f"Started disposable broker container {name} ({container}).", flush=True)
        deadline = monotonic() + 50
        while monotonic() < deadline:
            running = run("docker", "inspect", "--format", "{{.State.Running}}", container,
                          capture_output=True, timeout=5).stdout.strip()
            if running != "true":
                break
            ready = subprocess.run(["docker", "exec", container, "rabbitmq-diagnostics", "-q", "check_running"],
                                   capture_output=True, timeout=10)
            if ready.returncode == 0:
                break
            sleep(0.5)
        if running != "true" or ready.returncode != 0:
            run("docker", "logs", container, timeout=10)
            raise RuntimeError("Disposable RabbitMQ broker did not become ready")
        run("docker", "exec", container, "rabbitmq-diagnostics", "-q", "server_version", timeout=10)
        address = run("docker", "port", container, "5672/tcp", capture_output=True, timeout=5).stdout.strip()
        if not address.startswith("127.0.0.1:") or not address.split(":")[-1].isdigit():
            raise RuntimeError(f"Unexpected RabbitMQ endpoint: {address}")
        environment = {**os.environ, "SKITRAK_STAGE4_RABBIT_TEST": "disposable",
                       "RABBITMQ_HOST": "127.0.0.1", "RABBITMQ_PORT": address.split(":")[-1],
                       "RABBITMQ_USERNAME": "stage4", "RABBITMQ_PASSWORD": password}
        if options.settlement or options.settlement_restart or options.settlement_replay or options.recovery:
            if options.recovery:
                test_class = "RabbitSwipeRestartPostgresTest" if options.recovery == "dlq-crash" else "ConsumerRecoveryPostgresTest"
                test = test_class + "#" + RECOVERY_TESTS[options.recovery]
            elif options.settlement_replay:
                test = "LeaderboardCorrectionPostgresTest#rabbitAckWaitsForZeroInsertReplayAndLocalCompletionAfterUncertainCommit"
            elif options.settlement_restart:
                test = "RabbitSwipeRestartPostgresTest#unacknowledgedCommitSurvivesProcessCrashAndTheNextFenceStopsIntakeDuringSettlement"
            else:
                test = "RabbitSwipeSettlementPostgresTest"
            run(sys.executable, str(ROOT / "consumer-v3/test-stage1.py"), "--tests",
                test, env=environment, timeout=300)
            return
        command = [os.getenv("MVN", "mvn"), "-B", "-pl", "consumer-v3,server-v2", "-am",
                   "-Dsurefire.failIfNoSpecifiedTests=false", "-Dtest=RabbitLeaderboardTransportTest,RabbitGenerationProbeTest"]
        if os.getenv("MAVEN_REPO_LOCAL"):
            command.append(f"-Dmaven.repo.local={os.environ['MAVEN_REPO_LOCAL']}")
        run(*command, "test", env=environment, timeout=180)
    finally:
        run("docker", "rm", "-f", "-v", container, timeout=20, stdout=subprocess.DEVNULL)
        print(f"Removed disposable RabbitMQ broker {name} and its volume.", flush=True)


if __name__ == "__main__":
    main()
