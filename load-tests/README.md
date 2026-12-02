# Assignment 3 integration and benchmark preparation

## Local correctness runs

Build from the repository root with JDK 11 and Maven. The local Compose stack uses PostgreSQL 17, RabbitMQ 4 management, and Tomcat 9 on JDK 17. The artifacts target Java 11. The load client uses the selected local Java executable.

```sh
mvn -B package
python3 -m pip install -r load-tests/requirements.txt
python3 load-tests/integration.py
```

The runner executes a deterministic case, a 1K smoke case, and a 10K case in that order. It creates a new local Compose project and removes only its own containers and volumes. Restart reuses its PostgreSQL and RabbitMQ data. Results and failed attempts get separate directories under `results/stage7/runs/`. The runner compares exact accepted UUIDs and payloads, daily totals, and WebSocket top tens with independently calculated values. It waits for broker ready and unacknowledged counts to reach zero. The deterministic case also verifies that committed stats can lag a broker-confirmed POST.

To keep a local stack for debugging, export `A3_POSTGRES_PASSWORD` and `A3_RABBIT_PASSWORD`, then run `deployment/assignment3.sh start`. Make explicit use of the printed HTTP and WebSocket addresses. `deployment/assignment3.sh stop` retains the volumes. Use a fresh project name for clean runs.

## Prepared benchmark profiles

`profiles.json` covers batch sizes 100, 500, 1,000, and 5,000 and flush intervals 100, 500, and 1,000 ms in five configurations. Keep writer count, sender settings, data mix, and topology fixed for the initial comparison. Record realized batch sizes and triggers. A 5,000 target will usually flush early when the input rate or outstanding capacity is too small. A heavily timer-triggered profile is still a valid result for the measured workload.

`prepare.py` prints the environment and guarded client command. It starts no workload. Use one unused day ID, a new evidence directory, an empty time window, and explicit endpoint URLs for each run.

```sh
python3 load-tests/prepare.py tuning --batch b5000-f1000 --day 31 --queues /path/to/queues.jsonl --output /path/to/tuning-05
python3 load-tests/prepare.py baseline --day 40 --queues /path/to/queues.jsonl --output /path/to/baseline
python3 load-tests/prepare.py stress --day 41 --queues /path/to/queues.jsonl --output /path/to/stress
python3 load-tests/prepare.py endurance --max-rps MEASURED_MAX --day 42 --queues /path/to/queues.jsonl --output /path/to/endurance
```

RPS values are proposed sender targets. The endurance profile computes a 30-minute main-phase count at 80% of the independently measured sustainable rate, plus warmup. The client has a two-million-event limit. A measured rate above that profile's supported volume needs a separately planned workload before execution.

Run the queue guard, host and database samplers, and consumer logs for each approved run and the entire drain. Save the client's JSON from the Metrics API plus a screenshot of the client log for the final report. Preserve the raw samples, actual batch mix, run start and finish, and any interruptions. Keep local integration evidence separate from formal benchmark directories. [Monitoring](../monitoring/README.md) · [Deployment estimate](../deployment/A3_AWS_PLAN.md)

## Reproduce the report-quality local benchmark

Use Docker Desktop's local Unix socket and a Java 11 build. Plan for about 90 minutes of measurement and drain, keep the machine powered, and avoid other high-load work during measurement. The runner uses a fresh, uniquely named project per profile with local PostgreSQL, RabbitMQ, two Tomcat services and an NGINX HTTP/WebSocket edge. It removes only the volumes it created. No AWS endpoints or account access are used.

```sh
export JAVA_HOME="$(/usr/libexec/java_home -v 11)"
mvn -B package
python3 -m pip install -r load-tests/requirements.txt
evidence="results/local-benchmarks/$(date +%Y%m%d-%H%M%S)-local"
mkdir -p "$evidence"
python3 -u load-tests/benchmark_local.py --suite tuning --session "$evidence" --java "$JAVA_HOME/bin/java" > "$evidence/tuning.log" 2>&1
load-tests/run_local_progressive.sh "$evidence" "$JAVA_HOME/bin/java" > "$evidence/progressive.log" 2>&1
```

The selection script saves its rule and decision. The progressive script runs 500K at 600/s, 1M at 1,000/s, and one 1,300/s steady-rate probe to refine the endurance pace. It chooses 80% of the highest demonstrated passing rate for 30 minutes. The progressive workload includes separate fresh volumes and 32K warmup in each run. The CSV, actual sorted PostgreSQL export, daily totals, queue, system, PostgreSQL, Hikari, WebSocket and HTTP samples are kept with the test results. Use one new evidence directory per suite to preserve failed runs. To reproduce a single main run in a different directory, pass its `--suite`, `--batch`, `--target` and `--java` to `benchmark_local.py`.

```sh
python3 -m pip install -r load-tests/requirements-report.txt
python3 load-tests/analyze_local.py "$evidence" --select
python3 load-tests/plot_local.py "$evidence"
python3 load-tests/write_local_report.py "$evidence" --chrome /absolute/path/to/chrome
python3 load-tests/report_pdf.py "$evidence" --github-repo https://github.com/LinCai-prog/CS6650-Assignment3
```

The chart inputs are the original run logs, and the screenshot uses the client log response. The report's editable Markdown lives with the evidence. Host overhead, synchronized clocks, storage caches, and the workload distribution differ from a cloud deployment, so keep the local and any later AWS measurements separate.
