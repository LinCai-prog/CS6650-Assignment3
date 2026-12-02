#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
project="${A3_PROJECT:-assignment3-v3}"
compose=(docker compose -f "$root/deployment/assignment3.compose.yaml" -p "$project")

wait_http() {
    local url="$1"
    for ((attempt=0; attempt<90; attempt++)); do
        if curl --silent --fail --max-time 3 --output /dev/null "$url"; then return; fi
        sleep 1
    done
    echo "Timeout waiting for $url" >&2
    return 1
}

case "${1:-status}" in
    start)
        test -s "$root/server-v2/target/ski-servlet-1.0-SNAPSHOT.war"
        test -s "$root/consumer-v3/target/consumer-v3-1.0-SNAPSHOT-all.jar"
        "${compose[@]}" up -d --wait postgres rabbit
        "${compose[@]}" up -d ingest-a ingest-b
        for host in ingest-a ingest-b; do
            address=$("${compose[@]}" port "$host" 8080)
            wait_http "http://$address/server-v2/skiers/stats"
        done
        "${compose[@]}" up -d consumer
        for host in ingest-a ingest-b; do
            address=$("${compose[@]}" port "$host" 8080)
            wait_http "http://$address/server-v2/health"
            printf '%s http://%s/server-v2\n' "$host" "$address"
        done
        ;;
    status) "${compose[@]}" ps ;;
    stop)
        "${compose[@]}" stop consumer
        "${compose[@]}" stop ingest-a ingest-b rabbit postgres
        ;;
    *) echo "Usage: $0 start|status|stop" >&2; exit 2 ;;
esac
