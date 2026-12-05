#!/bin/bash
set -euo pipefail
node=$1
date -u '+%FT%TZ'
hostname
printf '\nService sockets\n'
sudo -n ss -ltn | awk '$4 ~ /:(5432|5672|15672|8080)$/'
printf '\nHost memory (MiB)\n'
free -m
printf '\nRoot filesystem\n'
df -h /
printf '\nHost load\n'
cat /proc/loadavg
case "$node" in
  postgres)
    systemctl show postgresql.service -p ActiveState -p SubState -p MainPID -p MemoryCurrent
    sudo -n -u postgres psql -X -v ON_ERROR_STOP=1 -d skitrak \
      -c 'SELECT pg_size_pretty(pg_database_size(current_database())) AS database_size;' \
      -c 'SELECT sum(calls) AS recorded_calls, round(sum(total_exec_time)::numeric,2) AS execution_ms, sum(shared_blks_read) AS shared_blocks_read, sum(shared_blks_hit) AS shared_blocks_hit FROM pg_stat_statements;'
    exit
    ;;
  processing)
    unit=consumer-v3.service
    file=/etc/cs6650/consumer-v3.env
    sudo -n docker stats --no-stream --format 'rabbit={{.Name}} cpu={{.CPUPerc}} memory={{.MemUsage}}' cs6650-a3-rabbitmq
    ;;
  ingest1|ingest2)
    unit=tomcat9.service
    file=/etc/cs6650/ingest.env
    ;;
  *) exit 2 ;;
esac
systemctl show "$unit" -p ActiveState -p SubState -p MainPID -p MemoryCurrent
sudo -n awk -F= '$1 ~ /^(SKITRAK_(JDBC_URL|DB_USER|BATCH_MODE|BATCH_SIZE|FLUSH_MS|PREFETCH|RESORT_CAPACITY|GLOBAL_CAPACITY|PUBLICATION_CAPACITY|INTAKE_THREADS|AGGREGATION_THREADS|WRITERS|WRITE_CONNECTIONS|READ_CONNECTIONS|CHECKOUT_MS|BREAKER_THRESHOLD|BREAKER_COOLDOWN_MS|ATTEMPTS|RETRY_WINDOW_MS|RETRY_INITIAL_MS|RETRY_CAP_MS|REPORT_MS|SHUTDOWN_MS|DECLARE_SWIPE_TOPOLOGY|SWIPE_QUEUE_TTL_MS|LEADERBOARD_GENERATION_PROBES)|RABBITMQ_(HOST|PORT|USERNAME|VHOST|CHANNEL_POOL_SIZE)|SERVER_ID)$/ {print}' "$file"
sudo -n stat -c '%a %U %G %n' "$file" /etc/cs6650/postgres-ca.crt
