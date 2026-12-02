SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements') AS has_statements \gset
\if :has_statements
SELECT COALESCE(sum(calls), 0)::bigint AS statement_calls
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND toplevel
  AND query NOT ILIKE '%stage7_sample%' \gset
\else
\set statement_calls NULL
\endif

WITH activity AS (
    SELECT count(*) AS connections, count(*) FILTER (WHERE state = 'active') AS active,
           count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waiters,
           coalesce(max(extract(epoch FROM clock_timestamp() - query_start) * 1000)
               FILTER (WHERE wait_event_type = 'Lock'), 0) AS max_waiting_query_age_ms
    FROM pg_stat_activity
    WHERE datname = current_database() AND backend_type = 'client backend' AND pid <> pg_backend_pid()
), io AS (
    SELECT sum(coalesce(reads, 0)::numeric * op_bytes) AS read_bytes,
           sum(coalesce(writes, 0)::numeric * op_bytes) AS write_bytes,
           sum(read_time) AS read_ms, sum(write_time) AS write_ms
    FROM pg_stat_io
)
SELECT /* stage7_sample */ json_build_object(
    'utc', to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
    'statementCalls', :statement_calls::bigint, 'connections', activity.connections,
    'activeConnections', activity.active, 'lockWaiters', activity.lock_waiters,
    'maxWaitingQueryAgeMs', activity.max_waiting_query_age_ms,
    'commitCount', stats.xact_commit, 'rollbackCount', stats.xact_rollback,
    'blocksHit', stats.blks_hit, 'blocksRead', stats.blks_read, 'deadlocks', stats.deadlocks,
    'databaseReadMs', stats.blk_read_time, 'databaseWriteMs', stats.blk_write_time,
    'instanceReadBytes', io.read_bytes, 'instanceWriteBytes', io.write_bytes,
    'instanceReadMs', io.read_ms, 'instanceWriteMs', io.write_ms,
    'statsReset', stats.stats_reset)
FROM pg_stat_database stats CROSS JOIN activity CROSS JOIN io
WHERE stats.datname = current_database();
