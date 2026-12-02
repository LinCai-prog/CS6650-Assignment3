BEGIN READ ONLY;
SELECT clock_timestamp() AS sampled_utc, current_setting('shared_buffers') AS shared_buffers;
SELECT relname, heap_blks_read, heap_blks_hit, idx_blks_read, idx_blks_hit
FROM pg_statio_user_tables WHERE schemaname='skitrak' ORDER BY relname;
SELECT relname, indexrelname, idx_blks_read, idx_blks_hit
FROM pg_statio_user_indexes WHERE schemaname='skitrak' ORDER BY idx_blks_read DESC;
SELECT backend_type, object, context, reads, writes, evictions, read_time, write_time
FROM pg_stat_io WHERE reads+coalesce(writes,0)>0 ORDER BY reads+coalesce(writes,0) DESC;
ROLLBACK;
