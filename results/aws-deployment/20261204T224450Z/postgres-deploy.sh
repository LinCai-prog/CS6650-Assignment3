#!/bin/bash
set -euo pipefail
umask 077
stage=$1
sql=(sudo -n -u postgres psql -X -v ON_ERROR_STOP=1 -d skitrak)
backup=/var/backups/cs6650-a3-postgres
hba=$("${sql[@]}" -Atc 'SHOW hba_file')
conf=$("${sql[@]}" -Atc 'SHOW config_file')
sudo -n test -f "$hba"
sudo -n test -f "$conf"
sudo -n install -d -m 700 "$backup"
sudo -n cp -an "$hba" "$backup/pg_hba.conf.pre-a3"
sudo -n cp -an "$(dirname "$conf")/postgresql.auto.conf" "$backup/postgresql.auto.conf.pre-a3"
sudo -n python3 - "$hba" <<'PY'
from pathlib import Path
import os, re, shutil, sys, tempfile
path = Path(sys.argv[1])
original = path.read_text()
block = """# BEGIN CS6650 A3 private TLS
hostssl skitrak skitrak_writer 172.31.16.7/32 scram-sha-256
hostssl skitrak skitrak_reader 172.31.29.0/32 scram-sha-256
hostssl skitrak skitrak_reader 172.31.45.39/32 scram-sha-256
host skitrak skitrak_writer,skitrak_reader 0.0.0.0/0 reject
host skitrak skitrak_writer,skitrak_reader ::/0 reject
# END CS6650 A3 private TLS
"""
clean = re.sub(r"(?ms)^# BEGIN CS6650 A3 private TLS\n.*?^# END CS6650 A3 private TLS\n", "", original)
replacement = block + clean
if replacement != original:
    fd, tmp = tempfile.mkstemp(prefix=".a3-hba-", dir=path.parent)
    os.close(fd)
    try:
        shutil.copy2(path,tmp)
        info=path.stat()
        os.chown(tmp, info.st_uid, info.st_gid)
        Path(tmp).write_text(replacement)
        os.replace(tmp,path)
    finally:
        Path(tmp).unlink(missing_ok=True)
print("HBA candidate written; local administrator rules preserved.")
PY
invalid=$("${sql[@]}" -Atc "SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL")
if [[ "$invalid" != 0 ]]; then
  "${sql[@]}" -c "SELECT line_number, error FROM pg_hba_file_rules WHERE error IS NOT NULL"
  sudo -n cp -a "$backup/pg_hba.conf.pre-a3" "$hba"
  exit 1
fi
"${sql[@]}" -c 'SELECT pg_reload_conf()'
"${sql[@]}" -c "SELECT line_number,type,database,user_name,address,auth_method FROM pg_hba_file_rules WHERE line_number BETWEEN 2 AND 6"
"${sql[@]}" -f "$stage/database/setup.sql" -f "$stage/deployment/a3-role-grants.sql" \
  -c 'REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA skitrak FROM PUBLIC;'
"${sql[@]}" -f "$stage/database/smoke-test.sql"
"${sql[@]}" <<'SQL'
SELECT format('ALTER SYSTEM SET shared_preload_libraries = %L',
              concat_ws(', ',nullif(current_setting('shared_preload_libraries'),''),'pg_stat_statements'))
WHERE NOT 'pg_stat_statements'=ANY(regexp_split_to_array(current_setting('shared_preload_libraries'),'\s*,\s*')) \gexec
ALTER SYSTEM SET track_io_timing = 'on';
ALTER SYSTEM SET log_lock_waits = 'on';
ALTER SYSTEM SET deadlock_timeout = '200ms';
SQL
if [[ "$("${sql[@]}" -Atc "SELECT 'pg_stat_statements'=ANY(regexp_split_to_array(current_setting('shared_preload_libraries'),'\\s*,\\s*'))")" == f ]]; then
    sudo -n systemctl restart postgresql
else
    "${sql[@]}" -c 'SELECT pg_reload_conf()'
fi
"${sql[@]}" -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements;' \
 -c "SELECT name,setting,unit FROM pg_settings WHERE name IN ('ssl','fsync','synchronous_commit','shared_preload_libraries','track_io_timing','log_lock_waits','deadlock_timeout') ORDER BY name" \
 -c 'SELECT extname,extversion FROM pg_extension WHERE extname = $$pg_stat_statements$$' \
 -c "SELECT count(*) AS observed_statements FROM pg_stat_statements" \
 -c "SELECT has_function_privilege('skitrak_writer','skitrak.record_swipes(jsonb)','EXECUTE') AS writer_exec,
            has_function_privilege('skitrak_reader','skitrak.record_swipes(jsonb)','EXECUTE') AS reader_exec,
            has_table_privilege('skitrak_reader','skitrak.swipe_events','INSERT,UPDATE,DELETE') AS reader_can_modify,
            has_function_privilege('skitrak_reader','skitrak.skier_stats(text)','EXECUTE') AS reader_stats;"
