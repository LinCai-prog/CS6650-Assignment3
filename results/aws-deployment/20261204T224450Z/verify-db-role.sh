#!/bin/bash
set -euo pipefail
source "$1"
export PGHOST=172.31.24.245 PGPORT=5432 PGDATABASE=skitrak PGUSER="$SKITRAK_DB_USER" PGSSLMODE=verify-full
export PGSSLROOTCERT=/etc/cs6650/postgres-ca.crt PGCONNECT_TIMEOUT=5 PGAPPNAME=cs6650-a3-role-verification LC_ALL=C
export PGPASSWORD="$SKITRAK_DB_PASSWORD"
query=(psql -X -w -v ON_ERROR_STOP=1)
"${query[@]}" -c 'SELECT current_user, current_database(), ssl, version, cipher FROM pg_stat_ssl WHERE pid=pg_backend_pid();'
if test "$PGUSER" = skitrak_writer; then
 "${query[@]}" <<'SQL'
BEGIN;
SELECT generation FROM skitrak.consumer_owner WHERE singleton FOR SHARE;
DO $test$
DECLARE count_written integer;
BEGIN
 SELECT count(*) INTO count_written FROM skitrak.record_swipes(jsonb_build_array(jsonb_build_object(
  'eventId',gen_random_uuid()::text,'resortID','1','dayID','17','skierID','999998',
  'liftID','2','vertical',74,'time',19,'timestamp','2200-01-01T12:00:00Z','serverId','aws-role-probe')));
 IF count_written <> 1 THEN RAISE EXCEPTION 'Expected one provisional write'; END IF;
 UPDATE skitrak.consumer_recovery_probe SET checked_at=clock_timestamp() WHERE singleton;
 IF NOT FOUND THEN RAISE EXCEPTION 'Recovery probe row missing'; END IF;
END
$test$;
ROLLBACK;
SQL
 echo 'PASS writer acquired fence, wrote swipe and updated probe in rolled-back transaction'
else
 "${query[@]}" -c "SELECT count(*) FROM skitrak.skier_stats('42');" \
   -c "SELECT count(*) FROM skitrak.resort_leaderboard('1','17',10);"
 if output=$("${query[@]}" -c 'UPDATE skitrak.skier_daily_totals SET run_count=run_count WHERE false;' 2>&1); then
    echo 'FAIL reader unexpectedly has UPDATE permission'; exit 1
 fi
 grep -q 'permission denied' <<<"$output"
 echo 'PASS reader query allowed; UPDATE denied'
fi
if output=$(PGSSLMODE=disable "${query[@]}" -c 'SELECT 1' 2>&1); then
    echo 'FAIL non-TLS login unexpectedly succeeded'; exit 1
fi
grep -Eq 'pg_hba.conf rejects connection.*no encryption' <<<"$output"
echo 'PASS non-TLS attempt rejected by PostgreSQL'
