\set ON_ERROR_STOP on

BEGIN;
\ir sql/schema.sql
\ir sql/consumer-owner.sql
\ir sql/consumer-recovery-probe.sql
\ir sql/write.sql
\ir sql/queries.sql
COMMIT;
