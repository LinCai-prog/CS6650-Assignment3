"""Manage only the temporary benchmark database HBA block on the PostgreSQL host."""
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

PSQL = ["sudo", "-n", "-u", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-d", "skitrak"]


def sql(statement):
    return subprocess.check_output([*PSQL, "-c", statement], text=True, timeout=15).strip()


def replace(path, content, original_info):
    descriptor, name = tempfile.mkstemp(prefix=".cs6650-a3-tuning-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w") as output:
            os.fchown(output.fileno(), original_info.st_uid, original_info.st_gid)
            os.fchmod(output.fileno(), original_info.st_mode & 0o777)
            output.write(content)
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def main():
    os.umask(0o077)
    action, label, *databases = sys.argv[1:]
    assert action in ("install", "verify", "reinstall", "remove") and re.fullmatch(r"[0-9TZ]{16}", label)
    assert len(databases) == 5 and len(set(databases)) == len(databases)
    assert all(re.fullmatch(r"a3t_[0-9]{8}_[a-z0-9_]+", name) for name in databases)
    dbs = ",".join(databases)
    begin, end = f"# BEGIN CS6650 TUNING {label}\n", f"# END CS6650 TUNING {label}\n"
    # The test roles can enter only over verified-TLS private app host paths.
    block = begin + "\n".join((
        f"hostssl {dbs} skitrak_writer 172.31.16.7/32 scram-sha-256",
        f"hostssl {dbs} skitrak_reader 172.31.29.0/32 scram-sha-256",
        f"hostssl {dbs} skitrak_reader 172.31.45.39/32 scram-sha-256",
        f"host {dbs} skitrak_writer,skitrak_reader 0.0.0.0/0 reject",
        f"host {dbs} skitrak_writer,skitrak_reader ::/0 reject",
    )) + "\n" + end
    path = Path(sql("SHOW hba_file"))
    info = path.stat()
    previous = path.read_text()
    if action == "verify":
        assert previous.count(block) == 1 and previous.startswith(block), "Unexpected temporary HBA block"
        assert sql("SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL") == "0"
        print("PASS existing private TLS block for five test databases")
        return
    if action in ("install", "reinstall"):
        assert begin not in previous and end not in previous, "Overlapping tuning configuration"
        backup = Path(f"/var/backups/cs6650-a3-postgres/pg_hba.conf.before-tuning-{label}")
        if action == "reinstall":
            assert backup.read_text() == previous, "Original HBA configuration has changed"
        else:
            with backup.open("x") as output:
                os.fchmod(output.fileno(), 0o600)
                output.write(previous)
        updated = block + previous
    else:
        assert previous.count(block) == 1, "Tuning block is missing or was edited"
        updated = previous.replace(block, "", 1)

    replace(path, updated, info)
    try:
        errors = sql("SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL")
        if errors != "0":
            raise RuntimeError(f"HBA has {errors} validation errors")
        if sql("SELECT pg_reload_conf()") != "t":
            raise RuntimeError("PostgreSQL did not accept HBA reload")
    except BaseException:
        replace(path, previous, info)
        sql("SELECT pg_reload_conf()")
        raise
    print(f"PASS {action} private TLS block for five test databases")


if __name__ == "__main__":
    main()
