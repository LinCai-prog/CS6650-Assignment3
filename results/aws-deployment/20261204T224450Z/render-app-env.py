"""Read one database secret via stdin and emit one systemd EnvironmentFile via stdout."""
from pathlib import Path
import sys

role, node, rabbit_file = sys.argv[1:]
database_password = sys.stdin.read()
rabbit_password = Path(rabbit_file).read_text()
if not database_password or not rabbit_password or any(c in database_password+rabbit_password for c in '\r\n\0'):
    raise SystemExit("Credential input must be present and single-line")
env = {}
if role == 'skitrak_writer':
    for line in Path('deployment/consumer-v3.env.example').read_text().splitlines():
        if line and not line.startswith('#'):
            k, v = line.split('=', 1)
            env[k] = v
    env.update(SKITRAK_BATCH_SIZE='100', SKITRAK_FLUSH_MS='100', SKITRAK_WRITERS='4', SKITRAK_WRITE_CONNECTIONS='6')
else:
    env.update(SKITRAK_READ_CONNECTIONS='4', SKITRAK_DECLARE_SWIPE_TOPOLOGY='true', SKITRAK_SWIPE_QUEUE_TTL_MS='0',
               SKITRAK_LEADERBOARD_GENERATION_PROBES='true', SERVER_ID=node, RABBITMQ_CHANNEL_POOL_SIZE='24')
env.update(SKITRAK_JDBC_URL='jdbc:postgresql://172.31.24.245:5432/skitrak?sslmode=verify-full&sslrootcert=/etc/cs6650/postgres-ca.crt',
           SKITRAK_DB_USER=role, SKITRAK_DB_PASSWORD=database_password, RABBITMQ_HOST='172.31.16.7',
           RABBITMQ_PORT='5672', RABBITMQ_USERNAME='skitrak', RABBITMQ_PASSWORD=rabbit_password, RABBITMQ_VHOST='skitrak-a3')

def quote(value):
    return '"' + ''.join('\\'+c if c in '\\"$`' else c for c in value) + '"'

for key, value in env.items():
    print(f'{key}={quote(value)}')
