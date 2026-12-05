#!/bin/bash
set -euo pipefail
node=cs6650-a3-rabbitmq
if ! sudo -n docker container inspect "$node" >/dev/null 2>&1; then
    sudo -n docker pull rabbitmq:4-management
    sudo -n docker volume create cs6650-a3-rabbitmq-data
    sudo -n docker run -d --name "$node" --hostname rabbitmq-a3 --restart unless-stopped \
        --env-file /etc/cs6650/rabbitmq.env \
        -p 172.31.16.7:5672:5672 -p 127.0.0.1:15672:15672 \
        -v cs6650-a3-rabbitmq-data:/var/lib/rabbitmq rabbitmq:4-management
else
    sudo -n docker start "$node"
fi
for i in {1..40}; do
    if sudo -n docker exec "$node" rabbitmq-diagnostics -q check_running >/dev/null 2>&1; then break; fi
    sleep 2
done
sudo -n docker exec "$node" rabbitmq-diagnostics -q check_running
sudo -n docker exec "$node" rabbitmqctl version
sudo -n docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' rabbitmq:4-management
sudo -n docker port "$node"
sudo -n docker exec "$node" rabbitmqctl list_vhosts name
sudo -n docker exec "$node" rabbitmqctl list_permissions -p skitrak-a3
