#!/bin/bash
set -euo pipefail
ip=$1
sudo -n -u tomcat9 sha256sum /opt/tomcat9/webapps/server-v2.war
sudo -n systemctl enable --now tomcat9.service
for try in {1..45}; do
    if curl --silent --fail --max-time 3 "http://$ip:8080/server-v2/skiers/stats"; then
        echo
        echo 'PASS ingest accepted topology initialization request'
        exit 0
    fi
    sleep 2
done
sudo -n journalctl -u tomcat9.service --no-pager -n 35 -o cat
exit 1
