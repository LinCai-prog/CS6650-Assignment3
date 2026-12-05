#!/bin/bash
set -euo pipefail
private_ip=$1
version=9.0.124
file="apache-tomcat-$version.tar.gz"
app=/opt/tomcat9
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
if ! sudo -n test -x "$app/bin/catalina.sh"; then
    cd "$work"
    curl -fSsL --retry 2 --max-time 90 "https://dlcdn.apache.org/tomcat/tomcat-9/v$version/bin/$file" -o "$file"
    checksum=$(curl -fSsL --retry 2 --max-time 30 "https://downloads.apache.org/tomcat/tomcat-9/v$version/bin/$file.sha512" | awk 'NR==1 {print $1}')
    [[ "$checksum" =~ ^[0-9a-fA-F]{128}$ ]]
    printf '%s  %s\n' "$checksum" "$file" | sha512sum -c -
    sudo -n install -d -m 0755 "$app"
    sudo -n tar --no-same-owner -xzf "$file" --strip-components=1 -C "$app"
    sudo -n install -d -m 0750 "$app/a3-bundled-webapps"
    for example in ROOT docs examples host-manager manager; do
        if sudo -n test -d "$app/webapps/$example"; then
            sudo -n mv "$app/webapps/$example" "$app/a3-bundled-webapps/$example"
        fi
    done
fi
if ! getent passwd tomcat9 >/dev/null; then
    sudo -n useradd --system --user-group --home-dir "$app" --shell /sbin/nologin tomcat9
fi
sudo -n chown -R tomcat9:tomcat9 "$app/logs" "$app/temp" "$app/work" "$app/webapps"
sudo -n python3 - "$app/conf/server.xml" "$private_ip" <<'PY'
import re,sys
from pathlib import Path
path=Path(sys.argv[1])
text=path.read_text()
pattern=r'(<Connector port="8080")(?: address="[^"]+")?'
new,n=re.subn(pattern,lambda m: m[1]+' address="'+sys.argv[2]+'"',text)
assert n==1
path.write_text(new)
PY
home=$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")
sudo -n tee /etc/systemd/system/tomcat9.service >/dev/null <<UNIT
[Unit]
Description=CS6650 Assignment 3 Tomcat 9 ingest
After=network-online.target
Wants=network-online.target

[Service]
User=tomcat9
Group=tomcat9
Environment=JAVA_HOME=$home
EnvironmentFile=/etc/cs6650/ingest.env
WorkingDirectory=/opt/tomcat9
ExecStart=/opt/tomcat9/bin/catalina.sh run
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT
sudo -n systemctl daemon-reload
sudo -n chgrp -R tomcat9 "$app/bin" "$app/conf" "$app/lib"
sudo -n chmod -R g+rX "$app/bin" "$app/conf" "$app/lib"
sudo -n bash -c 'chmod g+x /opt/tomcat9/bin/*.sh'
sudo -n -u tomcat9 env "JAVA_HOME=$home" "$app/bin/version.sh" | grep -E 'Server version|JVM Version|JVM Vendor'
