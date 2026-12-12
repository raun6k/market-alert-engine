#!/bin/sh
# Installs or updates the engine on a Debian or Ubuntu server. Run as root.
#
# Before the first run, create these two files:
#   /etc/alertengine.env       API_KEY=<your Twelve Data key>
#   /etc/alertengine.hostname  the public host name, for example 203-0-113-7.sslip.io
set -eu

test -s /etc/alertengine.env || { echo "/etc/alertengine.env is missing"; exit 1; }
test -s /etc/alertengine.hostname || { echo "/etc/alertengine.hostname is missing"; exit 1; }
chmod 600 /etc/alertengine.env

command -v caddy >/dev/null || { apt-get update && apt-get install -y caddy; }
id alertengine >/dev/null 2>&1 || useradd --system --home /var/lib/alertengine --shell /usr/sbin/nologin alertengine

mkdir -p /opt/alertengine
if [ -f /opt/alertengine/alertengine ]; then
	# To roll back: copy alertengine.previous over alertengine and restart.
	cp /opt/alertengine/alertengine /opt/alertengine/alertengine.previous
fi
install -m 755 /tmp/alertengine-linux /opt/alertengine/alertengine.new
mv /opt/alertengine/alertengine.new /opt/alertengine/alertengine
install -m 644 /tmp/alertengine.service /etc/systemd/system/alertengine.service
sed "s/^HOSTNAME {/$(cat /etc/alertengine.hostname) {/" /tmp/Caddyfile >/etc/caddy/Caddyfile

systemctl daemon-reload
systemctl enable alertengine
systemctl restart alertengine
systemctl reload-or-restart caddy
sleep 2
systemctl --no-pager --lines=5 status alertengine
