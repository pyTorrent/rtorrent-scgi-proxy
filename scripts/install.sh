#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")/.."

SERVICE_USER="${SERVICE_USER:-rtproxy}"
SERVICE_GROUP="${SERVICE_GROUP:-rtproxy}"
CONFIG_DIR="${CONFIG_DIR:-/etc/rtorrent-scgi-proxy}"
CONFIG_FILE="${CONFIG_FILE:-$CONFIG_DIR/config.yaml}"
ENV_EXAMPLE_FILE="${ENV_EXAMPLE_FILE:-$CONFIG_DIR/rtorrent-scgi-proxy.env.example}"
LOG_DIR="${LOG_DIR:-/var/log/rtorrent-scgi-proxy}"

if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin "$SERVICE_USER"
fi

BIN_PATH="$(VERSION="${VERSION:-1.4.0}" ./scripts/build-dist.sh)"
install -m 0755 "$BIN_PATH" /usr/local/bin/rtorrent-scgi-proxy

install -d -m 0750 -o root -g "$SERVICE_GROUP" "$CONFIG_DIR"
install -d -m 0700 -o "$SERVICE_USER" -g "$SERVICE_GROUP" "$LOG_DIR"

if [ ! -f "$CONFIG_FILE" ]; then
  install -m 0640 -o root -g "$SERVICE_GROUP" examples/config.yaml "$CONFIG_FILE"
  printf '%s\n' "Created $CONFIG_FILE - edit token/backends before enabling the service."
else
  chown root:"$SERVICE_GROUP" "$CONFIG_FILE"
  chmod 0640 "$CONFIG_FILE"
  printf '%s\n' "Kept existing $CONFIG_FILE."
fi

install -m 0640 -o root -g "$SERVICE_GROUP" examples/rtorrent-scgi-proxy.env "$ENV_EXAMPLE_FILE"
printf '%s\n' "Installed optional .env example: $ENV_EXAMPLE_FILE"

install -m 0644 systemd/rtorrent-scgi-proxy.service /etc/systemd/system/rtorrent-scgi-proxy.service

if [ -d /etc/logrotate.d ]; then
  install -m 0644 logrotate/rtorrent-scgi-proxy /etc/logrotate.d/rtorrent-scgi-proxy
  printf '%s\n' 'Installed /etc/logrotate.d/rtorrent-scgi-proxy.'
fi

systemctl daemon-reload
printf '%s\n' "Validate: sudo -u $SERVICE_USER /usr/local/bin/rtorrent-scgi-proxy --check-config --config $CONFIG_FILE"
printf '%s\n' 'Enable/start: systemctl enable --now rtorrent-scgi-proxy'
printf '%s\n' 'Logs: journalctl -u rtorrent-scgi-proxy -e; RPC debug log: /var/log/rtorrent-scgi-proxy/rpc.log'
