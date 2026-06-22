# rtorrent-scgi-proxy

A small SCGI-to-SCGI proxy for rTorrent. It preserves the SCGI protocol, validates a token in the request path, restricts the source IP address/CIDR, and forwards requests to a local rTorrent backend.

Repository: https://github.com/pyTorrent/rtorrent-scgi-proxy

## Quick start

```sh
git clone https://github.com/pyTorrent/rtorrent-scgi-proxy.git
cd rtorrent-scgi-proxy
```

Download archive:

```sh
wget https://github.com/pyTorrent/rtorrent-scgi-proxy/archive/refs/heads/main.tar.gz -O rtorrent-scgi-proxy.tar.gz
```

## How it works

The client connects to the proxy over SCGI, for example:

```text
scgi://10.10.110.11:5050/proxy/YOUR_TOKEN
```

The proxy:

1. checks the client IP against `ALLOW_NET`,
2. validates the token from the `/proxy/<TOKEN>` path,
3. rewrites `REQUEST_URI` to `/RPC2`,
4. forwards the request to a local rTorrent instance over TCP or a Unix socket.

## Configuration

Environment file for systemd:

```sh
/etc/rtorrent-scgi-proxy.env
```

Example:

```sh
LISTEN_ADDR=10.10.110.11:5050
TOKEN=change-me-long-random-token
TARGET_NETWORK=tcp
TARGET_ADDRESS=127.0.0.1:5000
TARGET_URI=/RPC2
ALLOW_NET=10.10.0.0/16
READ_TIMEOUT=15s
WRITE_TIMEOUT=30s
DIAL_TIMEOUT=5s
MAX_HEADER_BYTES=65536
MAX_CONTENT_BYTES=10485760
```

Backend over a Unix socket:

```sh
TARGET_NETWORK=unix
TARGET_ADDRESS=/run/rtorrent/rtorrent.sock
```

## Build and test

```sh
go test ./...
./scripts/build.sh
```

Build output:

```text
dist/rtorrent-scgi-proxy-linux-amd64
```

Cross-build:

```sh
GOOS=linux GOARCH=arm64 ./scripts/build.sh
```

## systemd installation

```sh
sudo ./scripts/install.sh
sudo nano /etc/rtorrent-scgi-proxy.env
sudo systemctl enable --now rtorrent-scgi-proxy
sudo systemctl status rtorrent-scgi-proxy
```

Manual installation:

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin rtproxy
sudo install -m 0755 dist/rtorrent-scgi-proxy-linux-amd64 /usr/local/bin/rtorrent-scgi-proxy
sudo install -m 0644 systemd/rtorrent-scgi-proxy.service /etc/systemd/system/rtorrent-scgi-proxy.service
sudo install -m 0600 examples/rtorrent-scgi-proxy.env /etc/rtorrent-scgi-proxy.env
sudo systemctl daemon-reload
sudo systemctl enable --now rtorrent-scgi-proxy
```

## Publishing changes

From the repository root:

```sh
git add .
git commit -m "Add rTorrent SCGI proxy"
git push origin main
```

## Security

Do not expose this proxy publicly without additional protection. Recommended minimum:

- set `ALLOW_NET` to a private subnet or VPN range,
- use a long, random `TOKEN`,
- restrict access to the `LISTEN_ADDR` port with a firewall,
- prefer WireGuard or another private tunnel,
- keep rTorrent SCGI local only: `127.0.0.1` or a Unix socket.

SCGI has no built-in TLS or authentication. This proxy adds simple token-based authorization and an IP allowlist, but it does not replace VPN/TLS protection.

## Environment variables

| Variable | Default | Description |
|---|---:|---|
| `LISTEN_ADDR` | `127.0.0.1:5050` | Proxy listen address. |
| `TOKEN` | none | Required token in the `/proxy/<TOKEN>` path. |
| `TARGET_NETWORK` | `tcp` | `tcp` or `unix`. |
| `TARGET_ADDRESS` | `127.0.0.1:5000` | Local rTorrent SCGI backend. |
| `TARGET_URI` | `/RPC2` | URI forwarded to rTorrent. |
| `ALLOW_NET` | `127.0.0.1` | Allowed IP, CIDR, comma-separated list, or `*`. |
| `READ_TIMEOUT` | `15s` | Client read timeout. |
| `WRITE_TIMEOUT` | `30s` | Write/response timeout. |
| `DIAL_TIMEOUT` | `5s` | Backend connection timeout. |
| `MAX_HEADER_BYTES` | `65536` | SCGI header size limit. |
| `MAX_CONTENT_BYTES` | `10485760` | XML-RPC body size limit. |
