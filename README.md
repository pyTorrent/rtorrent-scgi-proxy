# rtorrent-scgi-proxy

SCGI-to-SCGI proxy for rTorrent. It validates client IP, token and route, then forwards XML-RPC to one or many configured rTorrent SCGI backends. Existing single-backend configs remain compatible.

## Routes

```text
/proxy/<TOKEN>           -> default backend from TARGET_*
/proxy/<TOKEN>/<backend> -> named backend from BACKENDS
```

Example:

```text
scgi://10.10.110.11:5050/proxy/change-me/rt1
scgi://10.10.110.11:5050/proxy/change-me/rt2
```

## Configuration sources

You can use either `.env` style config or a config file.

Priority:

1. real environment variables,
2. `--env-file` / `ENV_FILE`,
3. `--config` / `CONFIG_FILE`,
4. defaults.

Validate without starting the server:

```sh
rtorrent-scgi-proxy --check-config --env-file /etc/rtorrent-scgi-proxy.env
rtorrent-scgi-proxy --check-config --config /etc/rtorrent-scgi-proxy/config.yaml
```

## Backward-compatible `.env`

Old config still works:

```sh
LISTEN_ADDR=10.10.110.11:5050
TOKEN=change-me-long-random-token
TARGET_NETWORK=tcp
TARGET_ADDRESS=127.0.0.1:5000
TARGET_URI=/RPC2
ALLOW_NET=10.10.0.0/16
```

Add multiple rTorrent instances:

```sh
BACKENDS=rt1=tcp://127.0.0.1:5000,rt2=tcp://127.0.0.1:5001,rt3=tcp://127.0.0.1:5002,rt4=tcp://127.0.0.1:5003
```

Unix sockets:

```sh
TARGET_NETWORK=unix
TARGET_ADDRESS=/run/rtorrent/default.sock
BACKENDS=rt1=unix:///run/rtorrent/rt1.sock,rt2=unix:///run/rtorrent/rt2.sock
```

The systemd unit uses `PrivateTmp=yes`, so a socket under `/tmp` is not visible to the service.

Optional backend URI:

```sh
BACKENDS=rt1=tcp://127.0.0.1:5000|/RPC2,rt2=tcp://127.0.0.1:5001|/RPC2
```

## Config file example

See `examples/config.yaml`.

```yaml
listen_addr: "10.10.110.11:5050"
control_listen_addr: "127.0.0.1:5051"

token: "change-me-long-random-token"
target_uri: "/RPC2"

allow_net:
  - "10.10.0.0/16"

read_timeout: "15s"
write_timeout: "30s"
dial_timeout: "5s"
max_header_bytes: 65536
max_content_bytes: 10485760

backends:
  movies:
    url: "tcp://127.0.0.1:5000"
    uri: "/RPC2"
    token: "movies-token"
    read_only: true
  series:
    url: "tcp://127.0.0.1:5001"
    token: "series-token"
    read_only: true
  admin:
    url: "tcp://127.0.0.1:5002"
    token: "admin-token"
    read_only: false

system_proxy:
  enabled: true
  disk_paths:
    - "/"
    - "/home"

rpc_acl:
  allow_methods: []
  deny_methods:
    - "system.method.*"
    - "execute*"
    - "load.*"
```

Empty `allow_methods` and `deny_methods` mean no RPC method filtering. This is the default. An unknown option is ignored with a `config warning` in the log.

Equivalent `.env`:

```sh
BACKENDS=movies=tcp://127.0.0.1:5000|/RPC2,series=tcp://127.0.0.1:5001,admin=tcp://127.0.0.1:5002
BACKEND_TOKENS=movies=movies-token,series=series-token,admin=admin-token
READ_ONLY_BACKENDS=movies,series
```

Global `TOKEN` still works for every backend for compatibility. `BACKEND_TOKENS` adds per-backend tokens.

## Security controls

### Client IP allowlist

```sh
ALLOW_NET=127.0.0.1,10.10.0.0/16
```

`*` is supported, but not recommended.

### Request size and concurrency

```sh
MAX_HEADER_BYTES=65536
MAX_BODY_BYTES=1048576
MAX_CONCURRENT_REQUESTS=64
MAX_CONCURRENT_PER_BACKEND=16
```

`MAX_CONTENT_BYTES` remains supported as an alias for `MAX_BODY_BYTES`.

### Timeouts

```sh
SCGI_CONNECT_TIMEOUT=5s
SCGI_READ_TIMEOUT=15s
SCGI_WRITE_TIMEOUT=30s
```

Old aliases still work: `DIAL_TIMEOUT`, `READ_TIMEOUT`, `WRITE_TIMEOUT`.

`SCGI_READ_TIMEOUT` limits reading the request header and each pause in the request body. `SCGI_WRITE_TIMEOUT` limits sending the request to rTorrent and each pause while the response is copied. A response that is slow but still moving is not cut.

### Slow or hung rTorrent

| Option (YAML: lower case) | Default | Meaning |
|---|---|---|
| `RESPONSE_TIMEOUT` (`SCGI_RESPONSE_TIMEOUT`) | write timeout | Wait for the first byte of the answer. Raise it for long `execute.*` commands |
| `REQUEST_TIMEOUT` | `5m` | Limit for one whole request, `0` turns it off |
| `QUEUE_TIMEOUT` | `2s` | Wait for a free backend slot before `503`, `0` refuses at once |
| `BACKEND_FAILURE_THRESHOLD` | `5` | Failures in a row that start a health check of the backend, `0` turns this off |
| `BACKEND_SUSPEND_AFTER` | `10s` | Suspend the backend when that check stays unanswered this long |
| `BACKEND_FAILURE_COOLDOWN` | `5s` | Pause between health checks after one fails |
| `CLIENT_ABORT_DETECTION` | `true` | Drop the rTorrent connection when the client disconnects. Set `false` only for clients that close their sending side and still wait for the answer |
| `SHUTDOWN_TIMEOUT` | `20s` | Time for active requests to finish on stop. Keep it below systemd `TimeoutStopSec` |

A hung rTorrent still accepts connections, because the kernel does it. Without suspension every retry would wait in its queue and run after it wakes up. A failure is a timeout, a reset connection, an empty answer, or a client that left after waiting at least 3 seconds. Any answer resets the count and ends the suspension at once.

A slow rTorrent with many torrents is not suspended: the health check is a light `system.client_version` call, answered as soon as the current command ends. During a long start the backend is suspended and works again the moment it answers. `/ready` and `rpc_backend_up` treat a backend that answered within the last minute as up. `proxy.system.*` methods work while the backend is down.

### Errors

Errors are returned as XML-RPC faults together with a matching `Status`, so clients show the reason:

| Status | Fault code | Reason |
|---|---|---|
| 200 | -32601 | Method blocked by read-only mode or the ACL |
| 400, 408, 413 | -32400, -32408, -32413 | Broken, stalled or too large request |
| 403, 404 | -32403, -32404 | Wrong IP, token or route; unknown backend |
| 502 | -32502 | rTorrent refused the connection, closed it or sent nothing |
| 503 | -32503 | Proxy or backend busy, backend suspended, proxy stopping |
| 504 | -32504 | rTorrent did not answer in time |

### Read-only backends

```sh
READ_ONLY_BACKENDS=movies,series
```

Read-only mode allows getters from `d.*`, `t.*`, `f.*`, `p.*`, `throttle.*`, `network.*` and similar groups, `download_list`, selected `system.*` methods and `proxy.system.*`. Setters and actions are blocked.

### RPC allow/deny ACL

Global ACL:

```sh
RPC_ALLOW_METHODS=d.*,t.*,f.*,p.*,download_list,system.listMethods,proxy.system.*
RPC_DENY_METHODS=
```

Rules ending with `*` work as prefix matches. Deny rules are checked before allow rules. `execute.*` does not match `execute` or `execute2`; use `execute*`.

Read-only mode and ACL rules also apply to calls inside `system.multicall` and to commands passed to `d.multicall2`, `load.*` and similar methods. With an allow list, list those commands too (`d.name`, `d.hash`, ...). When a rule is active, a request the proxy cannot inspect, such as JSON-RPC or invalid XML, is refused.

## Local system proxy methods

When enabled, these XML-RPC methods are handled by the proxy and are not forwarded to rTorrent:

```sh
SYSTEM_PROXY_ENABLED=true
SYSTEM_PROXY_DISK_PATHS=/,/home,/mnt
```

Methods:

| Method | Description |
|---|---|
| `proxy.system.info` | Load, CPU, memory, disk `/`, uptime |
| `proxy.system.load` | `/proc/loadavg` |
| `proxy.system.cpu` | Sampled total CPU usage |
| `proxy.system.mem` | `/proc/meminfo` |
| `proxy.system.disk` | Disk usage for allowed absolute path |
| `proxy.system.uptime` | `/proc/uptime` |

`proxy.system.disk` accepts an optional string parameter with the path. The path must be one of `SYSTEM_PROXY_DISK_PATHS` or a directory below it. `/` stands for the root filesystem only, so list other mounts separately.

## RPC debug log

```sh
DEBUG_RPC=true
RPC_LOG_PATH=/var/log/rtorrent-scgi-proxy/rpc.log
RPC_LOG_INCLUDE_PARAMS=false
RPC_LOG_REDACT_METHODS=system.*,execute.*,load.*,d.custom*
```

Example line:

```text
2026/07/08 12:10:00 remote="10.10.0.25:43122" backend="rt2" route="/proxy/<redacted>/rt2" method="d.multicall2" body_bytes=421 handled=upstream
```

Security defaults:

- token is redacted,
- request body is never logged,
- params are not logged unless explicitly enabled,
- params for `RPC_LOG_REDACT_METHODS` are redacted even when param logging is on,
- `RPC_LOG_PATH` must be absolute,
- log file mode is `0600`, directory mode is `0700`.

Logrotate example is included in `logrotate/rtorrent-scgi-proxy`.

## Control HTTP API

Control API runs on a separate HTTP port. It does not share the SCGI listen socket.

Example YAML:

```yaml
control_listen_addr: "127.0.0.1:5051"

health:
  enabled: true
  token_required: false

metrics:
  enabled: true
  token_required: false

api:
  enabled: true
  allow_net:
    - "127.0.0.1"
  token_required: false
  expose_backend_addresses: false
```

Equivalent `.env`:

```sh
CONTROL_LISTEN_ADDR=127.0.0.1:5051
HEALTHCHECK_ENABLED=true
HEALTHCHECK_TOKEN_REQUIRED=false
METRICS_ENABLED=true
METRICS_TOKEN_REQUIRED=false
CONTROL_API_ENABLED=true
CONTROL_API_ALLOW_NET=127.0.0.1
CONTROL_API_TOKEN_REQUIRED=false
CONTROL_API_EXPOSE_BACKEND_ADDRESSES=false
```

If `api.token_required: true`, pass the global token as a bearer token or query parameter:

```sh
curl -H "Authorization: Bearer change-me-long-random-token" http://127.0.0.1:5051/api/status
curl 'http://127.0.0.1:5051/api/status?token=change-me-long-random-token'
```

Useful endpoints:

| Endpoint | Purpose |
|---|---|
| `/health` | Process/config health |
| `/ready` | Asks every backend for its version; `503` when a configured one does not answer |
| `/metrics` | Prometheus text metrics |
| `/api/version` | Binary and Go runtime version |
| `/api/status` | Proxy status, counters and backend probes |
| `/api/config` | Sanitized effective config, no token value |
| `/api/backends` | Backend list, tokens redacted |
| `/api/backends/<name>` | One backend plus live probe |
| `/api/probe` | Live RPC probe for all backends |
| `/api/system` | CPU, RAM, load, uptime and disk summary |
| `/api/system/disk?path=/home` | Disk usage for an allowed path |

Probes call `system.client_version`, run in parallel and are cached for 5 seconds. A recent answer to normal traffic counts as a probe.

By default `/api/backends` does not expose SCGI addresses. Set:

```yaml
api:
  expose_backend_addresses: true
```

only on trusted hosts.

Metrics include:

```text
rpc_requests_total
rpc_errors_total
rpc_local_requests_total
rpc_backend_up{backend="rt1"}
rpc_backend_requests_total{backend="rt1"}
rpc_backend_errors_total{backend="rt1"}
rpc_rejected_total
rpc_backend_suspended{backend="rt1"}
rpc_backend_inflight{backend="rt1"}
rpc_backend_timeouts_total{backend="rt1"}
rpc_backend_client_aborts_total{backend="rt1"}
rpc_backend_fast_failures_total{backend="rt1"}
rpc_backend_duration_seconds_sum{backend="rt1"}
rpc_backend_duration_seconds_count{backend="rt1"}
```

## Access log

Access log can log both SCGI proxy requests and control API calls. It is separate from RPC debug logging, but can use the same file if desired.

```yaml
access_log:
  enabled: true
  path: "/var/log/rtorrent-scgi-proxy/access.log"
  include_health: true
  include_metrics: false
```

Equivalent `.env`:

```sh
ACCESS_LOG_ENABLED=true
ACCESS_LOG_PATH=/var/log/rtorrent-scgi-proxy/access.log
ACCESS_LOG_INCLUDE_HEALTH=true
ACCESS_LOG_INCLUDE_METRICS=false
```

Example lines:

```text
type="control" remote="127.0.0.1:53120" method="GET" path="/api/status" status=200 duration_ms=1 response_bytes=820
type="rpc" remote="127.0.0.1:53130" method="SCGI" path="/proxy/<redacted>/rt1" status=200 duration_ms=14 backend="rt1" rpc_method="d.multicall2" handled="upstream" request_bytes=421
type="rpc" remote="127.0.0.1:53131" method="SCGI" path="/proxy/<redacted>/rt1" status=200 duration_ms=1 backend="rt1" rpc_method="proxy.system.disk" handled="local" request_bytes=160
```

Logrotate config is installed as `/etc/logrotate.d/rtorrent-scgi-proxy` and ignores empty logs with `notifempty`.

## Binary flags

```sh
rtorrent-scgi-proxy -h
rtorrent-scgi-proxy --help
rtorrent-scgi-proxy -v
rtorrent-scgi-proxy --version
rtorrent-scgi-proxy --check-config
rtorrent-scgi-proxy --config /etc/rtorrent-scgi-proxy/config.yaml
rtorrent-scgi-proxy --env-file /etc/rtorrent-scgi-proxy.env
```

`-h`, `-v`, and `--check-config` do not start the proxy server.


## Startup diagnostics

At service start the proxy writes a one-time diagnostic block to journald. It includes config source, listeners, timeout values, limits, system proxy/debug settings and an RPC probe of each backend. Tokens are never printed.

Example:

```text
startup timeouts scgi_connect=5s scgi_read=15s scgi_write=30s
startup backend name=rt1 network=tcp address=127.0.0.1:5000 uri=/RPC2 read_only=false token=global probe=rpc probe_time=1ms status=ok
startup backend name=rt2 network=tcp address=127.0.0.1:5001 uri=/RPC2 read_only=false token=global probe=rpc probe_time=5s status=error error="dial tcp 127.0.0.1:5001: i/o timeout"
```

YAML:

```yaml
startup_diagnostics: true
```

.env:

```sh
STARTUP_DIAGNOSTICS=true
```

Disable it with `startup_diagnostics: false` or `STARTUP_DIAGNOSTICS=false`.

## Build and dist

```sh
go test ./...
./scripts/build.sh
VERSION=1.4.1 ./scripts/build-dist.sh
```

`build-dist.sh` writes versioned binaries to `dist/` and updates the `rtorrent-scgi-proxy-linux-amd64` symlink.

## Install

Default install uses YAML config. `.env` is installed only as an optional example.

```sh
sudo ./scripts/install.sh
sudo -u rtproxy /usr/local/bin/rtorrent-scgi-proxy --check-config --config /etc/rtorrent-scgi-proxy/config.yaml
sudo systemctl enable --now rtorrent-scgi-proxy
```

The installer creates:

- `/etc/rtorrent-scgi-proxy/config.yaml` as the active config,
- `/etc/rtorrent-scgi-proxy/rtorrent-scgi-proxy.env.example` as an optional `.env` example,
- `/etc/systemd/system/rtorrent-scgi-proxy.service` using `--config /etc/rtorrent-scgi-proxy/config.yaml`,
- `/var/log/rtorrent-scgi-proxy`,
- `/etc/logrotate.d/rtorrent-scgi-proxy`.

The service runs as `rtproxy`. Config permissions are `0640 root:rtproxy`, so the service can read YAML without exposing the token to other users. The log directory is writable only by `rtproxy`.

Useful checks:

```sh
systemctl status rtorrent-scgi-proxy
journalctl -u rtorrent-scgi-proxy -e
sudo -u rtproxy /usr/local/bin/rtorrent-scgi-proxy --check-config --config /etc/rtorrent-scgi-proxy/config.yaml
```

To use `.env` instead of YAML, copy the example and override the systemd command:

```sh
sudo cp /etc/rtorrent-scgi-proxy/rtorrent-scgi-proxy.env.example /etc/rtorrent-scgi-proxy.env
sudo systemctl edit rtorrent-scgi-proxy
```

Drop-in example:

```ini
[Service]
ExecStartPre=
ExecStart=
ExecStartPre=/usr/local/bin/rtorrent-scgi-proxy --check-config --env-file /etc/rtorrent-scgi-proxy.env
ExecStart=/usr/local/bin/rtorrent-scgi-proxy --env-file /etc/rtorrent-scgi-proxy.env
```

## Graceful shutdown

On `SIGTERM` or `Ctrl+C`, the proxy stops accepting new connections, lets active requests finish for up to `SHUTDOWN_TIMEOUT`, shuts down the control API, and exits.
