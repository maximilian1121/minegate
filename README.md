# Minegate

Minegate is a Minecraft Java Edition TCP router with UDP forwarding. It forwards connections for
`<subdomain>.<root_domain>` to the configured backend servers and provides an
HTTP API for managing routes and monitoring traffic.

## Run locally

With Rust 1.88 or later:

```sh
cp config.example.yaml config.yaml
cargo run --locked --release
```

Minegate reads `config.yaml` from the working directory. Set `MINEGATE_CONFIG`
to use another path. It creates a default config if the file is missing and
migrates legacy route-level `host` and `port` entries on startup. Changes
through the API are saved to the same file. The config directory must be
writable so Minegate can replace the file atomically.

Minecraft traffic listens on port 25565 and the API on port 8000 by default.
Set the listen hosts and ports in the YAML file.

## Run with Docker Compose

```sh
mkdir -p config
cp config.example.yaml config/config.yaml
docker compose up --build -d
```

When upgrading an existing Compose deployment, move your existing
`config.yaml` into `config/config.yaml` in place of copying the example.
Compose mounts the directory so Minegate can replace the config file when it
saves changes.

## Simple Voice Chat and other UDP services

A route can contain TCP backends, UDP backends, or both. Minecraft selects
among TCP backends by subdomain and load balancing strategy. Each UDP listener
forwards to one backend by address and port. Give each voice server a distinct
public UDP port because datagrams carry no Minecraft hostname.

Create a mixed route with the same fields used in `config.yaml` under `routes`.

```sh
curl http://127.0.0.1:8000/route -H 'Content-Type: application/json' -d '{
  "subdomain": "play",
  "backends": [
    {"protocol": "tcp", "host": "192.168.1.100", "port": 25565},
    {"protocol": "udp", "host": "192.168.1.100", "port": 24454,
     "listen_host": "0.0.0.0", "listen_port": 24454}
  ]
}'
```

On the Minecraft server, set `port=24454` and
`voice_host=play.mc.example.net:24454` in the
[Simple Voice Chat server configuration](https://dev.modrepo.de/minecraft/voicechat/wiki/server_config).
Use your Minegate hostname and public UDP port for `voice_host`. Open that UDP
port on Minegate. In Compose, add or uncomment `"24454:24454/udp"` under
`ports`. Minegate must be able to reach the configured backend UDP port.

`protocol` defaults to `tcp`. UDP defaults to listening on `0.0.0.0` at the
backend port, with `max_sessions` of 256 and `idle_timeout_seconds` of 60.
Changing a relay resets its sessions. Unchanged listeners keep their sessions.

Use `POST /route/play/backend` to add a single backend or `PUT /route/play`
with the complete `backends` array to replace it. When TCP and UDP share an
endpoint, specify the protocol on deletion.

```sh
curl -X DELETE 'http://127.0.0.1:8000/route/play/backend/192.168.1.100:24454?protocol=udp'
```

Route responses, `/health` and `/ws/status` report `running` and
`active_sessions` on each UDP backend. Relay status describes the local
listener. Online and offline counts cover TCP probes only.

The separate `/udp/routes` API has been removed. On startup, legacy
`udp_routes` entries migrate to the matching subdomain by name or create
a UDP-only route. Unnamed entries receive names such as `udp-24454`.

## Dashboard and logs

Open `http://127.0.0.1:8000/` on the management listener to monitor traffic,
edit routes and filter the activity log. The dashboard is embedded in the
binary. No frontend build or external assets are needed.

`GET /events` is a continuous Server-Sent Events stream. Default messages carry
health snapshots about every 500 ms. TCP probes refresh separately on a five-second cache. Named `logs` events arrive on connection and when the buffer changes. They contain the
latest 100 operational records, newest first. Log timestamps are Unix
milliseconds. The log buffer resets on restart. Traffic charts cover TCP
tunnels and start collecting when the page opens. UDP activity is measured
in sessions. Disable response buffering when proxying this stream.

Server logs go to stdout. Capture stdout for persistent history. The default
level is INFO. Set `RUST_LOG=minegate=debug` for connection diagnostics,
which can include client addresses in stdout. Debug entries are excluded
from the dashboard.

## Security

Keep port 8000 private. Minegate's management API accepts route changes
without credentials and allows cross-origin browser access. Anyone who can
reach the API can view backend details or direct Minegate to open connections
to other hosts it can reach.

For a local management API, set `api_listen_host: 127.0.0.1`. With Compose, bind
the published port to the host loopback interface using `"127.0.0.1:8000:8000"`
in place of `"8000:8000"`. For remote management, put the API behind an
authenticated TLS reverse proxy or a private network.

Expose UDP listeners only for services intended to receive public traffic.
The relay limits sessions and forwards to fixed backends. Application
authentication and protection against unwanted UDP traffic belong at the
backend and network boundary.

## Routing and API

Routes support `round_robin`, `least_connections`, `least_ping`,
`weighted_random`, and `random`. Backend health and latency are measured with
TCP connection attempts. The `priority` field is persisted and reported for
compatibility.

Route create and update requests accept either
`"load_balance": "least_connections"` or
`"load_balance": {"strategy": "least_connections"}`.

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/route/{subdomain}` | Read a route and its backend status |
| POST | `/route` | Create a route |
| PUT | `/route/{subdomain}` | Update a route's backends or balancing strategy |
| DELETE | `/route/{subdomain}` | Delete a route |
| POST | `/route/{subdomain}/backend` | Add a backend |
| DELETE | `/route/{subdomain}/backend/{host}:{port}` | Remove a backend |
| GET | `/routes` | Stream route records as server-sent events |
| GET | `/routes?format=json` | List all routes as a JSON array |
| GET | `/` | Open the management dashboard |
| GET | `/events` | Stream health and activity logs over SSE |
| GET | `/health` | Read service, backend, and throughput metrics |
| WebSocket | `/ws/status` | Stream service metrics every 500 ms |

Interactive API documentation is served at `/docs` and `/redoc`, with the
OpenAPI document at `/openapi.json`. Process CPU times, thread count, and open
file descriptor count are available on Linux.
