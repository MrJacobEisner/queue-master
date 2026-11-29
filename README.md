# queue-master

A [Sock Shop](https://github.com/microservices-demo/microservices-demo)
microservice that consumes shipping tasks from RabbitMQ and can spawn a Docker
container per task to simulate the shipping process.

This is a Rust rewrite of the original Java/Spring Boot service, built with
tokio, lapin, axum, bollard and prometheus. It is a drop-in replacement: same
queue/exchange declarations, same message format, same HTTP endpoints and
port, same image paths.

## Behaviour

* **Consumes** the `shipping-task` queue on RabbitMQ (default `rabbitmq:5672`,
  `guest`/`guest`).
* **Declares** the same topology the Java services declare (so start order
  does not matter):
  * queue `shipping-task`: durable=false, exclusive=false, auto-delete=false
  * topic exchange `shipping-task-exchange`: durable=true, auto-delete=false
  * binding `shipping-task-exchange` -> `shipping-task`, routing key `shipping-task`
* **Message format**: what Spring AMQP's `Jackson2JsonMessageConverter` produces
  in the shipping service. The body is `{"id":"...","name":"..."}`, with
  `content_type=application/json` and the header
  `__TypeId__=works.weave.socks.shipping.entities.Shipment`. The header is
  optional, and unknown JSON fields are ignored.
* **Handling** (like the Java `ShippingTaskHandler`): it logs
  `Received shipment task: <name>`, optionally spawns a worker, then acks.
  One consumer runs with prefetch 1. Messages that are not a valid Shipment
  are rejected without requeue, like Spring's fatal
  `MessageConversionException`, so they cannot loop forever.
* **Worker spawning** (like the Java `DockerSpawner`), when
  `SPAWN_WORKERS=true`:
  1. Pull `weaveworksdemos/worker:latest` once.
  2. Create a container with network `weavedemo_backoffice` and command
     `ping rabbitmq`, then start it.
  3. After 40 s, stop and remove it.
  4. At most 50 workers run at once. Spawns over that limit wait for a free
     slot.

  It goes through the Docker Engine API on `/var/run/docker.sock`. Spawning
  runs in the background and never delays or blocks the ack. If the socket
  is missing, the daemon is unreachable or the image cannot be pulled or
  created, the service logs a **warning** and keeps consuming. On
  SIGTERM/SIGINT, workers that are still running are force-removed. Workers
  carry the labels `works.weave.socks.queue-master.worker=true` and
  `works.weave.socks.queue-master.shipment-id=<id>`.
* **Resilience**: if RabbitMQ is down at startup or the connection drops, the
  consumer reconnects with exponential backoff (1 s doubling to 30 s) and
  redeclares the topology. The HTTP server stays up the whole time.

## HTTP endpoints (port 80)

| Path          | Description |
|---------------|-------------|
| `GET /health` | Always `200`. `{"health":[{"service":"queue-master","status":"OK","date":"2026-11-29T00:33:20.060Z"},{"service":"queue-master-rabbitmq","status":"OK"\|"err","date":"..."}]}` |
| `GET /prometheus` | Prometheus text format. This is the path the Sock Shop Prometheus config scrapes for queue-master. |
| `GET /metrics` | Same content as `/prometheus`. |

Metrics:

| Metric | Type | Notes |
|--------|------|-------|
| `request_duration_seconds{service,method,route,status_code}` | histogram | Sock Shop convention |
| `queue_master_messages_received_total` | counter | deliveries from `shipping-task` |
| `queue_master_shipments_processed_total` | counter | decoded and acked |
| `queue_master_messages_rejected_total{reason}` | counter | rejected without requeue |
| `queue_master_workers_spawned_total` | counter | worker containers started |
| `queue_master_worker_spawn_failures_total{stage}` | counter | `stage` is `docker`, `create` or `start` |
| `queue_master_workers_running` | gauge | |
| `queue_master_rabbitmq_connected` | gauge | 1 while connected |
| `queue_master_rabbitmq_connections_total` | counter | successful (re)connections |
| `queue_master_rabbitmq_connection_failures_total` | counter | failed attempts and dropped connections |
| `process_*` | various | CPU, memory and file descriptors |

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `80` | HTTP port |
| `RABBITMQ_HOST` | `rabbitmq` | Broker host; `host:port` is accepted. `SPRING_RABBITMQ_HOST` is used as a fallback. |
| `RABBITMQ_PORT` | `5672` | Overrides any port given in `RABBITMQ_HOST` |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | `guest` / `guest` | Credentials |
| `RABBITMQ_VHOST` | `/` | Virtual host |
| `RABBITMQ_URL` | unset | Full `amqp://` URI; overrides the settings above |
| `RABBITMQ_PREFETCH` | `1` | basic.qos prefetch |
| `RABBITMQ_CONNECT_TIMEOUT_MS` | `5000` | Connection timeout |
| `RABBITMQ_HEARTBEAT_SECS` | `30` | AMQP heartbeat |
| `RABBITMQ_RETRY_INITIAL_MS` / `RABBITMQ_RETRY_MAX_MS` | `1000` / `30000` | Reconnect backoff |
| `SPAWN_WORKERS` | `false` | Spawn a worker container per shipment. The Java service had this call commented out, so it is off by default. |
| `WORKER_IMAGE` | `weaveworksdemos/worker:latest` | Worker image |
| `WORKER_NETWORK` | `weavedemo_backoffice` | Network mode for workers. Set it to empty for Docker's default bridge. For docker-compose, use the stack's network, e.g. `dockercompose_default`. |
| `WORKER_CMD` | `ping rabbitmq` | Worker command, split on whitespace |
| `WORKER_POOL_SIZE` | `50` | Maximum number of concurrent workers |
| `WORKER_LIFETIME_SECONDS` | `40` | Time before a worker is stopped and removed |
| `WORKER_PULL` | `true` | Pull the image before the first spawn. If the pull fails, a local copy is used and the pull is retried after 60 s. |
| `WORKER_NAME_PREFIX` | unset | Optional container name prefix. By default Docker picks the names, as in Java. |
| `DOCKER_HOST` | `unix:///var/run/docker.sock` | Docker endpoint |
| `RUST_LOG` | `info` | Log filter. `queue_master=debug` also logs every delivery's properties and body. |

## Running

```sh
docker run -d --name queue-master --network <sockshop-net> \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -e SPAWN_WORKERS=true -e WORKER_NETWORK=<sockshop-net> \
  weaveworksdemos/queue-master
```

The image runs as **root**, as the Java image did. This lets it bind port
80 and, with `SPAWN_WORKERS=true`, use the bind-mounted Docker socket, which
is `root:docker`, mode 660. It works under the stock docker-compose
hardening (`cap_drop: all`, `cap_add: NET_BIND_SERVICE`, `read_only: true`).
To run unprivileged, use `--user 10001:<gid of docker.sock>` with
`-e PORT=8080`, or keep port 80 by adding `NET_BIND_SERVICE` with an
unprivileged-port sysctl. Without the socket, or with `SPAWN_WORKERS=false`,
no Docker access is needed. Mounting the Docker socket gives the container
root-equivalent access to the host. Only do it when you want worker spawning.

## Build

```sh
# Image(s) for every directory under docker/ (context = repo root)
GROUP=weaveworksdemos COMMIT=test ./scripts/build.sh
# or directly
docker build -t weaveworksdemos/queue-master -f docker/queue-master/Dockerfile .
```

Both `Dockerfile` and `docker/queue-master/Dockerfile` are multi-stage
builds, from `rust:1.91-slim-bookworm` to `debian:bookworm-slim`. Behind a
TLS-intercepting proxy, add
`--build-arg HTTPS_PROXY=... --secret id=ca,src=/path/to/ca.crt`. The
secret is optional and only used when present.

## Test

```sh
cargo fmt --check && cargo clippy --all-targets -- -D warnings
cargo test                                   # unit + broker-less integration tests

# integration tests against a real broker and Docker daemon
docker run -d --name qm-test-rabbit -p 127.0.0.1:18472:5672 rabbitmq:3.6.8
QM_IT_AMQP_URL='amqp://guest:guest@127.0.0.1:18472/%2f' \
QM_IT_DOCKER_IMAGE=rabbitmq:3.6.8 cargo test
docker rm -f qm-test-rabbit
```

`docs/verification.md` records an end-to-end run against the Java
`weaveworksdemos/shipping:0.4.8` publisher.

## Push

`GROUP=weaveworksdemos COMMIT=test ./scripts/push.sh`
