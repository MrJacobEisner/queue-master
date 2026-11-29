# queue-master (Rust)

Sock Shop queue-master, ported from Java/Spring Boot to Rust. It consumes
`Shipment` tasks from the RabbitMQ `shipping-task` queue (published by the
shipping service) and optionally spawns a short-lived worker container per
shipment through the Docker Engine API.

## Behavior

- Declares the same topology as the Java service: topic exchange
  `shipping-task-exchange` (durable), queue `shipping-task` (non-durable),
  bound with routing key `shipping-task`. Messages also arrive via the default
  exchange with routing key `shipping-task` (what Java shipping actually
  does).
- Decodes the Spring `Jackson2JsonMessageConverter` JSON body
  (`{"id": "...", "name": "..."}`). The `__TypeId__` header and content type
  are tolerated, not required. Malformed messages are logged and rejected
  without requeue (matches Spring AMQP's default fatal handling of conversion
  errors); valid messages are acked. Reconnects and redeclares the topology
  when the broker goes away.
- Per decoded shipment, spawns a worker container (default image
  `weaveworksdemos/worker:latest`, command `ping rabbitmq`, network
  `weavedemo_backoffice`) that is stopped and removed after 40 seconds —
  same as the Java `DockerSpawner` (which the Java image ships with the
  spawn calls commented out; here spawning is *on* when the Docker socket is
  reachable, configurable via env). If the socket is missing or spawning
  fails, a warning is logged and the message is still acked.
- HTTP endpoints compatible with the Java service (port 80):
  - `GET /health` — `{"health":[{"service":"queue-master","status":"OK","date":...},{"service":"queue-master-rabbitmq","status":"OK|err","date":...}]}`
  - `GET /prometheus` — text format 0.0.4, including Spring-style
    `counter.status.*` / `gauge.response.*` request metrics
  - `GET /metrics` — Spring Boot 1.x style flat JSON
  - `GET /info` — `{}`
  - Spring-style JSON error bodies for 404/405

## Configuration (env)

| Variable | Default | Notes |
| --- | --- | --- |
| `PORT` | `80` | HTTP listen port |
| `RABBITMQ_HOST` | `rabbitmq` | `SPRING_RABBITMQ_HOST` also accepted |
| `RABBITMQ_PORT` | `5672` | |
| `RABBITMQ_USERNAME` / `RABBITMQ_PASSWORD` | `guest` / `guest` | |
| `RABBITMQ_VHOST` | `/` | |
| `RABBITMQ_PREFETCH` | `20` | consumer prefetch |
| `RABBITMQ_RETRY_INTERVAL_MS` | `5000` | reconnect backoff |
| `RABBITMQ_CONNECT_TIMEOUT_MS` | `5000` | matches Java `setConnectionTimeout(5000)` |
| `SPAWN_WORKERS` | `auto` | `auto` (spawn if the socket is reachable), `true`, `false` |
| `DOCKER_SOCKET` | `/var/run/docker.sock` | |
| `WORKER_IMAGE` | `weaveworksdemos/worker:latest` | |
| `WORKER_NETWORK` | `weavedemo_backoffice` | falls back to the Docker default network if missing |
| `WORKER_COMMAND` | `ping rabbitmq` | |
| `WORKER_LIFETIME_SECONDS` | `40` | stop+remove delay after start |
| `WORKER_POOL_SIZE` | `50` | max concurrent workers (Java poolSize) |
| `WORKER_MAX_PENDING` | `1000` | backpressure cap on queued spawn requests |
| `WORKER_PULL_IMAGE` | `true` | pull the worker image at startup (async) |
| `RUST_LOG` | `info` | tracing filter |

## Docker socket permissions

The image runs as non-root user `10001:10001` (same uid/gid as the original
image's `myuser`; note the released Java 0.3.1 image actually ran as root).
`/var/run/docker.sock` is owned by `root:docker` (mode 0660), so when the
socket is mounted the container must additionally run with
`--group-add <docker-gid>` (e.g. `--group-add 104`), otherwise spawn attempts
fail with permission denied (logged, messages are still acked).

## Build / test

```sh
cargo test            # unit + handler/http tests; broker test runs only when
                      # QM_TEST_AMQP_URL is set (e.g. amqp://guest:guest@localhost:5672/%2f)
./scripts/build.sh    # docker image sockshop-rs/queue-master:dev
```

The image (`rust:1-bookworm` build stage, `debian:bookworm-slim` runtime)
runs as a non-root user with `cap_net_bind_service` set on the binary, so it
works with `read_only: true`, `cap_drop: all`, `cap_add: NET_BIND_SERVICE`
(as in the Sock Shop compose file).

See `docs/migration/` for the Java-compatibility and performance evidence.
