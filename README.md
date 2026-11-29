# Sock Shop queue-master (Rust)

Drop-in replacement for the Java queue-master: consumes JSON Shipment messages
from RabbitMQ, logs `Received shipment task: <name>`, then acknowledges them.
No Docker socket, worker container spawning, database, or Java runtime is needed.

## Build and run

```sh
cargo test --locked -j2
cargo fmt --check
cargo clippy --locked --all-targets -j2 -- -D warnings
docker build -t sockshop/queue-master:rust .
docker run --rm --name queue-master --network sockshop_default \
  --cap-drop ALL --cap-add NET_BIND_SERVICE --read-only --tmpfs /tmp \
  -p 18401:80 sockshop/queue-master:rust
```

The root Dockerfile is the supported build entry point (repository-root context).
The image runs as UID/GID 10001 with a file capability for port 80.

| Configuration | Default | Description |
| --- | --- | --- |
| `PORT` | `80` | HTTP listen port; `--port=N` overrides it |
| `RABBITMQ_HOST` | `rabbitmq` | Broker hostname |
| `SPRING_RABBITMQ_HOST` | unset | Java-compatible alias, takes precedence |
| `RABBITMQ_PORT` | `5672` | Broker port |
| `RABBITMQ_USERNAME` | `guest` | Broker username |
| `RABBITMQ_PASSWORD` | `guest` | Broker password; supply through secrets |
| `RABBITMQ_VHOST` | `/` | Broker virtual host |

`--spring.rabbitmq.host=HOST` is also supported. Unknown command arguments fail
explicitly. Consumer connection failures are logged and retried every five
seconds; HTTP remains available. SIGTERM/SIGINT gracefully stop HTTP and drop
the AMQP connection, allowing RabbitMQ to redeliver any unacknowledged message.

## HTTP and messaging contract

- `GET /health`: HTTP 200 JSON with `health` array containing `queue-master`
  and `queue-master-rabbitmq`, statuses `OK` / `err`, millisecond UTC dates.
  Broker status reflects the active consumer connection, not a new connection
  on every probe. A lost connection becomes `err` when detected by AMQP.
- `GET /prometheus`: Prometheus 0.0.4 text. Exposes connection status,
  acknowledged/rejected message totals and the legacy health request counter.
- `GET /metrics`: JSON metrics, matching the original Actuator content type.
  JVM-only statistics are intentionally replaced by real queue-master metrics.
- HEAD, OPTIONS, unsupported-method (405), and unknown-route (404) responses
  preserve the observed Java health/error contract. Spring's unrelated JVM
  Actuator administration endpoints are not implemented.

Queue `shipping-task` is **non-durable**, non-exclusive, and not auto-delete,
matching Java. Durable topic exchange `shipping-task-exchange` is bound using
routing key `shipping-task`. Both publishing directly to the queue via the
default exchange (shipping's actual behavior) and publishing via the topic
exchange work. Messages are acknowledged individually after handling, with
prefetch 1 (Java default). Java's `__TypeId__` header
`works.weave.socks.shipping.entities.Shipment` is accepted without dynamic class
loading; Rust messages with or without the header work too. Persistent messages
are supported but do not make this intentionally non-durable queue durable.

Shipment fields `id` and `name` are nullable strings; absent fields get Java's
UUID / empty-name defaults. Unknown fields are ignored. Invalid/non-object JSON
is rejected without requeue (no poison-message loop). Non-string scalar
coercion, Java class-loading behavior for arbitrary type headers, and obsolete
Docker spawning are intentionally not reproduced.

## Integration tests and measurements

The normal suite uses no external services. To enable the real AMQP test, point
it at a **dedicated test broker with no other shipping-task consumers**:

```sh
TEST_RABBITMQ=1 RABBITMQ_HOST=127.0.0.1 RABBITMQ_PORT=18402 \
  cargo test --locked -j2 -- --nocapture
```

See [migration evidence](docs/rust-migration/README.md) for live Java/Rust HTTP
diffs, tests with both real shipping implementations, load test methodology,
memory measurements, and raw results. `scripts/benchmark.py` requires Python 3
and a dedicated RabbitMQ management endpoint; never target the production broker.
