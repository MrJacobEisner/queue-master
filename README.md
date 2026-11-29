[![](https://images.microbadger.com/badges/image/weaveworksdemos/queue-master.svg)](http://microbadger.com/images/weaveworksdemos/queue-master "Get your own image badge on microbadger.com")

# queue-master

A microservices-demo (Sock Shop) service that consumes shipping tasks from
RabbitMQ. It is written in Rust ([axum](https://github.com/tokio-rs/axum) +
[amqprs](https://github.com/gftea/amqprs)) and is a drop-in replacement for the
original Java/Spring Boot `weaveworksdemos/queue-master` image.

## Behaviour

- Connects to RabbitMQ as `guest`/`guest` and declares the same topology as the
  Java service: non-durable queue `shipping-task`, durable topic exchange
  `shipping-task-exchange`, binding with routing key `shipping-task`.
- Consumes `Shipment` JSON messages (`{"id": "...", "name": "..."}`, published by
  the [shipping](https://github.com/microservices-demo/shipping) service),
  prints `Received shipment task: <name>` and acks them (prefetch 1). Messages
  that are not valid JSON are rejected without requeue. Reconnects every 5s if
  RabbitMQ is unavailable.

## HTTP API

| Route | Description |
|-------|-------------|
| `GET /health` | `{"health":[{"service":"queue-master","status":"OK","date":"..."},{"service":"queue-master-rabbitmq","status":"OK"\|"err","date":"..."}]}` |
| `GET /metrics` | Actuator-style JSON metrics (`counter.status.<code>.<path>`, `gauge.response.<path>`, uptime, ...) |
| `GET /prometheus` | Prometheus text format (`counter_status_200_health`, `gauge_response_health`, ...) |
| `GET /info` | `{}` |

Unknown paths return a Spring-style JSON 404; wrong methods return 405 with `Allow: GET`.

## Configuration

| Argument | Environment | Default |
|----------|-------------|---------|
| `--port=<n>` | `PORT` | `8080` (the image passes `--port=80`) |
| `--spring.rabbitmq.host=<host>` | `SPRING_RABBITMQ_HOST` / `RABBITMQ_HOST` | `rabbitmq` |
| `--spring.rabbitmq.port=<n>` | `SPRING_RABBITMQ_PORT` / `RABBITMQ_PORT` | `5672` |
| `--spring.rabbitmq.username=<u>` | `SPRING_RABBITMQ_USERNAME` / `RABBITMQ_USERNAME` | `guest` |
| `--spring.rabbitmq.password=<p>` | `SPRING_RABBITMQ_PASSWORD` / `RABBITMQ_PASSWORD` | `guest` |

Log level is controlled with `RUST_LOG` (default `info`).

# Build

```
cargo build --release
docker build -t weaveworksdemos/queue-master .
```

or `GROUP=weaveworksdemos COMMIT=test ./scripts/build.sh`.

# Test

```
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The RabbitMQ integration test (`tests/amqp.rs`) runs when `AMQP_TEST_HOST` (and optionally `AMQP_TEST_PORT`) is set:

```
docker run -d --rm -p 5672:5672 rabbitmq:3.6.8
AMQP_TEST_HOST=127.0.0.1 cargo test
```

# Push

`GROUP=weaveworksdemos COMMIT=test ./scripts/push.sh`
