# queue-master (Rust)

Sock Shop service that consumes shipping tasks from RabbitMQ. This is a
drop-in replacement for the original Java/Spring Boot implementation.

## Behavior

- Consumes the `shipping-task` queue (topic exchange `shipping-task-exchange`,
  routing key `shipping-task`)
- Deserializes Jackson-compatible `Shipment` JSON: `{ "id", "name" }`
  (optional `@class` field is tolerated)
- Logs each shipment and acknowledges the message (Docker worker spawn remains
  stubbed, same as the Java service)
- `GET /health` → `{ "health": [ { "serviceName", "status", "time" }, ... ] }`
  including `queue-master` and `queue-master-rabbitmq`
- `GET /prometheus` and `GET /metrics` — Prometheus text exposition

## Configuration

| Setting | Flag / env | Default |
|---------|------------|---------|
| HTTP port | `--port=N`, `PORT` / `port` | `8080` (Docker image uses `80`) |
| RabbitMQ host | `--spring.rabbitmq.host=H`, `SPRING_RABBITMQ_HOST` | `rabbitmq` |
| RabbitMQ credentials | `SPRING_RABBITMQ_USERNAME` / `PASSWORD` | `guest` / `guest` |

## Build

```bash
cargo build --release
```

Docker (multi-stage, listens on port 80):

```bash
docker build -t queue-master:rust .
docker run --rm -p 8080:80 --network sockshop \
  -e SPRING_RABBITMQ_HOST=rabbitmq \
  queue-master:rust
```

## Test

Unit tests:

```bash
cargo test
```

Functional consume proof (real RabbitMQ + real Shipment messages):

```bash
# Start RabbitMQ, then run the service, then:
RABBITMQ_HOST=127.0.0.1 QUEUE_MASTER_URL=http://127.0.0.1:8080 \
  ./scripts/verify-consume.sh
```

Logs are written to `/opt/cursor/artifacts/queue-master-consume-test.txt` when
available.

## Local run (without Docker)

```bash
SPRING_RABBITMQ_HOST=127.0.0.1 cargo run -- --port=8080
```
