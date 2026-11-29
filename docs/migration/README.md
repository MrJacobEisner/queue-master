# queue-master: Java → Rust migration evidence

All checks run against `weaveworksdemos/shipping:0.4.8`,
`weaveworksdemos/queue-master:0.3.1` and `rabbitmq:3.6.8` (same tags as the
Sock Shop baseline). The Rust service under test ran as
`sockshop-rs/queue-master:dev` with `--read-only --cap-drop all --cap-add
NET_BIND_SERVICE` on its own network with its own broker (baseline stack
untouched).

## Tests

`cargo test`: 30 tests, all passing (`QM_TEST_AMQP_URL` pointed at the test
broker so the broker-backed integration test also ran):

- 16 unit (config parsing/defaults matching the Java values, Shipment
  decoding incl. malformed input, metric rendering, route keys, AMQP header
  reading)
- 7 handler tests against the **captured real Java message** (fixture
  `tests/fixtures/java-shipping-0.4.8-shipment.body` + recorded AMQP
  properties): decode, ack + spawn request, tolerance for missing/foreign
  `__TypeId__` and content type, reject-without-requeue for 6 kinds of
  malformed bodies
- 6 HTTP tests: `/health` (exact Java shape incl. key order and
  `yyyy-MM-dd'T'HH:mm:ss.SSSZ` dates), `/prometheus`, `/metrics`, `/info`,
  404 and 405 Spring-style error bodies
- 1 broker integration test (`tests/rabbit_integration.rs`): consumes real
  Java-property messages via both the default exchange and
  `shipping-task-exchange`, rejects malformed ones, queue empty afterwards

`cargo clippy --all-targets -- -D warnings`: clean. `cargo fmt --check`: clean.

## Wire compatibility (captured from the Java shipping service)

POSTing a real order's shipment (id `9368b5cc-…`, name `57a98d98e4b00679b4a830b2`
from baseline `orders-db`) to Java shipping `POST /shipping` produced a
message with: default exchange, routing key `shipping-task`,
`content_type: application/json`, `content_encoding: UTF-8`,
`delivery_mode: 2`, `priority: 0`, header
`__TypeId__: works.weave.socks.shipping.entities.Shipment`, body
`{"id":"...","name":"..."}`. Recorded in
`tests/fixtures/java-shipping-0.4.8-shipment.properties.json`.

End-to-end, 4 real baseline-order shipments POSTed to the Java shipping
container were all consumed by the Rust service (queue depth back to 0,
`Received shipment task: ...` logs, `counter.shipments.received: 4`).
Two malformed messages were rejected without requeue (consumer unaffected),
and a headerless JSON message was still accepted.

RabbitMQ admin view of Rust-declared topology matches the Java one:
queue `shipping-task` (non-durable), exchange `shipping-task-exchange`
(topic, durable), binding key `shipping-task`.

Reconnect: stopping the broker flips `/health` `queue-master-rabbitmq` to
`err` with WARN logs; after broker restart the service reconnects,
redeclares the topology and resumes consuming (`/health` back to `OK`).

## Worker spawning (DockerSpawner port)

With the socket mounted (`--group-add 104` for the non-root user) and
`WORKER_NETWORK=qm-rs-net`, one POSTed shipment produced:

```
INFO Spawning new container shipment_id=spawn-test-1
INFO Spawned container with id: 8cbcc2199d3d... on network: qm-rs-net
```

The `weaveworksdemos/worker:latest` container (image exists on Docker Hub,
pulled fine; 2016 Go binary, ~199 MB) started on the right network, logged
`Connecting to rabbitmq at rabbitmq/`, and was stopped and removed after 40 s
(`Removed Container:8cbcc2199d3d...`). `counter.workers.spawned: 1`,
`gauge.workers.running` tracked 1 → 0. On `docker stop` of the service, a
live worker was force-removed during graceful shutdown. Without the socket
the service logs a warning, disables spawning and still acks messages
(Java behaves the same way: its spawn attempts fail with logged exceptions
while messages are acked).

Note: the Java `ShippingTaskHandler` ships with the `docker.init()` /
`docker.spawn()` calls commented out, so the released Java image never
actually spawns workers; the spawner was ported from the (disabled)
`DockerSpawner` code and is gated by `SPAWN_WORKERS=auto|true|false`.

## Throughput: 10,000 messages, spawning disabled (no socket)

Same broker, same pre-loaded queue (10,000 persistent Java-property
messages), consumer started after publishing; drain measured broker-side
(ready-count 10000 → 0).

| Consumer | Drain time | Msgs/s | Memory during/after drain | CPU |
| --- | --- | --- | --- | --- |
| Java `weaveworksdemos/queue-master:0.3.1` | 4.827 s | ~2,071 | 639 MiB (still growing) | 115–177 % |
| Rust `sockshop-rs/queue-master:dev` (run 1) | 1.375 s | ~7,275 | 1.5 MiB | <100 % |
| Rust `sockshop-rs/queue-master:dev` (run 2) | 1.019 s | ~9,811 | 1.4 MiB | 70 % |

Both consumers logged all 10,000 shipments (Java delivered one extra
duplicate — at-least-once redelivery from a killed earlier run; expected
AMQP behavior).

## Image and footprint

| Image | Content size | Runtime RSS (idle) |
| --- | --- | --- |
| Java `weaveworksdemos/queue-master:0.3.1` | 81.3 MB | ~130 MiB at boot, 639+ MiB under load |
| Rust `sockshop-rs/queue-master:dev` | 32.1 MB | ~1.5 MiB |

Runtime image: `debian:bookworm-slim`, non-root user 10001:10001,
`cap_net_bind_service=+ep` on the binary, no shell/package-manager extras
(libcap2-bin purged after setcap). Runs with read-only rootfs + cap_drop all.

## Known gaps / notes

- Java also exposes Spring Boot actuator internals (`/env`, `/beans`,
  `/dump`, `/trace`, `/autoconfig`, `/configprops`, `/heapdump`, `/mappings`,
  `/actuator`, `/browser` HAL browser, `/` → 302 to the HAL browser and the
  Spring Data REST repository browser). These are JVM/Spring internals with
  no meaningful Rust equivalent; the Rust port serves the service-owned
  endpoints (`/health`, `/prometheus`, `/metrics`, `/info`) and returns
  Spring-style 404 JSON for the rest.
- `/metrics` keeps the Spring 1.x flat-JSON shape with real values for the
  request counters/gauges and service counters; JVM-only metrics (heap, GC,
  classes) are replaced by process-level ones (`mem`, `threads`, `uptime`,
  `systemload.average`, `processors`).
- `WORKER_NETWORK` default is `weavedemo_backoffice` (as in the Java code);
  if the network does not exist the worker falls back to Docker's default
  network with a warning (the Java version would fail the spawn instead).
