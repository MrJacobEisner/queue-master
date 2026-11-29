# Queue-master Rust migration evidence

Measured 2026-11-29 on the shared development machine. No main Sock Shop
containers or production queues were modified. All broker/publisher/consumer
tests used `rc-qm-*` containers on isolated `rc-qm-net`.

## Compatibility

| Contract | Result |
| --- | --- |
| GET /health | Exact status, content type, field order, names, null handling, date format; only live timestamps differ |
| HEAD /health, OPTIONS /health | Exact status, content type, empty body, Allow header |
| POST /health | Exact Spring-style 405 error JSON and Allow header; only timestamp differs |
| GET /missing | Exact Spring-style 404 error JSON and HAL content type; only timestamp differs |
| /prometheus | Same HTTP 200 and Prometheus 0.0.4 content type; Rust service metrics replace JVM-specific metrics |
| /metrics | Same HTTP 200 and JSON content type; Rust queue metrics replace JVM-only statistics |
| Java shipping 0.4.8 → Rust queue-master | Actual POST /shipping returned 201; message acknowledged |
| Rust shipping `rc-shipping:rust` → Rust queue-master | Actual POST /shipping returned 201; message acknowledged |
| TypeId header present / absent | Real RabbitMQ integration tests both pass |
| Invalid JSON | Rejected without requeue; tested with a subsequent queue remaining usable |
| Broker stop/start | /health remained 200, Rabbit status switched to err in 0.72 s including Docker stop, recovered to OK in 9.02 s including broker startup |
| Restricted container | UID/GID 10001, read-only root filesystem, tmpfs /tmp, cap-drop ALL, cap-add NET_BIND_SERVICE; binds port 80 successfully |
| Alternate port | PORT=82 overridden by --port=81; health returned 200 on port 81 |

Raw evidence: [HTTP comparisons](http-compatibility.json),
[actual shipping publishers](shipping-compatibility.json),
[broker restart](recovery.json), [container security](container-security.txt).
The HTTP capture script compares serialized key order as well as JSON values.
RabbitMQ declares the same non-durable queue, durable topic exchange and routing
binding as Java. The actual shipping implementations publish to the default
exchange; both worked. MongoDB is not used by this service.

### Deliberate differences

- No Java runtime, Docker socket, dynamic class loading, or disabled worker
  spawning code. A valid Shipment is consumed regardless of its Java type
  header, avoiding an unsafe class-loading dependency.
- Rust exposes actual acknowledged/rejected message counters and connection
  status. JVM heap/GC/class/thread metrics and unrelated Actuator endpoints
  cannot meaningfully be reproduced. The legacy health-request counter remains.
- Broker health uses the active AMQP consumer connection rather than opening
  a channel during each probe. Failure detection follows connection/heartbeat
  detection, so its timing can differ from Java on silent network failures.
- Strings/nulls, missing-field UUID/empty-name defaults, and unknown fields are
  supported. Jackson's coercion of non-string JSON scalars into strings is not
  reproduced; malformed/non-object payloads are explicitly rejected.
- HTTP server implementation headers, transfer framing and reason phrases
  differ (e.g. Rust does not emit Spring's X-Application-Context header).

## Tests

`cargo test --locked -j2` with `TEST_RABBITMQ=1`, private RabbitMQ 3.6.8 broker:
**10 passed, 0 failed** (4 unit + 6 integration/route tests). The real AMQP test
publishes with and without the Java header, verifies acknowledgements, and
checks invalid-message rejection. Without TEST_RABBITMQ it explicitly reports
that the external-broker portion is skipped.

`cargo fmt --check` and `cargo clippy --locked --all-targets -j2 -- -D warnings`
passed. See [test output](cargo-test.txt), [Clippy output](clippy.txt),
[Docker build output](docker-build.txt).

## Load test results

Both services ran **one consumer**, **1 CPU**, **512 MiB memory**, against the
same RabbitMQ 3.6.8 instance/queue with an empty initial backlog. Each test used
20 concurrent clients for 30 seconds, sequentially (not simultaneously).
Java: `weaveworksdemos/queue-master:0.3.1`, JVM options
`-Xms64m -Xmx256m -Djava.security.egd=file:/dev/urandom` so its legacy JVM does
not size its heap against host RAM instead of the container limit.
Rust: root Dockerfile, release build. Both prefetched one message.

| Read: GET /health (`ab`) | Java | Rust |
| --- | ---: | ---: |
| Requests/s | 1,104.94 | 5,632.92 |
| Latency p50 / p95 / p99 (ms) | 13 / 52 / 80 | 3 / 7 / 11 |
| Failed requests | 0 | 0 |
| Container memory during read load (MiB sample) | 269.6 | 10.58 |

| Write: publish Shipment → consume/ack | Java | Rust |
| --- | ---: | ---: |
| Routed messages in ~30 s | 15,738 | 28,351 |
| Publish requests/s | 524.20 | 944.67 |
| Publish latency p50 (ms) | 35.59 | 19.32 |
| Publish latency p95 (ms) | 62.61 | 34.30 |
| Publish latency p99 (ms) | 85.75 | 47.10 |
| Publish errors | 0 | 0 |
| Broker acknowledgement delta | 15,738 | 28,351 |
| Final ready / unacknowledged messages | 0 / 0 | 0 / 0 |
| Container memory idle before write load (MiB) | 279.2 | 9.84 |
| Highest sampled write-load memory (MiB) | 330.5 | 10.84 |

**Interpretation:** write request latencies measure RabbitMQ management HTTP
publishing/routing, not per-message handler latency. The queue-master has no
HTTP write route. The independent broker acknowledgement delta and
`rabbitmqctl list_queues` snapshot establish successful consumption of every
routed message, with no backlog. Management HTTP, the shared broker and shared
host can limit throughput; these are workload results, not an isolated maximum
consumer-capacity claim. The short test is not a durability/soak test.

The publisher fetched real data from the running storefront/user service:
customer `57a98d98e4b00679b4a830af`, catalogue item
`03fef6ac-1896-4ce8-bd69-b798f85c6e0b`, price `99.99`. Shipment names include
these real identifiers/prices; each message receives a fresh UUID. No mock
customers or products were inserted. RabbitMQ writes remained isolated.

Raw outputs: [Java health](java-health-ab.txt), [Rust health](rust-health-ab.txt),
[Java write and memory samples](java-publish-load.json),
[Rust write and memory samples](rust-publish-load.json),
[Java read-load memory](java-health-memory.txt),
[Rust read-load memory](rust-health-memory.txt).

### Reproduce

Build from the repository root:

```sh
docker build -t rc-qm-rust:dev .
```

Create an isolated `rc-qm-net` network and a `rabbitmq:3.6.8` container named
`rc-qm-rabbit` with network alias `rabbitmq`, AMQP port 18402 and management
port 18403. Enable `rabbitmq_management` using `rabbitmq-plugins enable`.
Run only one queue-master at a time on that network with the limits above;
the scripts assert a single consumer. Bind Java to 18400 and Rust to 18401.

```sh
ab -n 1000 -c 20 http://127.0.0.1:18401/health
ab -t 30 -n 10000000 -c 20 http://127.0.0.1:18401/health
python3 scripts/benchmark.py --label rust --container rc-qm-rust
```

Repeat with the Java container and port 18400. The management client opens a
fresh socket per request because RabbitMQ 3.6's old Cowboy server silently
closes some persistent sockets; using explicit `Connection: close` removes
client-side reconnect errors. `scripts/compatibility.py` requires both HTTP
ports available at once, but publishes no messages.

## Compose integration

Use the root Dockerfile with repository-root context; no command or environment
override is required when the broker is named `rabbitmq`. Keep port 80,
`cap_drop: [ALL]`, `cap_add: [NET_BIND_SERVICE]`, `read_only: true`, and
`tmpfs: [/tmp]`. No Docker socket volume is required. Scrape `/prometheus`
for text metrics; `/metrics` remains JSON. Set separate RABBITMQ_USERNAME /
RABBITMQ_PASSWORD secrets only if using a non-default broker account.
The tested stripped image is approximately **36.3 MB** decimal.
