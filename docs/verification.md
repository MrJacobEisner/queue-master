# Verification: Rust queue-master

Date: 2026-11-29. Image: `sockshop/queue-master:rust` (121 MB, built from
`docker/queue-master/Dockerfile`, which runs `rust:1.91-slim-bookworm` and
then `debian:bookworm-slim`).

All test containers used the `qm-test-` prefix, ran on a private network
`qm-test-net` and published only host ports 18472/18473/18480/18481. The
`baseline` compose stack was not touched. Every test container, worker
container and network was removed afterwards. A final
`docker ps -a --filter label=works.weave.socks.queue-master.worker=true`
lists nothing.

## 1. Behaviour captured from the Java service

| Aspect | Java (source / baseline `weaveworksdemos/queue-master:0.3.1`) | Rust |
|---|---|---|
| Queue | `shipping-task`, durable=false | same |
| Exchange | `shipping-task-exchange`, topic, durable=true | same |
| Binding | routing key `shipping-task` | same |
| Consumer | SimpleMessageListenerContainer: 1 consumer, prefetch 1, AUTO ack (ack after handler) | 1 consumer, prefetch 1 (`RABBITMQ_PREFETCH`), ack after handler |
| Bad message | MessageConversionException is fatal: reject, no requeue | reject, no requeue (+ metric) |
| Message | Jackson JSON `{"id","name"}`, `__TypeId__=works.weave.socks.shipping.entities.Shipment` | parsed; header optional, unknown fields ignored |
| Handler | prints `Received shipment task: <name>`; `docker.init()/spawn()` **commented out** | logs the same text; spawning behind `SPAWN_WORKERS` (default **false**) |
| DockerSpawner | `weaveworksdemos/worker:latest`, pulled at init, network `weavedemo_backoffice`, cmd `ping rabbitmq`, pool of 50, stop+remove after 40 s | same defaults, all configurable; failures only warn |
| `/health` | `{"health":[{"service":"queue-master","status":"OK","date":"yyyy-MM-dd'T'HH:mm:ss.SSSXXX"},{"service":"queue-master-rabbitmq","status":"OK"\|"err",...}]}`, always 200 | identical shape, order and date format |
| Metrics path | `/prometheus` (actuator endpoint; scraped by `deploy/docker-compose/prometheus.yml`). On the baseline it returns **200 with an empty body** | `/prometheus` with real metrics; `/metrics` is an alias |
| Port / broker | `--port=80`, host `rabbitmq`, guest/guest, 5 s connect timeout | `PORT=80`, `RABBITMQ_HOST=rabbitmq[:5672]`, guest/guest, 5 s |

Baseline Java `/health`, for reference:
```
{"health":[{"service":"queue-master","status":"OK","date":"2026-11-29T00:33:20.060Z"},{"service":"queue-master-rabbitmq","status":"OK","date":"2026-11-29T00:33:20.060Z"}]}
```

## 2. Lint and tests

The run used a fresh `qm-test-rabbit` (rabbitmq:3.6.8, local image) on
127.0.0.1:18472. The Docker spawner tests used `rabbitmq:3.6.8` as a
stand-in worker image and the name prefix `qm-test-worker-`.

```
$ cargo fmt --check
ok
$ cargo clippy --all-targets --locked -- -D warnings
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.41s
$ QM_IT_AMQP_URL=amqp://guest:guest@127.0.0.1:18472/%2f QM_IT_DOCKER_IMAGE=rabbitmq:3.6.8 cargo test --locked
     Running unittests src/lib.rs (target/debug/deps/queue_master-2c97b2cf46892346)
test config::tests::backoff_doubles_and_caps ... ok
test config::tests::defaults_match_java_service ... ok
test config::tests::host_with_port_and_overrides ... ok
test config::tests::invalid_values_are_errors ... ok
test consumer::tests::accepts_messages_without_headers ... ok
test config::tests::explicit_port_wins_and_spring_host_fallback ... ok
test config::tests::url_override_is_redacted ... ok
test consumer::tests::acks_java_shipment_and_spawns ... ok
test http::tests::date_format_matches_java ... ok
test http::tests::health_json_shape_matches_java ... ok
test consumer::tests::rejects_garbage_without_spawning ... ok
test http::tests::health_endpoint_reports_broker_down ... ok
test shipment::tests::decodes_java_payload ... ok
test metrics::tests::renders_registered_metrics ... ok
test shipment::tests::rejects_non_json_and_wrong_shapes ... ok
test shipment::tests::round_trips ... ok
test shipment::tests::tolerates_nulls_missing_and_unknown_fields ... ok
test spawner::tests::spawn_without_docker_only_warns ... ok
test http::tests::prometheus_and_metrics_endpoints ... ok
test spawner::tests::splits_image_references ... ok
test result: ok. 20 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s
     Running unittests src/main.rs (target/debug/deps/queue_master-4f7158afeead9b28)
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.11s
     Running tests/integration.rs (target/debug/deps/integration-b208eed75ca671eb)
test service_retries_when_broker_is_down_and_stays_healthy ... ok
test consumes_java_formatted_messages_from_real_rabbitmq ... ok
test poison_message_is_not_redelivered ... ok
test spawns_and_removes_worker_containers ... ok
test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 8.32s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
```

The integration tests (`tests/integration.rs`) cover four cases:

* `service_retries_when_broker_is_down_and_stays_healthy`: no broker is
  needed. The connection-failure counter grows, `/health` returns 200 with
  the broker entry `err`, and the service shuts down cleanly.
* `consumes_java_formatted_messages_from_real_rabbitmq`: messages are
  published with the Java properties (`application/json`, `UTF-8`,
  persistent, `__TypeId__`). One goes in before the consumer starts, one
  through the topic exchange, one is poison and one has unknown fields.
  Afterwards: 4 received, 3 processed, 1 rejected, the queue is empty with
  nothing unacked, and the consumer count drops to 0 after shutdown.
* `poison_message_is_not_redelivered`.
* `spawns_and_removes_worker_containers`: covers the real Docker lifecycle,
  force-removal on shutdown, and a missing image that only produces a
  warning and the `create` failure metric.

## 3. End-to-end with the Java shipping service (`weaveworksdemos/shipping:0.4.8`)

The script started containers `qm-test-rabbitmq` (alias `rabbitmq`),
`qm-test-shipping` and `qm-test-queue-master` on `qm-test-net`. The
queue-master ran with the docker-compose hardening: `--cap-drop all
--cap-add NET_BIND_SERVICE --read-only --tmpfs /tmp`. Messages were created
by `POST /shipping` on the Java shipping service, so they went out through
its `RabbitTemplate.convertAndSend("shipping-task", shipment)`. Output
(lightly trimmed of blank lines):

```

### 1. queue-master starts BEFORE RabbitMQ (defaults: SPAWN_WORKERS unset)
{"health":[{"service":"queue-master","status":"OK","date":"2026-11-29T00:49:54.420Z"},{"service":"queue-master-rabbitmq","status":"err","date":"2026-11-29T00:49:54.420Z"}]}
{"health":[{"service":"queue-master","status":"OK","date":"2026-11-29T00:49:59.941Z"},{"service":"queue-master-rabbitmq","status":"OK","date":"2026-11-29T00:49:59.941Z"}]}
2026-11-29T00:49:52.391069Z  INFO queue_master: Starting queue-master port=80 rabbitmq=rabbitmq:5672 spawn_workers=false
2026-11-29T00:49:52.391478Z  INFO queue_master: Worker spawning disabled (set SPAWN_WORKERS=true to enable)
2026-11-29T00:49:52.391594Z  INFO queue_master: HTTP server listening addr=0.0.0.0:80
2026-11-29T00:49:52.395799Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="connecting to RabbitMQ: IO error: failed to lookup address information: Name or service not known: failed to lookup address information: Name or service not known" retry_in_ms=1000
2026-11-29T00:49:53.401845Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="connecting to RabbitMQ: IO error: failed to lookup address information: Name or service not known: failed to lookup address information: Name or service not known" retry_in_ms=2000
2026-11-29T00:49:55.405022Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="connecting to RabbitMQ: IO error: Connection refused (os error 111): Connection refused (os error 111)" retry_in_ms=4000
2026-11-29T00:49:59.416413Z  INFO queue_master::consumer: Connected to RabbitMQ; consuming target_broker=rabbitmq:5672 queue="shipping-task" consumer_tag=queue-master-32bf5075f716-1

### RabbitMQ topology after queue-master declared it
shipping-task-exchange	topic	true	false
	shipping-task	shipping-task
shipping-task-exchange	shipping-task	shipping-task
shipping-task	false	0	0	1

### 2. Java shipping 0.4.8 starts against the same broker (its declarations must not conflict)
{"health":[{"service":"shipping-rabbitmq","status":"OK","date":"2026-11-29T00:50:16.091Z"},{"service":"shipping","status":"OK","date":"2026-11-29T00:50:16.091Z"}]}

### POST /shipping on the Java shipping service
{"id":"qm-verify-order-1","name":"qm-verify-customer-1"} -> HTTP 201
2026-11-29T00:49:52.391478Z  INFO queue_master: Worker spawning disabled (set SPAWN_WORKERS=true to enable)
2026-11-29T00:50:16.179311Z DEBUG queue_master::consumer: delivery content_type=Some("application/json") content_encoding=Some("UTF-8") delivery_mode=Some(2) type_id=Some("works.weave.socks.shipping.entities.Shipment") body={"id":"qm-verify-order-1","name":"qm-verify-customer-1"}
2026-11-29T00:50:16.179428Z  INFO queue_master::consumer: Received shipment task: qm-verify-customer-1 shipment_id="qm-verify-order-1" shipment_name="qm-verify-customer-1"
2026-11-29T00:50:16.179442Z DEBUG queue_master::spawner: worker spawning disabled shipment_id="qm-verify-order-1"
worker containers: 0

### 3. burst of 20 shipments
burst messages logged: 20
queue_master_messages_received_total 21
queue_master_rabbitmq_connected 1
queue_master_rabbitmq_connection_failures_total 3
queue_master_rabbitmq_connections_total 1
queue_master_shipments_processed_total 21
queue_master_workers_running 0
queue_master_workers_spawned_total 0
request_duration_seconds_count{method="get",route="/health",service="queue-master",status_code="200"} 8
shipping-task	false	0	0	1

### 4. RabbitMQ restart -> consumer reconnects
2026-11-29T00:49:55.405022Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="connecting to RabbitMQ: IO error: Connection refused (os error 111): Connection refused (os error 111)" retry_in_ms=4000
2026-11-29T00:49:59.416413Z  INFO queue_master::consumer: Connected to RabbitMQ; consuming target_broker=rabbitmq:5672 queue="shipping-task" consumer_tag=queue-master-32bf5075f716-1
2026-11-29T00:50:23.386978Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="RabbitMQ connection error: IO error: Connection reset by peer (os error 104): Connection reset by peer (os error 104)" retry_in_ms=1000
2026-11-29T00:50:24.391872Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="connecting to RabbitMQ: IO error: Connection refused (os error 111): Connection refused (os error 111)" retry_in_ms=2000
2026-11-29T00:50:26.394048Z  WARN queue_master::consumer: RabbitMQ unavailable; retrying target_broker=rabbitmq:5672 error="connecting to RabbitMQ: IO error: Connection refused (os error 111): Connection refused (os error 111)" retry_in_ms=4000
2026-11-29T00:50:30.405462Z  INFO queue_master::consumer: Connected to RabbitMQ; consuming target_broker=rabbitmq:5672 queue="shipping-task" consumer_tag=queue-master-32bf5075f716-1
{"health":[{"service":"queue-master","status":"OK","date":"2026-11-29T00:50:30.632Z"},{"service":"queue-master-rabbitmq","status":"OK","date":"2026-11-29T00:50:30.632Z"}]}
{"id":"after-restart","name":"cust-after-restart"} -> HTTP 201
2026-11-29T00:50:30.690487Z  INFO queue_master::consumer: Received shipment task: cust-after-restart shipment_id="after-restart" shipment_name="cust-after-restart"
shipping-task	false	0	0	1

### 5. SPAWN_WORKERS=true with docker.sock -> real weaveworksdemos/worker container
{"id":"spawn-order-1","name":"spawn-customer-1"} -> HTTP 201
running worker: qm-test-worker-1a224c848fd-0 image=weaveworksdemos/worker:latest cmd="/go/bin/worker -por…" net=qm-test-net labels=works.weave.socks.queue-master.shipment-id=spawn-order-1,works.weave.socks.queue-master.worker=true
2026/11/29 00:50:38 Starting worker container
2026/11/29 00:50:38 Connecting to rabbitmq at rabbitmq/
queue_master_workers_running 1
queue_master_workers_spawned_total 1
2026-11-29T00:50:35.388161Z  INFO queue_master: Starting queue-master port=80 rabbitmq=rabbitmq:5672 spawn_workers=true
2026-11-29T00:50:35.392290Z  INFO queue_master::spawner: Docker daemon reachable; worker spawning enabled image=weaveworksdemos/worker:latest network=qm-test-net
2026-11-29T00:50:35.392509Z  INFO queue_master: HTTP server listening addr=0.0.0.0:80
2026-11-29T00:50:35.400411Z  INFO queue_master::consumer: Connected to RabbitMQ; consuming target_broker=rabbitmq:5672 queue="shipping-task" consumer_tag=queue-master-29e1aed4e584-1
2026-11-29T00:50:37.438702Z  INFO queue_master::consumer: Received shipment task: spawn-customer-1 shipment_id="spawn-order-1" shipment_name="spawn-customer-1"
2026-11-29T00:50:37.439115Z  INFO queue_master::spawner: Pulling worker image image=weaveworksdemos/worker:latest
2026-11-29T00:50:38.132031Z  INFO queue_master::spawner: Pulled worker image image=weaveworksdemos/worker:latest
2026-11-29T00:50:38.132060Z  INFO queue_master::spawner: Spawning new container
2026-11-29T00:50:38.548381Z  INFO queue_master::spawner: Spawned container with id: e0aa2dbf4659787149af0df507be9723d9f551f7174e949d2615f060940f9df9 on network: qm-test-net container_id=e0aa2dbf4659787149af0df507be9723d9f551f7174e949d2615f060940f9df9 network=qm-test-net shipment_id="spawn-order-1"
2026-11-29T00:50:50.869498Z  INFO queue_master::spawner: Removed Container:e0aa2dbf4659787149af0df507be9723d9f551f7174e949d2615f060940f9df9 container_id=e0aa2dbf4659787149af0df507be9723d9f551f7174e949d2615f060940f9df9
worker containers left after lifetime: 0

### 6. SPAWN_WORKERS=true WITHOUT docker.sock -> warning, message still acked
{"id":"nosock-order","name":"nosock-customer"} -> HTTP 201
2026-11-29T00:50:57.459399Z  INFO queue_master: Starting queue-master port=80 rabbitmq=rabbitmq:5672 spawn_workers=true
2026-11-29T00:50:57.459864Z  WARN queue_master::spawner: cannot configure Docker client; workers will not be spawned error=Socket not found: /var/run/docker.sock
2026-11-29T00:50:57.460054Z  INFO queue_master: HTTP server listening addr=0.0.0.0:80
2026-11-29T00:50:57.469355Z  INFO queue_master::consumer: Connected to RabbitMQ; consuming target_broker=rabbitmq:5672 queue="shipping-task" consumer_tag=queue-master-54c618a5b51c-1
2026-11-29T00:50:59.498495Z  INFO queue_master::consumer: Received shipment task: nosock-customer shipment_id="nosock-order" shipment_name="nosock-customer"
2026-11-29T00:50:59.498617Z  WARN queue_master::spawner: Docker unavailable; not spawning worker shipment_id="nosock-order" error=Socket not found: /var/run/docker.sock
queue_master_messages_received_total 1
queue_master_shipments_processed_total 1
queue_master_worker_spawn_failures_total{stage="docker"} 1
queue_master_workers_spawned_total 0
shipping-task	false	0	0	1

### 7. SPAWN_WORKERS=true, unpullable image -> warning, message still acked
{"id":"badimg-order","name":"badimg-customer"} -> HTTP 201
2026-11-29T00:51:03.436818Z  INFO queue_master::spawner: Docker daemon reachable; worker spawning enabled image=qm-test-nonexistent/worker:none network=qm-test-net
2026-11-29T00:51:03.445545Z  INFO queue_master::consumer: Connected to RabbitMQ; consuming target_broker=rabbitmq:5672 queue="shipping-task" consumer_tag=queue-master-e734e66a967d-1
2026-11-29T00:51:05.473336Z  INFO queue_master::consumer: Received shipment task: badimg-customer shipment_id="badimg-order" shipment_name="badimg-customer"
2026-11-29T00:51:05.473456Z  INFO queue_master::spawner: Pulling worker image image=qm-test-nonexistent/worker:none
2026-11-29T00:51:06.169463Z  WARN queue_master::spawner: could not pull worker image; will try a local copy image=qm-test-nonexistent/worker:none error=Docker responded with status code 404: pull access denied for qm-test-nonexistent/worker, repository does not exist or may require 'docker login'
2026-11-29T00:51:06.169582Z  INFO queue_master::spawner: Spawning new container
2026-11-29T00:51:06.170609Z  WARN queue_master::spawner: Exception trying to launch worker container image=qm-test-nonexistent/worker:none error=Docker responded with status code 404: No such image: qm-test-nonexistent/worker:none
queue_master_messages_received_total 1
queue_master_shipments_processed_total 1
queue_master_worker_spawn_failures_total{stage="create"} 1
queue_master_workers_spawned_total 0
shipping-task	false	0	0	1

### 8. SIGTERM shutdown removes still-running workers
{"id":"term-order","name":"term-customer"} -> HTTP 201
running worker: qm-test-worker-1a224c8de25-0
2026-11-29T00:51:19.688656Z  INFO queue_master: Shutdown signal received
2026-11-29T00:51:19.688781Z  INFO queue_master::consumer: Shutting down RabbitMQ consumer
2026-11-29T00:51:19.690984Z  INFO queue_master::consumer: RabbitMQ consumer stopped
2026-11-29T00:51:19.852432Z  INFO queue_master::spawner: Removed worker container on shutdown container_id=b163004aac2fc74677ee2b1a40b0009bd00fe8dcb4cdf2808b137ecfaf6e9fae
2026-11-29T00:51:19.852456Z  INFO queue_master: queue-master stopped
worker containers left after SIGTERM: 0
```

Key observations:

* **Startup before RabbitMQ**: the service retried (1 s, 2 s, 4 s),
  `/health` showed `err`, and it then connected and declared the topology.
  The Java shipping service started afterwards with no
  `PRECONDITION_FAILED`, which shows the declarations are identical.
* **Exact Java wire format**: the debug log of the delivery shows
  `content_type=application/json content_encoding=UTF-8 delivery_mode=2
  type_id=works.weave.socks.shipping.entities.Shipment
  body={"id":"qm-verify-order-1","name":"qm-verify-customer-1"}`. It was
  logged as `Received shipment task: qm-verify-customer-1`.
* **Burst**: 21/21 messages were processed, the queue held 0 ready and 0
  unacked messages, and there was 1 consumer.
* **Broker restart**: the connection reset was detected, the service
  reconnected with backoff, and a new message was consumed.
* **`SPAWN_WORKERS=true`**: the real `weaveworksdemos/worker:latest` was
  pulled, a container was started on the configured network with cmd
  `ping rabbitmq` and the shipment label, and it was removed after the
  lifetime expired. The worker's own log shows it connecting to `rabbitmq`.
* **No docker.sock** and **unpullable image**: each produced a WARN log and
  a failure metric. The message was still acked and the queue was empty.
* **SIGTERM**: the consumer closed cleanly and still-running workers were
  force-removed, leaving 0 behind.
