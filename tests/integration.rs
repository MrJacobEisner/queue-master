//! Integration tests.
//!
//! * `service_retries_*` always runs (no broker needed).
//! * Tests against a real RabbitMQ run only when `QM_IT_AMQP_URL` is set,
//!   e.g. `QM_IT_AMQP_URL=amqp://guest:guest@127.0.0.1:18472/%2f`.
//! * Tests against the real Docker daemon run only when `QM_IT_DOCKER_IMAGE`
//!   names a locally available image that has `sleep` (e.g. `rabbitmq:3.6.8`).

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use lapin::options::{
    BasicConsumeOptions, BasicPublishOptions, QueueDeclareOptions, QueuePurgeOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use lapin::{BasicProperties, Connection, ConnectionProperties};
use queue_master::config::{Config, EXCHANGE_NAME, QUEUE_NAME, ROUTING_KEY};
use queue_master::metrics::Metrics;
use queue_master::shipment::{JAVA_TYPE_ID, Shipment, TYPE_ID_HEADER};
use queue_master::spawner::{DockerSpawner, WORKER_LABEL};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

async fn http_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.0\r\nHost: test\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut buf = String::new();
    s.read_to_string(&mut buf).await.unwrap();
    buf.split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default()
}

fn metric(body: &str, name: &str) -> f64 {
    body.lines()
        .find(|l| l.starts_with(name) && l[name.len()..].starts_with(' '))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
        .unwrap_or(-1.0)
}

struct Running {
    addr: std::net::SocketAddr,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
}

async fn start(env: Vec<(&'static str, String)>) -> Running {
    let cfg =
        Config::from_lookup(|k| env.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone())).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(queue_master::run(cfg, listener, rx));
    Running { addr, stop, task }
}

impl Running {
    async fn stop(self) {
        self.stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), self.task)
            .await
            .expect("service stops promptly")
            .unwrap()
            .unwrap();
    }
}

async fn wait_for<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..100 {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn service_retries_when_broker_is_down_and_stays_healthy() {
    let svc = start(vec![
        ("RABBITMQ_HOST", "127.0.0.1:1".into()),
        ("RABBITMQ_RETRY_INITIAL_MS", "50".into()),
        ("RABBITMQ_RETRY_MAX_MS", "100".into()),
    ])
    .await;
    let addr = svc.addr;
    wait_for("several failed connection attempts", || async move {
        metric(
            &http_get(addr, "/prometheus").await,
            "queue_master_rabbitmq_connection_failures_total",
        ) >= 3.0
    })
    .await;
    let health: serde_json::Value = serde_json::from_str(&http_get(addr, "/health").await).unwrap();
    assert_eq!(health["health"][0]["status"], "OK");
    assert_eq!(health["health"][1]["service"], "queue-master-rabbitmq");
    assert_eq!(health["health"][1]["status"], "err");
    svc.stop().await;
}

fn java_properties() -> BasicProperties {
    // What Spring AMQP's RabbitTemplate + Jackson2JsonMessageConverter sends.
    let mut headers = FieldTable::default();
    headers.insert(
        ShortString::from(TYPE_ID_HEADER),
        AMQPValue::LongString(LongString::from(JAVA_TYPE_ID)),
    );
    BasicProperties::default()
        .with_content_type("application/json".into())
        .with_content_encoding("UTF-8".into())
        .with_delivery_mode(2)
        .with_priority(0)
        .with_headers(headers)
}

#[tokio::test]
async fn consumes_java_formatted_messages_from_real_rabbitmq() {
    let Ok(url) = std::env::var("QM_IT_AMQP_URL") else {
        eprintln!("skipping: QM_IT_AMQP_URL not set");
        return;
    };
    // Publisher side, declared exactly like the Java shipping service.
    let conn = Connection::connect(&url, ConnectionProperties::default())
        .await
        .unwrap();
    let ch = conn.create_channel().await.unwrap();
    queue_master::consumer::declare_topology(&ch).await.unwrap();
    ch.queue_purge(QUEUE_NAME.into(), QueuePurgeOptions::default())
        .await
        .unwrap();

    // Messages published before the consumer starts must be delivered too.
    let s1 = Shipment {
        id: Some("order-1".into()),
        name: Some("customer-1".into()),
    };
    ch.basic_publish(
        "".into(),
        QUEUE_NAME.into(),
        BasicPublishOptions::default(),
        serde_json::to_vec(&s1).unwrap().as_slice(),
        java_properties(),
    )
    .await
    .unwrap()
    .await
    .unwrap();

    let svc = start(vec![("RABBITMQ_URL", url.clone())]).await;
    let addr = svc.addr;
    wait_for("broker health OK", || async move {
        http_get(addr, "/health")
            .await
            .contains(r#""service":"queue-master-rabbitmq","status":"OK""#)
    })
    .await;

    // Via the topic exchange, a poison message, then one more valid message.
    let s2 = Shipment {
        id: Some("order-2".into()),
        name: Some("customer-2".into()),
    };
    for (exchange, body) in [
        (EXCHANGE_NAME, serde_json::to_vec(&s2).unwrap()),
        ("", b"this is not json".to_vec()),
        (
            "",
            br#"{"id":"order-3","name":"customer-3","unknown":true}"#.to_vec(),
        ),
    ] {
        ch.basic_publish(
            exchange.into(),
            ROUTING_KEY.into(),
            BasicPublishOptions::default(),
            body.as_slice(),
            java_properties(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    }

    wait_for("all messages handled", || async move {
        let m = http_get(addr, "/prometheus").await;
        metric(&m, "queue_master_messages_received_total") >= 4.0
    })
    .await;
    // Give the broker a moment to process the final ack.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let m = http_get(addr, "/prometheus").await;
    assert_eq!(
        metric(&m, "queue_master_messages_received_total"),
        4.0,
        "{m}"
    );
    assert_eq!(metric(&m, "queue_master_shipments_processed_total"), 3.0);
    assert_eq!(metric(&m, "queue_master_rabbitmq_connected"), 1.0);
    assert!(m.contains(r#"queue_master_messages_rejected_total{reason="invalid_message"} 1"#));

    // Everything acked/rejected: nothing ready and nothing unacked remains.
    let q = ch
        .queue_declare(
            QUEUE_NAME.into(),
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    assert_eq!(q.message_count(), 0);
    assert_eq!(q.consumer_count(), 1);

    svc.stop().await;

    // After shutdown the consumer is gone and new messages stay queued.
    let q = ch
        .queue_declare(
            QUEUE_NAME.into(),
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    assert_eq!(q.consumer_count(), 0);
    let _ = conn.close(200, "bye".into()).await;
}

#[tokio::test]
async fn poison_message_is_not_redelivered() {
    let Ok(url) = std::env::var("QM_IT_AMQP_URL") else {
        eprintln!("skipping: QM_IT_AMQP_URL not set");
        return;
    };
    // Use a private queue so this test does not race the end-to-end test:
    // the handler is exercised directly through a raw consumer here.
    let conn = Connection::connect(&url, ConnectionProperties::default())
        .await
        .unwrap();
    let ch = conn.create_channel().await.unwrap();
    let q = ch
        .queue_declare(
            "".into(),
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    let qname = q.name().clone();
    ch.basic_publish(
        "".into(),
        qname.clone(),
        BasicPublishOptions::default(),
        b"garbage",
        java_properties(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    let handler = queue_master::consumer::ShippingTaskHandler::new(
        Arc::new(queue_master::spawner::NoopSpawner),
        Arc::new(Metrics::new()),
    );
    let mut consumer = ch
        .basic_consume(
            qname.clone(),
            "it".into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .unwrap();
    let d = consumer.next().await.unwrap().unwrap();
    assert!(matches!(
        handler.handle(&d.data, &d.properties),
        queue_master::consumer::Outcome::Reject(_)
    ));
    d.reject(lapin::options::BasicRejectOptions { requeue: false })
        .await
        .unwrap();
    let redelivered = tokio::time::timeout(Duration::from_millis(500), consumer.next()).await;
    assert!(
        redelivered.is_err(),
        "rejected message must not be redelivered"
    );
    let _ = conn.close(200, "bye".into()).await;
}

#[tokio::test]
async fn spawns_and_removes_worker_containers() {
    let Ok(image) = std::env::var("QM_IT_DOCKER_IMAGE") else {
        eprintln!("skipping: QM_IT_DOCKER_IMAGE not set");
        return;
    };
    let docker = bollard::Docker::connect_with_local_defaults().unwrap();
    let count_workers = || {
        let docker = docker.clone();
        async move {
            let mut filters = std::collections::HashMap::new();
            filters.insert("label".to_string(), vec![format!("{WORKER_LABEL}=true")]);
            let opts = bollard::query_parameters::ListContainersOptionsBuilder::default()
                .all(true)
                .filters(&filters)
                .build();
            docker.list_containers(Some(opts)).await.unwrap().len()
        }
    };
    let before = count_workers().await;

    let metrics = Arc::new(Metrics::new());
    let mut cfg = Config::from_lookup(|_| None).unwrap().workers;
    cfg.enabled = true;
    cfg.image = image;
    cfg.network = String::new();
    cfg.cmd = vec!["sleep".into(), "60".into()];
    cfg.lifetime = Duration::from_secs(2);
    cfg.pull = false;
    cfg.name_prefix = "qm-test-worker-".into();

    // Normal lifecycle: started, then stopped and removed after `lifetime`.
    let spawner = DockerSpawner::new(cfg.clone(), metrics.clone());
    let handle = queue_master::spawner::DockerSpawnerHandle(spawner.clone());
    use queue_master::spawner::Spawner;
    handle.spawn(&Shipment {
        id: Some("it-1".into()),
        name: None,
    });
    let m = metrics.clone();
    wait_for("worker started", || {
        let m = m.clone();
        async move { m.workers_spawned.get() == 1 }
    })
    .await;
    assert_eq!(count_workers().await, before + 1);
    assert_eq!(metrics.workers_running.get(), 1);
    let m = metrics.clone();
    wait_for("worker removed", || {
        let m = m.clone();
        async move { m.workers_running.get() == 0 }
    })
    .await;
    assert_eq!(count_workers().await, before);

    // Shutdown force-removes workers that are still alive.
    let mut long = cfg.clone();
    long.lifetime = Duration::from_secs(600);
    let spawner = DockerSpawner::new(long, metrics.clone());
    queue_master::spawner::DockerSpawnerHandle(spawner.clone()).spawn(&Shipment {
        id: Some("it-2".into()),
        name: None,
    });
    let m = metrics.clone();
    wait_for("second worker started", || {
        let m = m.clone();
        async move { m.workers_spawned.get() == 2 }
    })
    .await;
    assert_eq!(count_workers().await, before + 1);
    spawner.shutdown().await;
    assert_eq!(count_workers().await, before);
    assert_eq!(metrics.workers_running.get(), 0);

    // A missing image only produces a warning and a failure metric.
    let mut missing = cfg;
    missing.image = "qm-test-does-not-exist/nothing:never".into();
    let spawner = DockerSpawner::new(missing, metrics.clone());
    queue_master::spawner::DockerSpawnerHandle(spawner.clone()).spawn(&Shipment::default());
    let m = metrics.clone();
    wait_for("create failure counted", || {
        let m = m.clone();
        async move { m.worker_spawn_failures.with_label_values(&["create"]).get() == 1 }
    })
    .await;
    assert_eq!(count_workers().await, before);
}
