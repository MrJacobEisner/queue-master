//! Runs against a real broker when QM_TEST_AMQP_URL is set, e.g.
//! QM_TEST_AMQP_URL=amqp://guest:guest@127.0.0.1:18115/%2f cargo test --test rabbit_integration
//! Without it the test is a no-op so plain `cargo test` needs no broker.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use lapin::options::{BasicPublishOptions, QueueDeclareOptions, QueueDeleteOptions};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Connection, ConnectionProperties};
use queue_master::config::Config;
use queue_master::consumer::{self, RabbitStatus};
use queue_master::handler::ShippingTaskHandler;
use queue_master::metrics::Metrics;
use tokio::sync::watch;

#[tokio::test]
async fn consumes_java_messages_and_rejects_malformed_ones() {
    let Ok(url) = std::env::var("QM_TEST_AMQP_URL") else {
        eprintln!("QM_TEST_AMQP_URL not set; skipping broker integration test");
        return;
    };
    let uri: lapin::uri::AMQPUri = url.parse().expect("valid AMQP url");
    let queue = format!("qm-it-{}", std::process::id());

    let mut cfg = Config::from_lookup(|_| None).unwrap().rabbit;
    cfg.host = uri.authority.host.clone();
    cfg.port = uri.authority.port;
    cfg.retry_interval = Duration::from_millis(200);
    cfg.queue = queue.clone();
    cfg.routing_key = queue.clone();

    let metrics = Arc::new(Metrics::new());
    let spawner = recording();
    let handler = Arc::new(ShippingTaskHandler::new(metrics.clone(), spawner.clone()));
    let status = Arc::new(RabbitStatus::default());
    let (tx, rx) = watch::channel(false);
    let task = tokio::spawn(consumer::run(
        cfg.clone(),
        handler,
        status.clone(),
        metrics.clone(),
        rx,
    ));

    for _ in 0..100 {
        if status.is_connected() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(status.is_connected(), "consumer never connected");

    let conn = Connection::connect(&url, ConnectionProperties::default())
        .await
        .unwrap();
    let ch = conn.create_channel().await.unwrap();
    let publish =
        |exchange: &'static str, routing: String, body: &'static [u8], props: BasicProperties| {
            let ch = ch.clone();
            async move {
                ch.basic_publish(
                    exchange.into(),
                    routing.as_str().into(),
                    BasicPublishOptions::default(),
                    body,
                    props,
                )
                .await
                .unwrap()
                .await
                .unwrap();
            }
        };
    // Exactly what Java shipping does: default exchange, routing key = queue.
    publish("", queue.clone(), JAVA_BODY, java_basic_properties()).await;
    // Through the topic exchange declared by queue-master.
    publish(
        "shipping-task-exchange",
        queue.clone(),
        JAVA_BODY,
        java_basic_properties(),
    )
    .await;
    // No headers / no content type at all.
    publish(
        "",
        queue.clone(),
        br#"{"id":"x","name":"y"}"#,
        BasicProperties::default(),
    )
    .await;
    // Malformed: must be rejected, not redelivered forever.
    publish(
        "",
        queue.clone(),
        b"this is not json",
        java_basic_properties(),
    )
    .await;
    publish("", queue.clone(), b"", BasicProperties::default()).await;

    for _ in 0..100 {
        if metrics.shipments_received.get() == 3 && metrics.messages_rejected.get() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(metrics.shipments_received.get(), 3);
    assert_eq!(metrics.messages_rejected.get(), 2);
    assert_eq!(spawner.requests.lock().unwrap().len(), 3);

    tx.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();

    // Nothing left in the queue, nothing requeued.
    let q = ch
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .unwrap();
    assert_eq!(q.message_count(), 0);
    assert_eq!(metrics.ack_failures.get(), 0);
    ch.queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
    conn.close(200, "bye".into()).await.unwrap();
}
