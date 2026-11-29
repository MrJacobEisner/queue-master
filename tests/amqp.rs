//! Integration test against a real RabbitMQ broker. Set `AMQP_TEST_URL`
//! (e.g. `amqp://guest:guest@127.0.0.1:5672/%2f`) to run it; otherwise it is skipped.

use std::time::Duration;

use lapin::{
    BasicProperties, Connection, ConnectionProperties,
    options::{BasicPublishOptions, QueueDeclareOptions},
    types::{AMQPValue, FieldTable, ShortString},
};
use queue_master::{amqp, state::AppState};

async fn wait_for(mut cond: impl FnMut() -> bool, what: &str) {
    for _ in 0..100 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {what}");
}

#[tokio::test]
async fn consumes_shipments_published_like_the_shipping_service() {
    let Ok(url) = std::env::var("AMQP_TEST_URL") else {
        eprintln!("AMQP_TEST_URL not set; skipping RabbitMQ integration test");
        return;
    };

    let state = AppState::new(0);
    let consumer = tokio::spawn(amqp::run(url.clone(), state.clone()));
    wait_for(|| state.rabbitmq_connected(), "consumer connection").await;

    let conn = Connection::connect(&url, ConnectionProperties::default())
        .await
        .unwrap();
    let channel = conn.create_channel().await.unwrap();
    // Re-declaring with the shipping service's arguments must not conflict.
    channel
        .queue_declare(
            amqp::QUEUE,
            QueueDeclareOptions::default(),
            FieldTable::default(),
        )
        .await
        .unwrap();

    let mut headers = FieldTable::default();
    headers.insert(
        ShortString::from("__TypeId__"),
        AMQPValue::LongString("works.weave.socks.shipping.entities.Shipment".into()),
    );
    let props = BasicProperties::default()
        .with_content_type(ShortString::from("application/json"))
        .with_content_encoding(ShortString::from("UTF-8"))
        .with_headers(headers);

    // Like `rabbitTemplate.convertAndSend("shipping-task", shipment)`: default exchange.
    channel
        .basic_publish(
            "",
            amqp::ROUTING_KEY,
            BasicPublishOptions::default(),
            br#"{"id":"it-1","name":"order-1"}"#,
            props.clone(),
        )
        .await
        .unwrap();
    // Via the topic exchange binding.
    channel
        .basic_publish(
            amqp::EXCHANGE,
            amqp::ROUTING_KEY,
            BasicPublishOptions::default(),
            br#"{"id":"it-2","name":"order-2"}"#,
            props.clone(),
        )
        .await
        .unwrap();
    // A poison message must be rejected, not block the queue.
    channel
        .basic_publish(
            "",
            amqp::ROUTING_KEY,
            BasicPublishOptions::default(),
            b"not json",
            props.clone(),
        )
        .await
        .unwrap();
    channel
        .basic_publish(
            "",
            amqp::ROUTING_KEY,
            BasicPublishOptions::default(),
            br#"{"id":"it-3","name":"order-3"}"#,
            props,
        )
        .await
        .unwrap();

    wait_for(|| state.shipments_received() == 3, "3 shipments").await;

    let q = channel
        .queue_declare(
            amqp::QUEUE,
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
    consumer.abort();
}
