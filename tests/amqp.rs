//! Integration tests against a real RabbitMQ broker. Set `AMQP_TEST_HOST`
//! (and optionally `AMQP_TEST_PORT`) to run them; otherwise they are skipped.

use std::time::Duration;

use amqprs::{
    BasicProperties, FieldTable, FieldValue,
    channel::{BasicPublishArguments, Channel, QueueDeclareArguments},
    connection::Connection,
};
use queue_master::{amqp, config::Config, state::AppState};

async fn wait_for(mut cond: impl FnMut() -> bool, what: &str) {
    for _ in 0..300 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {what}");
}

fn test_config() -> Option<Config> {
    let host = std::env::var("AMQP_TEST_HOST").ok()?;
    let mut cfg = Config {
        rabbitmq_host: host,
        ..Config::default()
    };
    if let Ok(port) = std::env::var("AMQP_TEST_PORT") {
        cfg.rabbitmq_port = port.parse().expect("AMQP_TEST_PORT");
    }
    Some(cfg)
}

async fn publish(channel: &Channel, exchange: &str, body: &[u8]) {
    let mut headers = FieldTable::new();
    headers.insert(
        "__TypeId__".try_into().unwrap(),
        FieldValue::S(
            "works.weave.socks.shipping.entities.Shipment"
                .try_into()
                .unwrap(),
        ),
    );
    let props = BasicProperties::default()
        .with_content_type("application/json")
        .with_content_encoding("UTF-8")
        .with_headers(headers)
        .finish();
    channel
        .basic_publish(
            props,
            body.to_vec(),
            BasicPublishArguments::new(exchange, amqp::ROUTING_KEY),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn consumes_shipments_published_like_the_shipping_service() {
    let Some(cfg) = test_config() else {
        eprintln!("AMQP_TEST_HOST not set; skipping RabbitMQ integration test");
        return;
    };

    let state = AppState::new(0);
    let consumer = tokio::spawn(amqp::run(cfg.clone(), state.clone()));
    wait_for(|| state.rabbitmq_connected(), "consumer connection").await;

    let conn = Connection::open(&amqp::connection_args(&cfg))
        .await
        .unwrap();
    let channel = conn.open_channel(None).await.unwrap();
    // Re-declaring with the shipping service's arguments must not conflict.
    channel
        .queue_declare(QueueDeclareArguments::new(amqp::QUEUE))
        .await
        .unwrap();

    // Like `rabbitTemplate.convertAndSend("shipping-task", shipment)`: default exchange.
    publish(&channel, "", br#"{"id":"it-1","name":"order-1"}"#).await;
    // Via the topic exchange binding.
    publish(
        &channel,
        amqp::EXCHANGE,
        br#"{"id":"it-2","name":"order-2"}"#,
    )
    .await;
    // A poison message must be rejected, not block the queue.
    publish(&channel, "", b"not json").await;
    publish(&channel, "", br#"{"id":"it-3","name":"order-3"}"#).await;

    wait_for(|| state.shipments_received() == 3, "3 shipments").await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (_, messages, consumers) = channel
        .queue_declare(
            QueueDeclareArguments::new(amqp::QUEUE)
                .passive(true)
                .finish(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(messages, 0);
    assert_eq!(consumers, 1);
    consumer.abort();
}
