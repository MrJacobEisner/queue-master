use std::error::Error;
use std::time::Duration;

use futures_lite::StreamExt;
use lapin::{
    Channel, Connection, ConnectionProperties, ExchangeKind,
    message::Delivery,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicQosOptions,
        ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
    },
    types::FieldTable,
};
use tracing::{error, info, warn};

use crate::shipment::Shipment;
use crate::state::AppState;

pub const QUEUE: &str = "shipping-task";
pub const EXCHANGE: &str = "shipping-task-exchange";
pub const ROUTING_KEY: &str = "shipping-task";

/// Spring AMQP `SimpleMessageListenerContainer` defaults: 5s recovery interval
/// and a prefetch of 1.
const RECOVERY_INTERVAL: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const PREFETCH: u16 = 1;

type BoxError = Box<dyn Error + Send + Sync>;

/// Declares the same topology as the Java `RabbitMqConfiguration`: a
/// non-durable `shipping-task` queue bound to the durable topic exchange
/// `shipping-task-exchange` with routing key `shipping-task`.
pub async fn declare_topology(channel: &Channel) -> lapin::Result<()> {
    channel
        .exchange_declare(
            EXCHANGE,
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_declare(
            QUEUE,
            QueueDeclareOptions {
                durable: false,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_bind(
            QUEUE,
            EXCHANGE,
            ROUTING_KEY,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
}

/// Consumes shipping tasks forever, reconnecting after failures.
pub async fn run(uri: String, state: AppState) {
    loop {
        if let Err(e) = consume(&uri, &state).await {
            error!(
                "RabbitMQ consumer failed: {e}; retrying in {}s",
                RECOVERY_INTERVAL.as_secs()
            );
        }
        state.set_amqp_status(None);
        tokio::time::sleep(RECOVERY_INTERVAL).await;
    }
}

async fn consume(uri: &str, state: &AppState) -> Result<(), BoxError> {
    let conn = tokio::time::timeout(
        CONNECT_TIMEOUT,
        Connection::connect(uri, ConnectionProperties::default()),
    )
    .await
    .map_err(|_| "timed out connecting to RabbitMQ")??;
    state.set_amqp_status(Some(conn.status().clone()));

    let channel = conn.create_channel().await?;
    channel
        .basic_qos(PREFETCH, BasicQosOptions::default())
        .await?;
    declare_topology(&channel).await?;
    let mut consumer = channel
        .basic_consume(
            QUEUE,
            "",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;
    info!("Consuming from queue {QUEUE}");

    let mut liveness = tokio::time::interval(RECOVERY_INTERVAL);
    loop {
        tokio::select! {
            delivery = consumer.next() => match delivery {
                Some(Ok(delivery)) => handle_delivery(delivery, state).await?,
                Some(Err(e)) => return Err(e.into()),
                None => return Err("consumer was cancelled".into()),
            },
            _ = liveness.tick() => {
                if !conn.status().connected() {
                    return Err("connection to RabbitMQ lost".into());
                }
            }
        }
    }
}

/// Handles one message the way the Java `ShippingTaskHandler` did. Messages
/// that cannot be converted are rejected without requeueing, like Spring's
/// `ConditionalRejectingErrorHandler`.
pub fn handle_payload(body: &[u8], state: &AppState) -> Result<Shipment, serde_json::Error> {
    let shipment = Shipment::from_json(body)?;
    println!("{}", shipment.log_line());
    state.record_shipment();
    Ok(shipment)
}

async fn handle_delivery(delivery: Delivery, state: &AppState) -> lapin::Result<()> {
    match handle_payload(&delivery.data, state) {
        Ok(_) => delivery.ack(BasicAckOptions::default()).await,
        Err(e) => {
            warn!("Rejecting message that is not a valid Shipment: {e}");
            delivery
                .nack(BasicNackOptions {
                    requeue: false,
                    ..Default::default()
                })
                .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handle_payload_counts_valid_shipments() {
        let state = AppState::new(0);
        let s = handle_payload(br#"{"id":"a","name":"b"}"#, &state).unwrap();
        assert_eq!(s.name.as_deref(), Some("b"));
        assert!(handle_payload(b"{", &state).is_err());
        assert_eq!(state.shipments_received(), 1);
    }
}
