//! RabbitMQ consumer for the `shipping-task` queue.
//!
//! Topology mirrors the Java `RabbitMqConfiguration`:
//! - Queue: `shipping-task` (non-durable)
//! - Exchange: `shipping-task-exchange` (topic)
//! - Binding key: `shipping-task`

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_lite::stream::StreamExt;
use lapin::{
    options::*, types::FieldTable, BasicProperties, Connection, ConnectionProperties,
    ExchangeKind,
};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::metrics::{SHIPMENTS_CONSUMED, SHIPMENTS_FAILED};
use crate::shipment::Shipment;

pub const QUEUE_NAME: &str = "shipping-task";
pub const EXCHANGE_NAME: &str = "shipping-task-exchange";
pub const ROUTING_KEY: &str = "shipping-task";

pub struct AmqpState {
    uri: String,
    connected: AtomicBool,
    /// Shared connection used for health probes.
    connection: RwLock<Option<Arc<Connection>>>,
}

impl AmqpState {
    pub fn new(uri: String) -> Self {
        Self {
            uri,
            connected: AtomicBool::new(false),
            connection: RwLock::new(None),
        }
    }

    pub async fn is_connected(&self) -> bool {
        if !self.connected.load(Ordering::Relaxed) {
            return false;
        }
        let guard = self.connection.read().await;
        match guard.as_ref() {
            Some(conn) => conn.status().connected(),
            None => false,
        }
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }
}

/// Handle a shipment task (Docker worker spawn was stubbed in Java).
pub fn handle_shipment(shipment: &Shipment) {
    info!(
        shipment_id = %shipment.id,
        shipment_name = %shipment.name,
        "Received shipment task: {}",
        shipment.name
    );
    // Optional stub for former DockerSpawner worker:
    // would pull weaveworksdemos/worker and spawn a container on weavedemo_backoffice.
    tracing::debug!("worker spawn stub (disabled, matching Java)");
}

pub fn spawn_consumer(state: Arc<AmqpState>) {
    crate::metrics::init_metrics();
    tokio::spawn(async move {
        loop {
            match run_consumer(state.clone()).await {
                Ok(()) => {
                    warn!("consumer exited cleanly; reconnecting");
                }
                Err(e) => {
                    error!("consumer error: {:#}; reconnecting in 3s", e);
                    state.connected.store(false, Ordering::Relaxed);
                    *state.connection.write().await = None;
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    });
}

async fn run_consumer(state: Arc<AmqpState>) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!(uri = %sanitize_uri(state.uri()), "connecting to RabbitMQ");
    let conn = Arc::new(Connection::connect(&state.uri, ConnectionProperties::default()).await?);
    state.connected.store(true, Ordering::Relaxed);
    *state.connection.write().await = Some(conn.clone());
    info!("connected to RabbitMQ");

    let channel = conn.create_channel().await?;

    channel
        .exchange_declare(
            EXCHANGE_NAME,
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: false,
                ..ExchangeDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await?;

    channel
        .queue_declare(
            QUEUE_NAME,
            QueueDeclareOptions {
                durable: false,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await?;

    channel
        .queue_bind(
            QUEUE_NAME,
            EXCHANGE_NAME,
            ROUTING_KEY,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    let mut consumer = channel
        .basic_consume(
            QUEUE_NAME,
            "queue-master",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;

    info!(queue = QUEUE_NAME, "consuming shipping-task messages");

    while let Some(delivery) = consumer.next().await {
        let delivery = delivery?;
        let body = &delivery.data;
        match serde_json::from_slice::<Shipment>(body) {
            Ok(shipment) => {
                handle_shipment(&shipment);
                SHIPMENTS_CONSUMED.inc();
                delivery
                    .ack(BasicAckOptions::default())
                    .await
                    .map_err(|e| format!("ack failed: {e}"))?;
            }
            Err(e) => {
                // Try extracting id/name from a loose JSON object (Jackson @class etc.)
                match parse_shipment_lenient(body) {
                    Ok(shipment) => {
                        handle_shipment(&shipment);
                        SHIPMENTS_CONSUMED.inc();
                        delivery
                            .ack(BasicAckOptions::default())
                            .await
                            .map_err(|e| format!("ack failed: {e}"))?;
                    }
                    Err(_) => {
                        warn!(error = %e, body = %String::from_utf8_lossy(body), "bad shipment payload");
                        SHIPMENTS_FAILED.inc();
                        delivery
                            .nack(BasicNackOptions {
                                requeue: false,
                                ..BasicNackOptions::default()
                            })
                            .await
                            .map_err(|e| format!("nack failed: {e}"))?;
                    }
                }
            }
        }
    }

    Ok(())
}

fn parse_shipment_lenient(body: &[u8]) -> Result<Shipment, Box<dyn std::error::Error + Send + Sync>> {
    let v: serde_json::Value = serde_json::from_slice(body)?;
    let id = v
        .get("id")
        .and_then(|x| x.as_str())
        .ok_or("missing id")?
        .to_string();
    let name = v
        .get("name")
        .and_then(|x| x.as_str())
        .ok_or("missing name")?
        .to_string();
    Ok(Shipment { id, name })
}

fn sanitize_uri(uri: &str) -> String {
    // Hide password in logs: amqp://user:pass@host -> amqp://user:***@host
    if let Some(at) = uri.find('@') {
        if let Some(scheme_end) = uri.find("://") {
            let after_scheme = scheme_end + 3;
            if let Some(colon) = uri[after_scheme..at].find(':') {
                let user = &uri[after_scheme..after_scheme + colon];
                return format!("{}{}:***{}", &uri[..after_scheme], user, &uri[at..]);
            }
        }
    }
    uri.to_string()
}

/// Publish a test shipment (used by integration helpers / optional tooling).
#[allow(dead_code)]
pub async fn publish_shipment(
    uri: &str,
    shipment: &Shipment,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let conn = Connection::connect(uri, ConnectionProperties::default()).await?;
    let channel = conn.create_channel().await?;
    channel
        .exchange_declare(
            EXCHANGE_NAME,
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: false,
                ..ExchangeDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_declare(
            QUEUE_NAME,
            QueueDeclareOptions {
                durable: false,
                ..QueueDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await?;
    channel
        .queue_bind(
            QUEUE_NAME,
            EXCHANGE_NAME,
            ROUTING_KEY,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    let payload = serde_json::to_vec(shipment)?;
    channel
        .basic_publish(
            EXCHANGE_NAME,
            ROUTING_KEY,
            BasicPublishOptions::default(),
            &payload,
            BasicProperties::default().with_content_type("application/json".into()),
        )
        .await?
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_hides_password() {
        let s = sanitize_uri("amqp://guest:secret@rabbitmq:5672/%2f");
        assert!(s.contains("guest:***@"));
        assert!(!s.contains("secret"));
    }

    #[test]
    fn lenient_parse_with_class() {
        let body = br#"{"@class":"works.weave.socks.shipping.entities.Shipment","id":"i","name":"n"}"#;
        let s = parse_shipment_lenient(body).unwrap();
        assert_eq!(s.id, "i");
        assert_eq!(s.name, "n");
    }
}
