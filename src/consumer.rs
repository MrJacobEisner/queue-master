//! RabbitMQ consumer for the `shipping-task` queue.
//!
//! Mirrors the Spring AMQP setup of the Java service:
//! * queue `shipping-task` (durable=false, exclusive=false, auto-delete=false)
//! * topic exchange `shipping-task-exchange` (durable=true, auto-delete=false)
//! * binding `shipping-task-exchange` --`shipping-task`--> `shipping-task`
//! * one consumer, prefetch 1, manual ack after the handler returns
//!   (Spring's `AcknowledgeMode.AUTO`), messages that cannot be converted are
//!   rejected without requeue (Spring's fatal `MessageConversionException`).
//!
//! The declarations are identical to the ones the shipping service makes, so
//! whichever service starts first, the other one's declarations succeed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result, anyhow};
use futures_util::StreamExt;
use lapin::message::Delivery;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicQosOptions, BasicRejectOptions,
    ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Connection, ConnectionProperties, Event, ExchangeKind};
use tokio::sync::watch;
use tracing::{debug, info, warn};

use crate::config::{EXCHANGE_NAME, QUEUE_NAME, ROUTING_KEY, RabbitConfig, backoff_delay};
use crate::metrics::Metrics;
use crate::shipment::{self, JAVA_TYPE_ID, Shipment, TYPE_ID_HEADER};
use crate::spawner::Spawner;

/// Shared view of the broker connection, used by `/health`.
#[derive(Default)]
pub struct RabbitState {
    connected: AtomicBool,
}

impl RabbitState {
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }
    fn set(&self, v: bool, metrics: &Metrics) {
        self.connected.store(v, Ordering::SeqCst);
        metrics.rabbitmq_connected.set(i64::from(v));
    }
}

/// What to do with a delivery after it was handled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Handled: acknowledge.
    Ack(Shipment),
    /// Could not be decoded: reject without requeue.
    Reject(String),
}

/// Business logic for a single message (Java `ShippingTaskHandler`).
pub struct ShippingTaskHandler {
    spawner: Arc<dyn Spawner>,
    metrics: Arc<Metrics>,
}

impl ShippingTaskHandler {
    pub fn new(spawner: Arc<dyn Spawner>, metrics: Arc<Metrics>) -> Self {
        Self { spawner, metrics }
    }

    /// Decode and handle one message body; never fails, never blocks.
    pub fn handle(&self, data: &[u8], props: &BasicProperties) -> Outcome {
        self.metrics.messages_received.inc();
        debug!(
            content_type = ?props.content_type().as_ref().map(|c| c.as_str()),
            content_encoding = ?props.content_encoding().as_ref().map(|c| c.as_str()),
            delivery_mode = ?props.delivery_mode(),
            type_id = ?header_str(props, TYPE_ID_HEADER),
            body = %String::from_utf8_lossy(&data[..data.len().min(512)]),
            "delivery"
        );
        if let Some(type_id) = header_str(props, TYPE_ID_HEADER)
            && type_id != JAVA_TYPE_ID
        {
            debug!(type_id = %type_id, "unexpected __TypeId__ header; decoding as Shipment anyway");
        }
        if let Some(ct) = props.content_type()
            && !ct.as_str().contains("json")
        {
            debug!(content_type = %ct, "non-JSON content type; decoding as JSON anyway");
        }
        match shipment::decode(data) {
            Ok(s) => {
                info!(
                    shipment_id = s.display_id(),
                    shipment_name = s.display_name(),
                    "Received shipment task: {}",
                    s.display_name()
                );
                self.spawner.spawn(&s);
                self.metrics.messages_processed.inc();
                Outcome::Ack(s)
            }
            Err(e) => {
                self.metrics
                    .messages_rejected
                    .with_label_values(&["invalid_message"])
                    .inc();
                let preview = String::from_utf8_lossy(&data[..data.len().min(256)]).into_owned();
                warn!(error = %e, body = %preview, "rejecting message that is not a valid Shipment");
                Outcome::Reject(e.to_string())
            }
        }
    }
}

fn header_str(props: &BasicProperties, name: &str) -> Option<String> {
    let headers = props.headers().as_ref()?;
    match headers.inner().get(name)? {
        AMQPValue::LongString(s) => Some(String::from_utf8_lossy(s.as_bytes()).into_owned()),
        AMQPValue::ShortString(s) => Some(s.as_str().to_string()),
        other => Some(format!("{other:?}")),
    }
}

/// Declare the queue, exchange and binding exactly like the Java services.
pub async fn declare_topology(channel: &lapin::Channel) -> Result<()> {
    channel
        .exchange_declare(
            EXCHANGE_NAME.into(),
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .context("declaring exchange shipping-task-exchange")?;
    channel
        .queue_declare(
            QUEUE_NAME.into(),
            QueueDeclareOptions {
                durable: false,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .context("declaring queue shipping-task")?;
    channel
        .queue_bind(
            QUEUE_NAME.into(),
            EXCHANGE_NAME.into(),
            ROUTING_KEY.into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .context("binding shipping-task to shipping-task-exchange")?;
    Ok(())
}

/// Run the consumer until `shutdown` turns true, reconnecting with
/// exponential backoff whenever the broker is unreachable or the connection
/// drops.
pub async fn run(
    cfg: RabbitConfig,
    handler: Arc<ShippingTaskHandler>,
    state: Arc<RabbitState>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut attempt: u32 = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let result = consume_once(
            &cfg,
            &handler,
            &state,
            &metrics,
            &mut shutdown,
            &mut attempt,
        )
        .await;
        state.set(false, &metrics);
        match result {
            Ok(()) => break, // clean shutdown
            Err(e) => {
                metrics.rabbitmq_connection_failures.inc();
                let delay = backoff_delay(cfg.retry_initial, cfg.retry_max, attempt);
                attempt = attempt.saturating_add(1);
                warn!(
                    target_broker = %cfg.display_target(),
                    error = format!("{e:#}"),
                    retry_in_ms = delay.as_millis() as u64,
                    "RabbitMQ unavailable; retrying"
                );
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = shutdown.changed() => {}
                }
            }
        }
    }
    info!("RabbitMQ consumer stopped");
}

async fn consume_once(
    cfg: &RabbitConfig,
    handler: &ShippingTaskHandler,
    state: &RabbitState,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    attempt: &mut u32,
) -> Result<()> {
    let props = ConnectionProperties::default().with_connection_name("queue-master".into());
    let conn = tokio::time::timeout(
        cfg.connect_timeout,
        Connection::connect(&cfg.amqp_uri(), props),
    )
    .await
    .map_err(|_| anyhow!("connection timed out after {:?}", cfg.connect_timeout))?
    .context("connecting to RabbitMQ")?;
    let mut events = conn.events_listener();

    let channel = conn.create_channel().await.context("creating channel")?;
    declare_topology(&channel).await?;
    channel
        .basic_qos(cfg.prefetch, BasicQosOptions::default())
        .await
        .context("setting prefetch")?;
    let tag = format!(
        "queue-master-{}-{}",
        std::env::var("HOSTNAME").unwrap_or_else(|_| "local".into()),
        std::process::id()
    );
    let mut consumer = channel
        .basic_consume(
            QUEUE_NAME.into(),
            tag.as_str().into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .context("starting consumer")?;

    state.set(true, metrics);
    metrics.rabbitmq_connections.inc();
    *attempt = 0;
    info!(target_broker = %cfg.display_target(), queue = QUEUE_NAME, consumer_tag = %tag, "Connected to RabbitMQ; consuming");

    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => {
                info!("Shutting down RabbitMQ consumer");
                let _ = conn.close(200, "queue-master shutting down".into()).await;
                return Ok(());
            }
            ev = events.next() => {
                if let Some(Event::Error(e)) = ev {
                    return Err(anyhow!(e).context("RabbitMQ connection error"));
                }
            }
            next = consumer.next() => match next {
                Some(Ok(delivery)) => process(handler, delivery).await?,
                Some(Err(e)) => return Err(anyhow!(e).context("consumer error")),
                None => return Err(anyhow!("consumer was cancelled by the broker")),
            },
        }
    }
}

async fn process(handler: &ShippingTaskHandler, delivery: Delivery) -> Result<()> {
    match handler.handle(&delivery.data, &delivery.properties) {
        Outcome::Ack(_) => delivery
            .ack(BasicAckOptions::default())
            .await
            .context("acking message")?,
        Outcome::Reject(_) => delivery
            .reject(BasicRejectOptions { requeue: false })
            .await
            .context("rejecting message")?,
    };
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lapin::types::{LongString, ShortString};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Recorder(Mutex<Vec<Shipment>>);
    impl Spawner for Recorder {
        fn spawn(&self, s: &Shipment) {
            self.0.lock().unwrap().push(s.clone());
        }
    }

    fn java_props() -> BasicProperties {
        let mut headers = FieldTable::default();
        headers.insert(
            ShortString::from(TYPE_ID_HEADER),
            AMQPValue::LongString(LongString::from(JAVA_TYPE_ID)),
        );
        BasicProperties::default()
            .with_content_type("application/json".into())
            .with_content_encoding("UTF-8".into())
            .with_delivery_mode(2)
            .with_headers(headers)
    }

    #[test]
    fn acks_java_shipment_and_spawns() {
        let rec = Arc::new(Recorder::default());
        let metrics = Arc::new(Metrics::new());
        let h = ShippingTaskHandler::new(rec.clone(), metrics.clone());
        let out = h.handle(br#"{"id":"o1","name":"c1"}"#, &java_props());
        let expected = Shipment {
            id: Some("o1".into()),
            name: Some("c1".into()),
        };
        assert_eq!(out, Outcome::Ack(expected.clone()));
        assert_eq!(*rec.0.lock().unwrap(), vec![expected]);
        assert_eq!(metrics.messages_received.get(), 1);
        assert_eq!(metrics.messages_processed.get(), 1);
        assert_eq!(
            header_str(&java_props(), TYPE_ID_HEADER).as_deref(),
            Some(JAVA_TYPE_ID)
        );
    }

    #[test]
    fn accepts_messages_without_headers() {
        let rec = Arc::new(Recorder::default());
        let h = ShippingTaskHandler::new(rec.clone(), Arc::new(Metrics::new()));
        assert!(matches!(
            h.handle(br#"{"id":"x","name":"y"}"#, &BasicProperties::default()),
            Outcome::Ack(_)
        ));
    }

    #[test]
    fn rejects_garbage_without_spawning() {
        let rec = Arc::new(Recorder::default());
        let metrics = Arc::new(Metrics::new());
        let h = ShippingTaskHandler::new(rec.clone(), metrics.clone());
        assert!(matches!(
            h.handle(b"\x00garbage", &java_props()),
            Outcome::Reject(_)
        ));
        assert!(rec.0.lock().unwrap().is_empty());
        assert_eq!(
            metrics
                .messages_rejected
                .with_label_values(&["invalid_message"])
                .get(),
            1
        );
    }
}
