use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use futures_util::StreamExt;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicQosOptions, BasicRejectOptions,
    ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable};
use lapin::{BasicProperties, Connection, ConnectionProperties, ExchangeKind};
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::config::RabbitConfig;
use crate::handler::{IncomingMessage, Outcome, ShippingTaskHandler};
use crate::metrics::Metrics;
use crate::shipment::TYPE_ID_HEADER;

/// Broker connectivity as reported by `/health`.
#[derive(Debug, Default)]
pub struct RabbitStatus {
    connected: AtomicBool,
}

impl RabbitStatus {
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub fn set_connected(&self, v: bool) {
        self.connected.store(v, Ordering::Relaxed);
    }
}

pub fn type_id_header(props: &BasicProperties) -> Option<String> {
    let headers = props.headers().as_ref()?;
    headers
        .inner()
        .iter()
        .find(|(k, _)| k.as_str() == TYPE_ID_HEADER)
        .map(|(_, v)| match v {
            AMQPValue::LongString(s) => String::from_utf8_lossy(s.as_bytes()).into_owned(),
            AMQPValue::ShortString(s) => s.as_str().to_owned(),
            other => format!("{other:?}"),
        })
}

enum SessionEnd {
    Shutdown,
    Lost(String),
}

/// Consumes until `shutdown` flips to true, reconnecting (and redeclaring the
/// topology, like Spring's `RabbitAdmin`) whenever the broker goes away.
pub async fn run(
    cfg: RabbitConfig,
    handler: Arc<ShippingTaskHandler>,
    status: Arc<RabbitStatus>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    static SESSION: AtomicU64 = AtomicU64::new(0);
    loop {
        let session = SESSION.fetch_add(1, Ordering::Relaxed);
        let end = session_once(&cfg, &handler, &status, &metrics, &mut shutdown, session).await;
        status.set_connected(false);
        metrics.rabbitmq_connected.set(0);
        match end {
            SessionEnd::Shutdown => {
                info!("consumer stopped");
                return;
            }
            SessionEnd::Lost(reason) => {
                metrics.rabbitmq_connection_failures.inc();
                warn!(
                    broker = %cfg.display_uri(),
                    retry_in_ms = cfg.retry_interval.as_millis() as u64,
                    "RabbitMQ unavailable: {reason}"
                );
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(cfg.retry_interval) => {}
            _ = shutdown.wait_for(|s| *s) => {
                info!("consumer stopped");
                return;
            }
        }
    }
}

async fn session_once(
    cfg: &RabbitConfig,
    handler: &ShippingTaskHandler,
    status: &RabbitStatus,
    metrics: &Metrics,
    shutdown: &mut watch::Receiver<bool>,
    session: u64,
) -> SessionEnd {
    if *shutdown.borrow() {
        return SessionEnd::Shutdown;
    }
    let props = ConnectionProperties::default().with_connection_name("queue-master".into());
    let uri = cfg.uri();
    let connect = Connection::connect(&uri, props);
    let conn = tokio::select! {
        r = tokio::time::timeout(cfg.connect_timeout, connect) => match r {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => return SessionEnd::Lost(format!("connect failed: {e}")),
            Err(_) => return SessionEnd::Lost(format!("connect timed out after {:?}", cfg.connect_timeout)),
        },
        _ = shutdown.wait_for(|s| *s) => return SessionEnd::Shutdown,
    };

    let setup = async {
        let ch = conn.create_channel().await?;
        ch.exchange_declare(
            cfg.exchange.as_str().into(),
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
        ch.queue_declare(
            cfg.queue.as_str().into(),
            QueueDeclareOptions {
                durable: false,
                exclusive: false,
                auto_delete: false,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
        ch.queue_bind(
            cfg.queue.as_str().into(),
            cfg.exchange.as_str().into(),
            cfg.routing_key.as_str().into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
        ch.basic_qos(cfg.prefetch, BasicQosOptions::default())
            .await?;
        let tag = format!("queue-master-{}-{session}", std::process::id());
        let consumer = ch
            .basic_consume(
                cfg.queue.as_str().into(),
                tag.as_str().into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;
        Ok::<_, lapin::Error>((ch, consumer))
    };
    let (channel, mut consumer) = match setup.await {
        Ok(v) => v,
        Err(e) => {
            let _ = conn.close(0, "setup failed".into()).await;
            return SessionEnd::Lost(format!("topology setup failed: {e}"));
        }
    };
    status.set_connected(true);
    metrics.rabbitmq_connected.set(1);
    info!(
        broker = %cfg.display_uri(),
        queue = %cfg.queue,
        exchange = %cfg.exchange,
        prefetch = cfg.prefetch,
        "connected to RabbitMQ, consuming"
    );

    let end = loop {
        let next = tokio::select! {
            n = consumer.next() => n,
            _ = shutdown.wait_for(|s| *s) => break SessionEnd::Shutdown,
        };
        let delivery = match next {
            Some(Ok(d)) => d,
            Some(Err(e)) => break SessionEnd::Lost(format!("consumer error: {e}")),
            None => break SessionEnd::Lost("consumer cancelled by broker".into()),
        };
        let type_id = type_id_header(&delivery.properties);
        let msg = IncomingMessage {
            body: &delivery.data,
            content_type: delivery
                .properties
                .content_type()
                .as_ref()
                .map(|s| s.as_str()),
            type_id: type_id.as_deref(),
            delivery_tag: delivery.delivery_tag,
            redelivered: delivery.redelivered,
        };
        let result = match handler.handle(&msg) {
            Outcome::Ack(_) => delivery.ack(BasicAckOptions::default()).await,
            Outcome::Reject => delivery.reject(BasicRejectOptions { requeue: false }).await,
        };
        if let Err(e) = result {
            metrics.ack_failures.inc();
            error!(delivery_tag = delivery.delivery_tag, error = %e, "failed to ack/reject delivery");
            break SessionEnd::Lost(format!("ack failed: {e}"));
        }
    };

    // Unacked deliveries are requeued by the broker when the channel closes.
    let _ = channel.close(200, "bye".into()).await;
    let _ = conn.close(200, "bye".into()).await;
    end
}

#[cfg(test)]
mod tests {
    use super::*;
    use lapin::types::{LongString, ShortString};

    #[test]
    fn reads_type_id_header_written_by_spring() {
        let mut headers = FieldTable::default();
        headers.insert(
            ShortString::from(TYPE_ID_HEADER),
            AMQPValue::LongString(LongString::from(crate::shipment::JAVA_TYPE_ID)),
        );
        let props = BasicProperties::default().with_headers(headers);
        assert_eq!(
            type_id_header(&props).as_deref(),
            Some(crate::shipment::JAVA_TYPE_ID)
        );
    }

    #[test]
    fn missing_headers_are_fine() {
        assert_eq!(type_id_header(&BasicProperties::default()), None);
        let props = BasicProperties::default().with_headers(FieldTable::default());
        assert_eq!(type_id_header(&props), None);
    }
}
