use std::error::Error;
use std::future::Future;
use std::io::Write;
use std::time::Duration;

use amqprs::{
    callbacks::{DefaultChannelCallback, DefaultConnectionCallback},
    channel::{
        BasicAckArguments, BasicConsumeArguments, BasicNackArguments, BasicQosArguments, Channel,
        ExchangeDeclareArguments, QueueBindArguments, QueueDeclareArguments,
    },
    connection::{Connection, OpenConnectionArguments},
};
use tracing::{error, info, warn};

use crate::config::Config;
use crate::shipment::Shipment;
use crate::state::AppState;

pub const QUEUE: &str = "shipping-task";
pub const EXCHANGE: &str = "shipping-task-exchange";
pub const ROUTING_KEY: &str = "shipping-task";

/// Spring AMQP `SimpleMessageListenerContainer` defaults: 5s recovery interval
/// and a prefetch of 1.
const RECOVERY_INTERVAL: Duration = Duration::from_secs(5);
/// Upper bound for every broker round trip, so a half-open connection can
/// never wedge the consumer.
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const HEARTBEAT_SECS: u16 = 30;
const PREFETCH: u16 = 1;

type BoxError = Box<dyn Error + Send + Sync>;

async fn rpc<T, E>(what: &str, fut: impl Future<Output = Result<T, E>>) -> Result<T, BoxError>
where
    E: Into<BoxError>,
{
    match tokio::time::timeout(RPC_TIMEOUT, fut).await {
        Ok(r) => r.map_err(Into::into),
        Err(_) => Err(format!("timed out waiting for RabbitMQ ({what})").into()),
    }
}

pub fn connection_args(cfg: &Config) -> OpenConnectionArguments {
    OpenConnectionArguments::new(
        &cfg.rabbitmq_host,
        cfg.rabbitmq_port,
        &cfg.rabbitmq_username,
        &cfg.rabbitmq_password,
    )
    .heartbeat(HEARTBEAT_SECS)
    .connection_name("queue-master")
    .finish()
}

/// Declares the same topology as the Java `RabbitMqConfiguration`: a
/// non-durable `shipping-task` queue bound to the durable topic exchange
/// `shipping-task-exchange` with routing key `shipping-task`.
pub async fn declare_topology(channel: &Channel) -> Result<(), BoxError> {
    rpc(
        "exchange.declare",
        channel.exchange_declare(
            ExchangeDeclareArguments::new(EXCHANGE, "topic")
                .durable(true)
                .finish(),
        ),
    )
    .await?;
    rpc(
        "queue.declare",
        channel.queue_declare(QueueDeclareArguments::new(QUEUE)),
    )
    .await?;
    rpc(
        "queue.bind",
        channel.queue_bind(QueueBindArguments::new(QUEUE, EXCHANGE, ROUTING_KEY)),
    )
    .await
}

/// Consumes shipping tasks forever, reconnecting after failures.
pub async fn run(cfg: Config, state: AppState) {
    let args = connection_args(&cfg);
    loop {
        if let Err(e) = consume(&args, &state).await {
            error!(
                "RabbitMQ consumer failed: {e}; retrying in {}s",
                RECOVERY_INTERVAL.as_secs()
            );
        }
        state.set_rabbitmq_connected(false);
        tokio::time::sleep(RECOVERY_INTERVAL).await;
    }
}

async fn consume(args: &OpenConnectionArguments, state: &AppState) -> Result<(), BoxError> {
    let conn = rpc("connect", Connection::open(args)).await?;
    rpc(
        "register callback",
        conn.register_callback(DefaultConnectionCallback),
    )
    .await?;
    state.set_rabbitmq_connected(true);

    let channel = rpc("channel.open", conn.open_channel(None)).await?;
    rpc(
        "register callback",
        channel.register_callback(DefaultChannelCallback),
    )
    .await?;
    rpc(
        "basic.qos",
        channel.basic_qos(BasicQosArguments::new(0, PREFETCH, false)),
    )
    .await?;
    declare_topology(&channel).await?;
    let (_tag, mut rx) = rpc(
        "basic.consume",
        channel.basic_consume_rx(BasicConsumeArguments::new(QUEUE, "")),
    )
    .await?;
    info!("Consuming from queue {QUEUE}");

    let mut liveness = tokio::time::interval(RECOVERY_INTERVAL);
    loop {
        tokio::select! {
            msg = rx.recv() => match msg {
                Some(msg) => {
                    let Some(deliver) = msg.deliver else { continue };
                    let body = msg.content.unwrap_or_default();
                    handle_delivery(&channel, deliver.delivery_tag(), &body, state).await?;
                }
                None => return Err("consumer was cancelled".into()),
            },
            _ = conn.listen_network_io_failure() => {
                return Err("connection to RabbitMQ lost".into());
            }
            _ = liveness.tick() => {
                if !conn.is_open() || !channel.is_open() {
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
    // Best effort, like Java's `System.out`: a failed write must not stop consumption.
    let _ = writeln!(std::io::stdout().lock(), "{}", shipment.log_line());
    state.record_shipment();
    Ok(shipment)
}

async fn handle_delivery(
    channel: &Channel,
    tag: u64,
    body: &[u8],
    state: &AppState,
) -> Result<(), BoxError> {
    match handle_payload(body, state) {
        Ok(_) => {
            rpc(
                "basic.ack",
                channel.basic_ack(BasicAckArguments::new(tag, false)),
            )
            .await
        }
        Err(e) => {
            warn!("Rejecting message that is not a valid Shipment: {e}");
            rpc(
                "basic.nack",
                channel.basic_nack(BasicNackArguments::new(tag, false, false)),
            )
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

    #[tokio::test]
    async fn rpc_times_out_instead_of_hanging() {
        tokio::time::pause();
        let never = std::future::pending::<Result<(), BoxError>>();
        let err = rpc("test", never).await.unwrap_err();
        assert!(err.to_string().contains("timed out"));
    }
}
