use std::{
    env,
    error::Error,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};

use axum::{extract::State, http::header, routing::get, Json, Router};
use chrono::{SecondsFormat, Utc};
use futures_util::StreamExt;
use lapin::{options::*, types::FieldTable, Connection, ConnectionProperties, ExchangeKind};
use serde::Deserialize;
use serde_json::{json, Value};

const QUEUE: &str = "shipping-task";
const EXCHANGE: &str = "shipping-task-exchange";

#[derive(Default)]
struct Status {
    connected: AtomicBool,
    acknowledged: AtomicU64,
    rejected: AtomicU64,
}

#[derive(Deserialize)]
struct Shipment {
    id: Option<String>,
    name: Option<String>,
}

async fn health(State(status): State<Arc<Status>>) -> Json<Value> {
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let broker = if status.connected.load(Relaxed) {
        "OK"
    } else {
        "err"
    };
    Json(json!({
        "health": [
            {"service": "queue-master", "status": "OK", "date": now},
            {"service": "queue-master-rabbitmq", "status": broker, "date": now},
        ],
    }))
}

async fn prometheus(
    State(status): State<Arc<Status>>,
) -> ([(header::HeaderName, &'static str); 1], String) {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        format!(
            "# HELP queue_master_rabbitmq_connected Whether the consumer is connected to RabbitMQ.\n\
             # TYPE queue_master_rabbitmq_connected gauge\n\
             queue_master_rabbitmq_connected {}\n\
             # HELP queue_master_shipments_acknowledged_total Number of acknowledged shipping tasks.\n\
             # TYPE queue_master_shipments_acknowledged_total counter\n\
             queue_master_shipments_acknowledged_total {}\n\
             # HELP queue_master_shipments_rejected_total Number of rejected shipping tasks.\n\
             # TYPE queue_master_shipments_rejected_total counter\n\
             queue_master_shipments_rejected_total {}\n",
            u8::from(status.connected.load(Relaxed)),
            status.acknowledged.load(Relaxed),
            status.rejected.load(Relaxed),
        ),
    )
}

async fn consume(uri: &str, status: &Status) -> Result<(), Box<dyn Error + Send + Sync>> {
    let properties = ConnectionProperties::default()
        .with_executor(tokio_executor_trait::Tokio::current())
        .with_reactor(tokio_reactor_trait::Tokio);
    let connection =
        tokio::time::timeout(Duration::from_secs(5), Connection::connect(uri, properties))
            .await??;
    let channel = connection.create_channel().await?;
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
        .queue_declare(QUEUE, QueueDeclareOptions::default(), FieldTable::default())
        .await?;
    channel
        .queue_bind(
            QUEUE,
            EXCHANGE,
            QUEUE,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    channel.basic_qos(1, BasicQosOptions::default()).await?;
    let mut consumer = channel
        .basic_consume(
            QUEUE,
            "",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;
    status.connected.store(true, Relaxed);

    while let Some(delivery) = consumer.next().await {
        let delivery = delivery?;
        match serde_json::from_slice::<Shipment>(&delivery.data) {
            Ok(shipment) => {
                delivery.ack(BasicAckOptions::default()).await?;
                println!(
                    "Acknowledged shipment task: id={:?} name={:?}",
                    shipment.id, shipment.name
                );
                status.acknowledged.fetch_add(1, Relaxed);
            }
            Err(error) => {
                eprintln!("Invalid shipment task: {error}");
                delivery
                    .reject(BasicRejectOptions { requeue: false })
                    .await?;
                status.rejected.fetch_add(1, Relaxed);
            }
        }
    }

    connection.close(200, "consumer stream closed").await?;
    Ok(())
}

async fn run_consumer(uri: String, status: Arc<Status>) {
    loop {
        let result = consume(&uri, &status).await;
        status.connected.store(false, Relaxed);
        if let Err(error) = result {
            eprintln!("RabbitMQ consumer disconnected: {error}");
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let port: u16 = env::args()
        .find_map(|arg| arg.strip_prefix("--port=").map(str::to_owned))
        .or_else(|| env::var("PORT").ok())
        .unwrap_or_else(|| "8080".into())
        .parse()?;
    let uri =
        env::var("AMQP_URL").unwrap_or_else(|_| "amqp://guest:guest@rabbitmq:5672/%2f".into());
    let status = Arc::new(Status::default());
    let app = Router::new()
        .route("/health", get(health))
        .route("/prometheus", get(prometheus))
        .with_state(status.clone());
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    let consumer = tokio::spawn(run_consumer(uri, status));

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("install SIGTERM handler");
            tokio::select! {
                _ = terminate.recv() => {},
                _ = tokio::signal::ctrl_c() => {},
            }
        })
        .await?;
    consumer.abort();
    Ok(())
}
