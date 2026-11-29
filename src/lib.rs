use axum::{
    extract::{OriginalUri, State},
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::{SecondsFormat, Utc};
use futures_lite::StreamExt;
use lapin::{
    options::*, types::FieldTable, Channel, Connection, ConnectionProperties, ExchangeKind,
};
use serde::{Deserialize, Serialize};
use std::{
    env,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

pub const QUEUE: &str = "shipping-task";
pub const EXCHANGE: &str = "shipping-task-exchange";

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub host: String,
    pub rabbit_port: u16,
    pub username: String,
    pub password: String,
    pub vhost: String,
}

impl Config {
    pub fn from_env() -> Result<Self, Box<dyn std::error::Error>> {
        let port = env::var("PORT").unwrap_or_else(|_| "80".into());
        let host = env::var("SPRING_RABBITMQ_HOST")
            .or_else(|_| env::var("RABBITMQ_HOST"))
            .unwrap_or_else(|_| "rabbitmq".into());
        Ok(Self {
            port: port.parse()?,
            host,
            rabbit_port: env::var("RABBITMQ_PORT")
                .unwrap_or_else(|_| "5672".into())
                .parse()?,
            username: env::var("RABBITMQ_USERNAME").unwrap_or_else(|_| "guest".into()),
            password: env::var("RABBITMQ_PASSWORD").unwrap_or_else(|_| "guest".into()),
            vhost: env::var("RABBITMQ_VHOST").unwrap_or_else(|_| "/".into()),
        })
    }

    pub fn with_args(
        mut self,
        args: impl IntoIterator<Item = String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        for arg in args {
            if let Some(value) = arg.strip_prefix("--port=") {
                self.port = value.parse()?;
            } else if let Some(value) = arg.strip_prefix("--spring.rabbitmq.host=") {
                self.host = value.into();
            } else {
                return Err(format!("Unsupported argument: {arg}").into());
            }
        }
        Ok(self)
    }

    pub async fn connect(&self) -> lapin::Result<Connection> {
        // Use structured connection parameters; never log credentials.
        let uri = lapin::uri::AMQPUri {
            authority: lapin::uri::AMQPAuthority {
                userinfo: lapin::uri::AMQPUserInfo {
                    username: self.username.clone(),
                    password: self.password.clone(),
                },
                host: self.host.clone(),
                port: self.rabbit_port,
            },
            vhost: self.vhost.clone(),
            ..Default::default()
        };
        Connection::connect_uri(
            uri,
            ConnectionProperties::default()
                .with_executor(tokio_executor_trait::Tokio::current())
                .with_reactor(tokio_reactor_trait::Tokio),
        )
        .await
    }
}

#[derive(Default)]
pub struct AppState {
    pub connected: AtomicBool,
    pub processed: AtomicU64,
    pub rejected: AtomicU64,
    pub health_requests: AtomicU64,
}

fn default_id() -> Option<String> {
    Some(uuid::Uuid::new_v4().to_string())
}
fn default_name() -> Option<String> {
    Some(String::new())
}

/// Jackson's no-argument Shipment constructor supplies a UUID and an empty name.
/// Explicit nulls remain null and unknown fields are ignored.
#[derive(Debug, Deserialize, Serialize)]
pub struct Shipment {
    #[serde(default = "default_id")]
    pub id: Option<String>,
    #[serde(default = "default_name")]
    pub name: Option<String>,
}

#[derive(Serialize)]
struct Health {
    service: &'static str,
    status: &'static str,
    date: String,
}

#[derive(Serialize)]
struct HealthResponse {
    health: [Health; 2],
}

async fn health(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.health_requests.fetch_add(1, Ordering::Relaxed);
    let date = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    (
        [(header::CONTENT_TYPE, "application/json;charset=UTF-8")],
        Json(HealthResponse {
            health: [
                Health {
                    service: "queue-master",
                    status: "OK",
                    date: date.clone(),
                },
                Health {
                    service: "queue-master-rabbitmq",
                    status: if state.connected.load(Ordering::Acquire) {
                        "OK"
                    } else {
                        "err"
                    },
                    date,
                },
            ],
        }),
    )
}

async fn prometheus(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4;charset=utf-8",
        )],
        format!(
            "# HELP queue_master_rabbitmq_connected RabbitMQ consumer connection status\n\
             # TYPE queue_master_rabbitmq_connected gauge\nqueue_master_rabbitmq_connected {}\n\
             # HELP queue_master_shipments_total Successfully acknowledged shipments\n\
             # TYPE queue_master_shipments_total counter\nqueue_master_shipments_total {}\n\
             # HELP queue_master_rejected_total Invalid messages rejected without requeue\n\
             # TYPE queue_master_rejected_total counter\nqueue_master_rejected_total {}\n\
             # HELP counter_status_200_health counter_status_200_health\n\
             # TYPE counter_status_200_health counter\ncounter_status_200_health {}\n",
            u8::from(state.connected.load(Ordering::Acquire)),
            state.processed.load(Ordering::Relaxed),
            state.rejected.load(Ordering::Relaxed),
            state.health_requests.load(Ordering::Relaxed),
        ),
    )
}

async fn metrics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/json;charset=UTF-8")],
        Json(serde_json::json!({
            "queue.master.rabbitmq.connected": u8::from(state.connected.load(Ordering::Acquire)),
            "queue.master.shipments": state.processed.load(Ordering::Relaxed),
            "queue.master.rejected": state.rejected.load(Ordering::Relaxed),
            "counter.status.200.health": state.health_requests.load(Ordering::Relaxed),
        })),
    )
}

#[derive(Serialize)]
struct HttpError {
    timestamp: i64,
    status: u16,
    error: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    exception: Option<&'static str>,
    message: String,
    path: String,
}

async fn not_found(OriginalUri(uri): OriginalUri) -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "application/hal+json;charset=UTF-8")],
        Json(HttpError {
            timestamp: Utc::now().timestamp_millis(),
            status: 404,
            error: "Not Found",
            exception: None,
            message: "No message available".into(),
            path: uri.path().into(),
        }),
    )
        .into_response()
}

async fn method_not_allowed(method: Method, OriginalUri(uri): OriginalUri) -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        [
            (header::CONTENT_TYPE, "application/json;charset=UTF-8"),
            (header::ALLOW, "GET"),
        ],
        Json(HttpError {
            timestamp: Utc::now().timestamp_millis(),
            status: 405,
            error: "Method Not Allowed",
            exception: Some("org.springframework.web.HttpRequestMethodNotSupportedException"),
            message: format!("Request method '{method}' not supported"),
            path: uri.path().into(),
        }),
    )
        .into_response()
}

async fn options() -> impl IntoResponse {
    (StatusCode::OK, [(header::ALLOW, "GET,HEAD")])
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health).options(options))
        .route("/prometheus", get(prometheus).options(options))
        .route("/metrics", get(metrics).options(options))
        .fallback(not_found)
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(state)
}

pub async fn declare(channel: &Channel) -> lapin::Result<()> {
    channel
        .queue_declare(QUEUE, QueueDeclareOptions::default(), FieldTable::default())
        .await?;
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
        .queue_bind(
            QUEUE,
            EXCHANGE,
            QUEUE,
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    Ok(())
}

async fn consume(config: &Config, state: &AppState) -> lapin::Result<()> {
    let connection = tokio::time::timeout(Duration::from_secs(5), config.connect())
        .await
        .map_err(|_| {
            lapin::Error::IOError(Arc::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "RabbitMQ connection timed out",
            )))
        })??;
    let channel = connection.create_channel().await?;
    declare(&channel).await?;
    channel.basic_qos(1, BasicQosOptions::default()).await?;
    let mut consumer = channel
        .basic_consume(
            QUEUE,
            "queue-master",
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;
    state.connected.store(true, Ordering::Release);
    while let Some(delivery) = consumer.next().await {
        let delivery = delivery?;
        // Java's type header identifies this same Shipment DTO. Deliberately do
        // not dynamically load classes: both Java and Rust publishers work.
        match parse_shipment(&delivery.data) {
            Ok(shipment) => {
                println!(
                    "Received shipment task: {}",
                    shipment.name.as_deref().unwrap_or("null")
                );
                delivery.ack(BasicAckOptions::default()).await?;
                state.processed.fetch_add(1, Ordering::Relaxed);
            }
            Err(error) => {
                eprintln!("Invalid Shipment JSON; rejecting without requeue: {error}");
                delivery
                    .reject(BasicRejectOptions { requeue: false })
                    .await?;
                state.rejected.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    Ok(())
}

pub fn parse_shipment(data: &[u8]) -> Result<Shipment, serde_json::Error> {
    let value: serde_json::Value = serde_json::from_slice(data)?;
    if !value.is_object() {
        return Err(<serde_json::Error as serde::de::Error>::custom(
            "Shipment must be a JSON object",
        ));
    }
    serde_json::from_value(value)
}

pub async fn run_consumer(config: Config, state: Arc<AppState>) {
    loop {
        if let Err(error) = consume(&config, &state).await {
            eprintln!("RabbitMQ consumer disconnected: {error}");
        }
        state.connected.store(false, Ordering::Release);
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_shipment_format() {
        let shipment: Shipment =
            serde_json::from_str(r#"{"id":"123","name":"customer","extra":true}"#).unwrap();
        assert_eq!(shipment.id.as_deref(), Some("123"));
        assert_eq!(shipment.name.as_deref(), Some("customer"));
    }

    #[test]
    fn jackson_constructor_defaults_and_nulls() {
        let shipment: Shipment = serde_json::from_str("{}").unwrap();
        assert!(uuid::Uuid::parse_str(shipment.id.as_ref().unwrap()).is_ok());
        assert_eq!(shipment.name.as_deref(), Some(""));
        let nulls: Shipment = serde_json::from_str(r#"{"id":null,"name":null}"#).unwrap();
        assert!(nulls.id.is_none() && nulls.name.is_none());
    }

    #[test]
    fn invalid_message_is_not_a_shipment() {
        for input in ["not json", "null", "[]", r#"{"name":{}}"#] {
            assert!(parse_shipment(input.as_bytes()).is_err());
        }
    }

    #[test]
    fn java_style_port_argument_overrides_configuration() {
        let config = Config::from_env()
            .unwrap()
            .with_args(vec![
                "--port=18409".into(),
                "--spring.rabbitmq.host=test-broker".into(),
            ])
            .unwrap();
        assert_eq!(config.port, 18409);
        assert_eq!(config.host, "test-broker");
        assert!(config
            .clone()
            .with_args(vec!["--port=invalid".into()])
            .is_err());
        assert!(config.with_args(vec!["--unknown".into()]).is_err());
    }
}
