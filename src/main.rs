mod config;
mod consumer;
mod health;
mod metrics;
mod shipment;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{routing::get, Router};
use tower_http::trace::TraceLayer;
use tracing::{error, info};

use crate::config::Config;
use crate::consumer::{spawn_consumer, AmqpState};
use crate::health::health_handler;
use crate::metrics::metrics_handler;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "queue_master=info,tower_http=info".into()),
        )
        .init();

    let config = Config::from_env_and_args();
    info!(
        port = config.port,
        rabbitmq_host = %config.rabbitmq_host,
        "starting queue-master"
    );

    let amqp = Arc::new(AmqpState::new(config.amqp_uri()));
    spawn_consumer(amqp.clone());

    let app = Router::new()
        .route("/health", get(health_handler))
        .route("/prometheus", get(metrics_handler))
        .route("/metrics", get(metrics_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(amqp);

    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap_or_else(|e| {
            error!("failed to bind {}: {}", addr, e);
            std::process::exit(1);
        });

    info!("listening on {}", addr);
    axum::serve(listener, app).await.unwrap_or_else(|e| {
        error!("server error: {}", e);
        std::process::exit(1);
    });
}
