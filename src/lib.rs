//! Sock Shop queue-master: consumes `shipping-task` messages published by the
//! shipping service and (optionally) spawns a worker container per shipment.

pub mod config;
pub mod consumer;
pub mod http;
pub mod metrics;
pub mod shipment;
pub mod spawner;

use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;

use crate::config::Config;
use crate::consumer::{RabbitState, ShippingTaskHandler};
use crate::metrics::Metrics;
use crate::spawner::{DockerSpawner, DockerSpawnerHandle, NoopSpawner, Spawner};

/// Run the service until `shutdown` turns true.
pub async fn run(
    cfg: Config,
    listener: TcpListener,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let metrics = Arc::new(Metrics::new());
    let rabbit = Arc::new(RabbitState::default());

    let docker = if cfg.workers.enabled {
        let d = DockerSpawner::new(cfg.workers.clone(), metrics.clone());
        d.probe().await;
        Some(d)
    } else {
        info!("Worker spawning disabled (set SPAWN_WORKERS=true to enable)");
        None
    };
    let spawner: Arc<dyn Spawner> = match &docker {
        Some(d) => Arc::new(DockerSpawnerHandle(d.clone())),
        None => Arc::new(NoopSpawner),
    };
    let handler = Arc::new(ShippingTaskHandler::new(spawner, metrics.clone()));

    let consumer = tokio::spawn(consumer::run(
        cfg.rabbit.clone(),
        handler,
        rabbit.clone(),
        metrics.clone(),
        shutdown.clone(),
    ));

    let app = http::router(http::AppState {
        metrics: metrics.clone(),
        rabbit,
    });
    info!(addr = %listener.local_addr()?, "HTTP server listening");
    let mut http_shutdown = shutdown.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = http_shutdown.wait_for(|v| *v).await;
        })
        .await
        .context("HTTP server failed")?;

    let _ = consumer.await;
    if let Some(d) = docker {
        d.shutdown().await;
    }
    info!("queue-master stopped");
    Ok(())
}
