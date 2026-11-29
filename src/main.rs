use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use queue_master::config::Config;
use queue_master::consumer::{self, RabbitStatus};
use queue_master::handler::ShippingTaskHandler;
use queue_master::http::{router, AppState};
use queue_master::metrics::Metrics;
use queue_master::spawner::{DockerSpawner, NoopSpawner, WorkerSpawner};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(false)
        .with_target(false)
        .init();

    let cfg = Config::from_env().context("invalid configuration")?;
    info!(port = cfg.port, rabbit = ?cfg.rabbit, worker = ?cfg.worker, "starting queue-master");

    let metrics = Arc::new(Metrics::new());
    let rabbit_status = Arc::new(RabbitStatus::default());

    let docker = DockerSpawner::init(&cfg.worker, metrics.clone()).await;
    let spawner: Arc<dyn WorkerSpawner> = match &docker {
        Some(d) => Arc::new(d.clone()),
        None => Arc::new(NoopSpawner),
    };
    let handler = Arc::new(ShippingTaskHandler::new(metrics.clone(), spawner));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let consumer = tokio::spawn(consumer::run(
        cfg.rabbit.clone(),
        handler,
        rabbit_status.clone(),
        metrics.clone(),
        shutdown_rx.clone(),
    ));

    let listener = TcpListener::bind(("0.0.0.0", cfg.port))
        .await
        .with_context(|| format!("binding port {}", cfg.port))?;
    info!(port = cfg.port, "HTTP server listening");

    tokio::spawn(async move {
        wait_for_signal().await;
        info!("shutdown signal received");
        let _ = shutdown_tx.send(true);
    });

    let app = router(AppState {
        metrics,
        rabbit: rabbit_status,
    });
    let mut rx = shutdown_rx.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = rx.wait_for(|s| *s).await;
        })
        .await
        .context("HTTP server failed")?;

    if tokio::time::timeout(Duration::from_secs(10), consumer)
        .await
        .is_err()
    {
        warn!("consumer did not stop within 10s");
    }
    if let Some(d) = docker {
        d.shutdown(Duration::from_secs(10)).await;
    }
    info!("bye");
    Ok(())
}

async fn wait_for_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}
