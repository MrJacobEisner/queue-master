use std::io::IsTerminal;

use queue_master::{amqp, config::Config, http, state::AppState};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_ansi(std::io::stdout().is_terminal())
        .init();

    let cfg = match Config::from_env_and_args() {
        Ok(cfg) => cfg,
        Err(e) => {
            error!("{e}");
            std::process::exit(2);
        }
    };

    let state = AppState::new(cfg.port);
    info!(
        "Connecting to RabbitMQ at {}:{}",
        cfg.rabbitmq_host, cfg.rabbitmq_port
    );
    tokio::spawn(amqp::run(cfg.amqp_uri(), state.clone()));

    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", cfg.port)).await {
        Ok(l) => l,
        Err(e) => {
            error!("Cannot bind port {}: {e}", cfg.port);
            std::process::exit(1);
        }
    };
    info!("queue-master listening on port {}", cfg.port);
    if let Err(e) = axum::serve(listener, http::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        error!("HTTP server error: {e}");
        std::process::exit(1);
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("Shutting down");
}
