use queue_master::{router, run_consumer, AppState, Config};
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_env()?.with_args(std::env::args().skip(1))?;
    let state = Arc::new(AppState::default());
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", config.port)).await?;
    println!("queue-master listening on {}", config.port);
    let consumer = tokio::spawn(run_consumer(config, state.clone()));
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            #[cfg(unix)]
            {
                let mut terminate =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .expect("install SIGTERM handler");
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {},
                    _ = terminate.recv() => {},
                }
            }
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    consumer.abort();
    Ok(())
}
