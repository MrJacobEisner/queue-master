//! Prometheus scrape endpoints (`/prometheus` and `/metrics`).

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use lazy_static::lazy_static;
use prometheus::{Encoder, IntCounter, Opts, Registry, TextEncoder};

lazy_static! {
    pub static ref REGISTRY: Registry = Registry::new();
    pub static ref SHIPMENTS_CONSUMED: IntCounter = IntCounter::with_opts(Opts::new(
        "queue_master_shipments_consumed_total",
        "Number of shipping-task messages successfully consumed"
    ))
    .expect("metric");
    pub static ref SHIPMENTS_FAILED: IntCounter = IntCounter::with_opts(Opts::new(
        "queue_master_shipments_failed_total",
        "Number of shipping-task messages that failed to deserialize or process"
    ))
    .expect("metric");
}

pub fn init_metrics() {
    let _ = REGISTRY.register(Box::new(SHIPMENTS_CONSUMED.clone()));
    let _ = REGISTRY.register(Box::new(SHIPMENTS_FAILED.clone()));
}

pub async fn metrics_handler() -> Response {
    let encoder = TextEncoder::new();
    let metric_families = REGISTRY.gather();
    let mut buffer = Vec::new();
    if encoder.encode(&metric_families, &mut buffer).is_err() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to encode metrics",
        )
            .into_response();
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, encoder.format_type())],
        buffer,
    )
        .into_response()
}
