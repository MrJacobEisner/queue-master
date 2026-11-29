use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use lapin::ConnectionStatus;

use crate::metrics::Metrics;

/// Shared state between the HTTP server and the AMQP consumer.
#[derive(Clone)]
pub struct AppState {
    inner: Arc<Inner>,
}

struct Inner {
    port: u16,
    started: Instant,
    metrics: Metrics,
    amqp_status: Mutex<Option<ConnectionStatus>>,
    shipments_received: AtomicU64,
}

impl AppState {
    pub fn new(port: u16) -> Self {
        Self {
            inner: Arc::new(Inner {
                port,
                started: Instant::now(),
                metrics: Metrics::default(),
                amqp_status: Mutex::new(None),
                shipments_received: AtomicU64::new(0),
            }),
        }
    }

    pub fn port(&self) -> u16 {
        self.inner.port
    }

    pub fn uptime_millis(&self) -> u128 {
        self.inner.started.elapsed().as_millis()
    }

    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    pub fn set_amqp_status(&self, status: Option<ConnectionStatus>) {
        *self.inner.amqp_status.lock().unwrap() = status;
    }

    pub fn rabbitmq_connected(&self) -> bool {
        self.inner
            .amqp_status
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(ConnectionStatus::connected)
    }

    pub fn record_shipment(&self) {
        self.inner
            .shipments_received
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn shipments_received(&self) -> u64 {
        self.inner.shipments_received.load(Ordering::Relaxed)
    }
}
