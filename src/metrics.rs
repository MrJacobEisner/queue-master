//! Prometheus metrics, exposed on `/prometheus` (the path the Sock Shop
//! Prometheus config scrapes for queue-master) and `/metrics`.

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts, Registry,
    TextEncoder,
};

/// Value of the `service` label on `request_duration_seconds`.
pub const SERVICE_NAME: &str = "queue-master";

pub struct Metrics {
    registry: Registry,
    /// Sock Shop convention, shared by all services' Grafana dashboards.
    pub request_duration: HistogramVec,
    pub messages_received: IntCounter,
    pub messages_processed: IntCounter,
    pub messages_rejected: IntCounterVec,
    pub workers_spawned: IntCounter,
    pub worker_spawn_failures: IntCounterVec,
    pub workers_running: IntGauge,
    pub rabbitmq_connected: IntGauge,
    pub rabbitmq_connections: IntCounter,
    pub rabbitmq_connection_failures: IntCounter,
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();

        let request_duration = HistogramVec::new(
            HistogramOpts::new(
                "request_duration_seconds",
                "Time (in seconds) spent serving HTTP requests.",
            )
            .buckets(prometheus::DEFAULT_BUCKETS.to_vec()),
            &["service", "method", "route", "status_code"],
        )
        .expect("valid metric");
        let messages_received = IntCounter::new(
            "queue_master_messages_received_total",
            "Messages delivered from the shipping-task queue.",
        )
        .expect("valid metric");
        let messages_processed = IntCounter::new(
            "queue_master_shipments_processed_total",
            "Shipment tasks decoded, handled and acknowledged.",
        )
        .expect("valid metric");
        let messages_rejected = IntCounterVec::new(
            Opts::new(
                "queue_master_messages_rejected_total",
                "Messages rejected (not requeued) because they could not be handled.",
            ),
            &["reason"],
        )
        .expect("valid metric");
        let workers_spawned = IntCounter::new(
            "queue_master_workers_spawned_total",
            "Worker containers successfully started.",
        )
        .expect("valid metric");
        let worker_spawn_failures = IntCounterVec::new(
            Opts::new(
                "queue_master_worker_spawn_failures_total",
                "Worker containers that could not be started.",
            ),
            &["stage"],
        )
        .expect("valid metric");
        let workers_running = IntGauge::new(
            "queue_master_workers_running",
            "Worker containers currently running.",
        )
        .expect("valid metric");
        let rabbitmq_connected = IntGauge::new(
            "queue_master_rabbitmq_connected",
            "1 while the consumer holds an open RabbitMQ connection.",
        )
        .expect("valid metric");
        let rabbitmq_connections = IntCounter::new(
            "queue_master_rabbitmq_connections_total",
            "Successful RabbitMQ connections (including reconnects).",
        )
        .expect("valid metric");
        let rabbitmq_connection_failures = IntCounter::new(
            "queue_master_rabbitmq_connection_failures_total",
            "Failed RabbitMQ connection attempts and dropped connections.",
        )
        .expect("valid metric");

        for c in [
            Box::new(request_duration.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(messages_received.clone()),
            Box::new(messages_processed.clone()),
            Box::new(messages_rejected.clone()),
            Box::new(workers_spawned.clone()),
            Box::new(worker_spawn_failures.clone()),
            Box::new(workers_running.clone()),
            Box::new(rabbitmq_connected.clone()),
            Box::new(rabbitmq_connections.clone()),
            Box::new(rabbitmq_connection_failures.clone()),
        ] {
            registry.register(c).expect("unique metric");
        }

        #[cfg(target_os = "linux")]
        {
            let pc = prometheus::process_collector::ProcessCollector::for_self();
            let _ = registry.register(Box::new(pc));
        }

        Metrics {
            registry,
            request_duration,
            messages_received,
            messages_processed,
            messages_rejected,
            workers_spawned,
            worker_spawn_failures,
            workers_running,
            rabbitmq_connected,
            rabbitmq_connections,
            rabbitmq_connection_failures,
        }
    }

    /// Render all metrics in the Prometheus text exposition format.
    pub fn render(&self) -> String {
        let mut buf = Vec::new();
        TextEncoder::new()
            .encode(&self.registry.gather(), &mut buf)
            .expect("text encoding cannot fail");
        String::from_utf8(buf).expect("prometheus text is utf-8")
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_registered_metrics() {
        let m = Metrics::new();
        m.messages_received.inc();
        m.messages_rejected
            .with_label_values(&["invalid_json"])
            .inc();
        m.request_duration
            .with_label_values(&[SERVICE_NAME, "get", "/health", "200"])
            .observe(0.01);
        let text = m.render();
        assert!(text.contains("queue_master_messages_received_total 1"));
        assert!(text.contains(r#"queue_master_messages_rejected_total{reason="invalid_json"} 1"#));
        assert!(text.contains(
            r#"request_duration_seconds_count{method="get",route="/health",service="queue-master",status_code="200"} 1"#
        ));
        assert!(text.contains("queue_master_rabbitmq_connected 0"));
    }
}
