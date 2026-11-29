use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use prometheus::{Encoder, IntCounter, IntGauge, Registry, TextEncoder};
use serde_json::{Map, Number, Value};

/// Content type the Java `PrometheusMvcEndpoint` produces.
pub const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4;charset=utf-8";

pub struct Metrics {
    registry: Registry,
    pub shipments_received: IntCounter,
    pub messages_rejected: IntCounter,
    pub ack_failures: IntCounter,
    pub workers_spawned: IntCounter,
    pub worker_spawn_failures: IntCounter,
    pub worker_spawns_skipped: IntCounter,
    pub workers_running: IntGauge,
    pub rabbitmq_connected: IntGauge,
    pub rabbitmq_connection_failures: IntCounter,
    http: Mutex<HttpStats>,
    started: Instant,
}

/// Spring Boot actuator style request metrics (`counter.status.<code>.<route>`
/// and `gauge.response.<route>` in milliseconds), which the Java service
/// exported on both `/metrics` and `/prometheus`.
#[derive(Default)]
struct HttpStats {
    status_counts: BTreeMap<(u16, String), u64>,
    last_response_ms: BTreeMap<String, f64>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        let counter = |name: &str, help: &str| {
            let c = IntCounter::new(name, help).expect("valid metric");
            registry
                .register(Box::new(c.clone()))
                .expect("unique metric");
            c
        };
        let gauge = |name: &str, help: &str| {
            let g = IntGauge::new(name, help).expect("valid metric");
            registry
                .register(Box::new(g.clone()))
                .expect("unique metric");
            g
        };
        let m = Self {
            shipments_received: counter(
                "queue_master_shipments_received_total",
                "Shipping tasks decoded and acknowledged",
            ),
            messages_rejected: counter(
                "queue_master_messages_rejected_total",
                "Malformed messages rejected without requeue",
            ),
            ack_failures: counter(
                "queue_master_ack_failures_total",
                "Deliveries whose ack/reject could not be sent to the broker",
            ),
            workers_spawned: counter(
                "queue_master_workers_spawned_total",
                "Worker containers successfully started",
            ),
            worker_spawn_failures: counter(
                "queue_master_worker_spawn_failures_total",
                "Worker containers that failed to be created or started",
            ),
            worker_spawns_skipped: counter(
                "queue_master_worker_spawns_skipped_total",
                "Worker spawns skipped because the spawn backlog was full",
            ),
            workers_running: gauge(
                "queue_master_workers_running",
                "Worker containers currently alive",
            ),
            rabbitmq_connected: gauge(
                "queue_master_rabbitmq_connected",
                "1 while the consumer holds an open RabbitMQ connection",
            ),
            rabbitmq_connection_failures: counter(
                "queue_master_rabbitmq_connection_failures_total",
                "Failed or lost RabbitMQ consumer sessions",
            ),
            http: Mutex::new(HttpStats::default()),
            started: Instant::now(),
            registry,
        };
        #[cfg(target_os = "linux")]
        {
            let pc = prometheus::process_collector::ProcessCollector::for_self();
            let _ = m.registry.register(Box::new(pc));
        }
        m
    }

    pub fn record_http(&self, route: &str, status: u16, elapsed: Duration) {
        let mut http = self.http.lock().unwrap_or_else(|e| e.into_inner());
        *http
            .status_counts
            .entry((status, route.to_string()))
            .or_insert(0) += 1;
        http.last_response_ms
            .insert(route.to_string(), elapsed.as_secs_f64() * 1000.0);
    }

    pub fn render_prometheus(&self) -> String {
        let mut buf = Vec::new();
        let _ = TextEncoder::new().encode(&self.registry.gather(), &mut buf);
        let mut out = String::from_utf8(buf).unwrap_or_default();

        let http = self.http.lock().unwrap_or_else(|e| e.into_inner());
        let mut family = |name: String, kind: &str, value: f64| {
            let name = sanitize(&name);
            out.push_str(&format!(
                "# HELP {name} {name}\n# TYPE {name} {kind}\n{name} {}\n",
                fmt_f64(value)
            ));
        };
        for ((status, route), count) in &http.status_counts {
            family(
                format!("counter.status.{status}.{route}"),
                "counter",
                *count as f64,
            );
        }
        for (route, ms) in &http.last_response_ms {
            family(format!("gauge.response.{route}"), "gauge", *ms);
        }
        out
    }

    /// Spring Boot 1.x `/metrics` style flat JSON object.
    pub fn render_json(&self) -> Map<String, Value> {
        let mut m = Map::new();
        let proc_status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        let field = |key: &str| -> Option<u64> {
            proc_status
                .lines()
                .find(|l| l.starts_with(key))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        };
        let uptime = self.started.elapsed().as_millis() as u64;
        if let Some(rss_kb) = field("VmRSS:") {
            m.insert("mem".into(), rss_kb.into());
        }
        m.insert(
            "processors".into(),
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
                .into(),
        );
        m.insert("instance.uptime".into(), uptime.into());
        m.insert("uptime".into(), uptime.into());
        if let Some(load) = std::fs::read_to_string("/proc/loadavg").ok().and_then(|s| {
            s.split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
        }) {
            m.insert("systemload.average".into(), f64_value(load));
        }
        if let Some(threads) = field("Threads:") {
            m.insert("threads".into(), threads.into());
        }

        let http = self.http.lock().unwrap_or_else(|e| e.into_inner());
        for (route, ms) in &http.last_response_ms {
            m.insert(format!("gauge.response.{route}"), f64_value(*ms));
        }
        for ((status, route), count) in &http.status_counts {
            m.insert(format!("counter.status.{status}.{route}"), (*count).into());
        }
        drop(http);

        m.insert(
            "counter.shipments.received".into(),
            self.shipments_received.get().into(),
        );
        m.insert(
            "counter.messages.rejected".into(),
            self.messages_rejected.get().into(),
        );
        m.insert(
            "counter.workers.spawned".into(),
            self.workers_spawned.get().into(),
        );
        m.insert(
            "counter.workers.spawn-failures".into(),
            self.worker_spawn_failures.get().into(),
        );
        m.insert(
            "gauge.workers.running".into(),
            self.workers_running.get().into(),
        );
        m.insert(
            "gauge.rabbitmq.connected".into(),
            self.rabbitmq_connected.get().into(),
        );
        m
    }
}

fn f64_value(v: f64) -> Value {
    Number::from_f64(v).map_or(Value::Null, Value::Number)
}

fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Java's Prometheus client prints doubles with a decimal point (`1.0`).
fn fmt_f64(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{v:.1}")
    } else {
        v.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_output_contains_custom_and_spring_style_metrics() {
        let m = Metrics::new();
        m.shipments_received.inc();
        m.record_http("health", 200, Duration::from_millis(3));
        m.record_http("health", 200, Duration::from_millis(5));
        m.record_http("star-star", 404, Duration::from_millis(1));
        let out = m.render_prometheus();
        assert!(
            out.contains("queue_master_shipments_received_total 1\n"),
            "{out}"
        );
        assert!(out
            .contains("# TYPE counter_status_200_health counter\ncounter_status_200_health 2.0\n"));
        assert!(out.contains("counter_status_404_star_star 1.0\n"));
        assert!(out.contains("# TYPE gauge_response_health gauge\n"));
    }

    #[test]
    fn json_output_uses_spring_keys() {
        let m = Metrics::new();
        m.record_http("health", 200, Duration::from_millis(2));
        m.messages_rejected.inc();
        let j = m.render_json();
        assert_eq!(j["counter.status.200.health"], 1);
        assert!(j["gauge.response.health"].is_number());
        assert_eq!(j["counter.messages.rejected"], 1);
        assert!(j["uptime"].is_number());
        assert!(j["processors"].as_u64().unwrap() >= 1);
    }

    #[test]
    fn double_formatting() {
        assert_eq!(fmt_f64(1.0), "1.0");
        assert_eq!(fmt_f64(2.5), "2.5");
        assert_eq!(
            sanitize("gauge.response.star-star"),
            "gauge_response_star_star"
        );
    }
}
