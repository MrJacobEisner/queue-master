use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::{Map, Number, Value};

/// Request metrics in the same shape Spring Boot 1.4 actuator's `MetricFilter`
/// produced: `counter.status.<code>.<path>` (request count) and
/// `gauge.response.<path>` (last response time in ms).
#[derive(Default)]
pub struct Metrics {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    counters: BTreeMap<(u16, String), u64>,
    gauges: BTreeMap<String, f64>,
}

impl Metrics {
    pub fn record(&self, status: u16, suffix: &str, millis: f64) {
        let mut inner = self.inner.lock().unwrap();
        *inner
            .counters
            .entry((status, suffix.to_string()))
            .or_insert(0) += 1;
        inner.gauges.insert(suffix.to_string(), millis);
    }

    pub fn counter(&self, status: u16, suffix: &str) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner
            .counters
            .get(&(status, suffix.to_string()))
            .copied()
            .unwrap_or(0)
    }

    /// Prometheus text exposition format 0.0.4, as served on `/prometheus`.
    pub fn render_prometheus(&self) -> String {
        let inner = self.inner.lock().unwrap();
        let mut out = String::new();
        for (suffix, value) in &inner.gauges {
            write_sample(
                &mut out,
                &format!("gauge_response_{}", sanitize(suffix)),
                "gauge",
                *value,
            );
        }
        for ((status, suffix), value) in &inner.counters {
            let name = format!("counter_status_{status}_{}", sanitize(suffix));
            write_sample(&mut out, &name, "counter", *value as f64);
        }
        out
    }

    /// Adds `counter.status.*` and `gauge.response.*` entries to the `/metrics` JSON.
    pub fn extend_json(&self, map: &mut Map<String, Value>) {
        let inner = self.inner.lock().unwrap();
        for (suffix, value) in &inner.gauges {
            if let Some(n) = Number::from_f64(*value) {
                map.insert(format!("gauge.response.{suffix}"), Value::Number(n));
            }
        }
        for ((status, suffix), value) in &inner.counters {
            map.insert(
                format!("counter.status.{status}.{suffix}"),
                Value::from(*value),
            );
        }
    }
}

fn write_sample(out: &mut String, name: &str, kind: &str, value: f64) {
    out.push_str(&format!(
        "# HELP {name} {name}\n# TYPE {name} {kind}\n{name} {value:?}\n"
    ));
}

/// Same sanitisation as the Java `PrometheusMetricWriter`: `[^a-zA-Z0-9_]` -> `_`.
pub fn sanitize(name: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_matches_java() {
        assert_eq!(sanitize("star-star"), "star_star");
        assert_eq!(
            sanitize("counter.status.200.health"),
            "counter_status_200_health"
        );
    }

    #[test]
    fn prometheus_output_matches_spring_naming() {
        let m = Metrics::default();
        m.record(200, "health", 67.0);
        m.record(200, "health", 3.0);
        m.record(404, "star-star", 2.0);
        let text = m.render_prometheus();
        assert!(
            text.contains(
                "# TYPE counter_status_200_health counter\ncounter_status_200_health 2.0\n"
            )
        );
        assert!(text.contains("# HELP gauge_response_health gauge_response_health\n"));
        assert!(text.contains("gauge_response_health 3.0\n"));
        assert!(text.contains("counter_status_404_star_star 1.0\n"));
        assert_eq!(m.counter(200, "health"), 2);
    }

    #[test]
    fn json_output_uses_dotted_names() {
        let m = Metrics::default();
        m.record(405, "unmapped", 1.0);
        let mut map = Map::new();
        m.extend_json(&mut map);
        assert_eq!(map["counter.status.405.unmapped"], Value::from(1));
        assert_eq!(map["gauge.response.unmapped"], Value::from(1.0));
    }
}
