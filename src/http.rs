use std::time::Instant;

use axum::{
    Router,
    body::Body,
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, Uri, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{MethodRouter, get},
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{Map, Value, json};

use crate::state::AppState;

const JSON: &str = "application/json;charset=UTF-8";
const HAL_JSON: &str = "application/hal+json;charset=UTF-8";
const PROMETHEUS_TEXT: &str = "text/plain; version=0.0.4;charset=utf-8";

pub const SERVICE_NAME: &str = "queue-master";
pub const RABBITMQ_SERVICE_NAME: &str = "queue-master-rabbitmq";

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct HealthCheck {
    pub service: String,
    pub status: String,
    pub date: String,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct Health {
    pub health: Vec<HealthCheck>,
}

/// Jackson `@JsonFormat(pattern="yyyy-MM-dd'T'HH:mm:ss.SSSXXX")` in UTC, e.g.
/// `2016-11-29T00:34:38.213Z`.
pub fn format_date(date: DateTime<Utc>) -> String {
    date.to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub fn health_report(rabbitmq_ok: bool, now: DateTime<Utc>) -> Health {
    let date = format_date(now);
    let check = |service: &str, ok: bool| HealthCheck {
        service: service.into(),
        status: if ok { "OK" } else { "err" }.into(),
        date: date.clone(),
    };
    Health {
        health: vec![
            check(SERVICE_NAME, true),
            check(RABBITMQ_SERVICE_NAME, rabbitmq_ok),
        ],
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", only_get(get(health)))
        .route("/health/", only_get(get(health)))
        .route("/health.json", only_get(get(health)))
        .route("/metrics", only_get(get(metrics)))
        .route("/metrics.json", only_get(get(metrics)))
        .route("/prometheus", only_get(get(prometheus)))
        .route("/info", only_get(get(info)))
        .route("/info.json", only_get(get(info)))
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(state.clone(), track))
        .with_state(state)
}

fn only_get(route: MethodRouter<AppState>) -> MethodRouter<AppState> {
    route.fallback(method_not_allowed)
}

/// Metric name suffix for a request, following Spring Boot's `MetricFilter`.
pub fn metric_suffix(path: &str, status: StatusCode) -> &'static str {
    if status == StatusCode::METHOD_NOT_ALLOWED {
        return "unmapped";
    }
    match path {
        "/health" | "/health/" | "/health.json" => "health",
        "/metrics" | "/metrics.json" => "metrics",
        "/prometheus" => "prometheus",
        "/info" | "/info.json" => "info",
        _ => "star-star",
    }
}

async fn track(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let started = Instant::now();
    let path = req.uri().path().to_owned();
    let mut response = next.run(req).await;
    let millis = started.elapsed().as_millis() as f64;
    state.metrics().record(
        response.status().as_u16(),
        metric_suffix(&path, response.status()),
        millis,
    );
    if let Ok(v) = HeaderValue::from_str(&format!("application:{}", state.port())) {
        response.headers_mut().insert("X-Application-Context", v);
    }
    response
}

fn json_response(
    status: StatusCode,
    content_type: &'static str,
    body: &impl Serialize,
) -> Response {
    let bytes = serde_json::to_vec(body).unwrap_or_default();
    (
        status,
        [(header::CONTENT_TYPE, content_type)],
        Body::from(bytes),
    )
        .into_response()
}

async fn health(State(state): State<AppState>) -> Response {
    json_response(
        StatusCode::OK,
        JSON,
        &health_report(state.rabbitmq_connected(), Utc::now()),
    )
}

async fn info() -> Response {
    json_response(StatusCode::OK, JSON, &json!({}))
}

async fn prometheus(State(state): State<AppState>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, PROMETHEUS_TEXT)],
        state.metrics().render_prometheus(),
    )
        .into_response()
}

async fn metrics(State(state): State<AppState>) -> Response {
    let mut map = Map::new();
    let uptime = state.uptime_millis() as u64;
    map.insert("processors".into(), Value::from(num_processors()));
    map.insert("uptime".into(), Value::from(uptime));
    map.insert("instance.uptime".into(), Value::from(uptime));
    if let Some(load) = load_average() {
        map.insert("systemload.average".into(), Value::from(load));
    }
    if let Some(status) = read_proc("/proc/self/status") {
        if let Some(rss) = proc_status_field(&status, "VmRSS:") {
            map.insert("mem".into(), Value::from(rss));
        }
        if let Some(threads) = proc_status_field(&status, "Threads:") {
            map.insert("threads".into(), Value::from(threads));
        }
    }
    map.insert(
        "shipments.received".into(),
        Value::from(state.shipments_received()),
    );
    state.metrics().extend_json(&mut map);
    json_response(StatusCode::OK, JSON, &Value::Object(map))
}

fn error_body(status: StatusCode, message: String, path: &str) -> Value {
    json!({
        "timestamp": Utc::now().timestamp_millis(),
        "status": status.as_u16(),
        "error": status.canonical_reason().unwrap_or_default(),
        "message": message,
        "path": path,
    })
}

async fn not_found(uri: Uri) -> Response {
    let status = StatusCode::NOT_FOUND;
    json_response(
        status,
        HAL_JSON,
        &error_body(status, "No message available".into(), uri.path()),
    )
}

async fn method_not_allowed(method: Method, uri: Uri) -> Response {
    let status = StatusCode::METHOD_NOT_ALLOWED;
    let body = error_body(
        status,
        format!("Request method '{method}' not supported"),
        uri.path(),
    );
    let mut response = json_response(status, JSON, &body);
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET"));
    response
}

fn num_processors() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

fn read_proc(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

fn load_average() -> Option<f64> {
    read_proc("/proc/loadavg")?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

fn proc_status_field(status: &str, field: &str) -> Option<u64> {
    status
        .lines()
        .find_map(|l| l.strip_prefix(field))?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn date_format_matches_jackson_pattern() {
        let d = Utc.with_ymd_and_hms(2016, 11, 29, 0, 34, 38).unwrap()
            + chrono::Duration::milliseconds(213);
        assert_eq!(format_date(d), "2016-11-29T00:34:38.213Z");
        let d0 = Utc.with_ymd_and_hms(2016, 1, 2, 3, 4, 5).unwrap();
        assert_eq!(format_date(d0), "2016-01-02T03:04:05.000Z");
    }

    #[test]
    fn health_json_shape_matches_java() {
        let d = Utc.with_ymd_and_hms(2016, 11, 29, 0, 34, 38).unwrap();
        let body = serde_json::to_string(&health_report(false, d)).unwrap();
        assert_eq!(
            body,
            r#"{"health":[{"service":"queue-master","status":"OK","date":"2016-11-29T00:34:38.000Z"},{"service":"queue-master-rabbitmq","status":"err","date":"2016-11-29T00:34:38.000Z"}]}"#
        );
    }

    #[test]
    fn metric_suffixes() {
        assert_eq!(metric_suffix("/health", StatusCode::OK), "health");
        assert_eq!(metric_suffix("/metrics.json", StatusCode::OK), "metrics");
        assert_eq!(metric_suffix("/nope", StatusCode::NOT_FOUND), "star-star");
        assert_eq!(
            metric_suffix("/health", StatusCode::METHOD_NOT_ALLOWED),
            "unmapped"
        );
    }

    #[test]
    fn parses_proc_status() {
        let s = "Name:\tqueue-master\nVmRSS:\t  4321 kB\nThreads:\t7\n";
        assert_eq!(proc_status_field(s, "VmRSS:"), Some(4321));
        assert_eq!(proc_status_field(s, "Threads:"), Some(7));
        assert_eq!(proc_status_field(s, "Missing:"), None);
    }
}
