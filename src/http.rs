use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, MethodRouter};
use axum::Router;
use serde::Serialize;
use serde_json::{json, Value};

use crate::consumer::RabbitStatus;
use crate::metrics::{Metrics, PROMETHEUS_CONTENT_TYPE};

const JSON_UTF8: &str = "application/json;charset=UTF-8";

/// Routes served, as Spring actuator metric names (`/x` and `/x.json`).
const ROUTES: &[&str] = &["health", "prometheus", "metrics", "info"];

#[derive(Clone)]
pub struct AppState {
    pub metrics: Arc<Metrics>,
    pub rabbit: Arc<RabbitStatus>,
}

pub fn router(state: AppState) -> Router {
    let routes: [(&str, MethodRouter<AppState>); 4] = [
        ("health", get(health)),
        ("prometheus", get(prometheus)),
        ("metrics", get(metrics_json)),
        ("info", get(info)),
    ];
    let mut r = Router::new();
    for (name, handler) in routes {
        let handler = handler.fallback(method_not_allowed);
        r = r
            .route(&format!("/{name}"), handler.clone())
            .route(&format!("/{name}.json"), handler);
    }
    r.fallback(not_found)
        .layer(middleware::from_fn_with_state(state.clone(), track))
        .with_state(state)
}

/// Spring Boot names request metrics after the matched pattern; unmatched
/// paths are reported as `star-star` (from `/**`).
pub fn route_key(path: &str) -> &'static str {
    let p = path.trim_start_matches('/');
    let p = p.strip_suffix(".json").unwrap_or(p);
    ROUTES
        .iter()
        .find(|r| **r == p)
        .copied()
        .unwrap_or("star-star")
}

async fn track(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let key = route_key(req.uri().path());
    let start = Instant::now();
    let resp = next.run(req).await;
    st.metrics
        .record_http(key, resp.status().as_u16(), start.elapsed());
    resp
}

fn json_response(status: StatusCode, body: &Value) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, HeaderValue::from_static(JSON_UTF8))],
        body.to_string(),
    )
        .into_response()
}

/// Same shape as Java's `HealthCheckController`: always HTTP 200, the broker
/// entry reports `err` when there is no live connection.
async fn health(State(st): State<AppState>) -> Response {
    let now = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    let rabbit = if st.rabbit.is_connected() {
        "OK"
    } else {
        "err"
    };
    let body = HealthResponse {
        health: [
            HealthCheck {
                service: "queue-master",
                status: "OK",
                date: &now,
            },
            HealthCheck {
                service: "queue-master-rabbitmq",
                status: rabbit,
                date: &now,
            },
        ],
    };
    (
        [(header::CONTENT_TYPE, HeaderValue::from_static(JSON_UTF8))],
        serde_json::to_string(&body).unwrap_or_default(),
    )
        .into_response()
}

/// Field order matches the Java `HealthCheck` entity (service, status, date).
#[derive(Serialize)]
struct HealthCheck<'a> {
    service: &'static str,
    status: &'static str,
    date: &'a str,
}

#[derive(Serialize)]
struct HealthResponse<'a> {
    health: [HealthCheck<'a>; 2],
}

async fn prometheus(State(st): State<AppState>) -> Response {
    (
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE),
        )],
        st.metrics.render_prometheus(),
    )
        .into_response()
}

async fn metrics_json(State(st): State<AppState>) -> Response {
    json_response(StatusCode::OK, &Value::Object(st.metrics.render_json()))
}

async fn info() -> Response {
    json_response(StatusCode::OK, &json!({}))
}

fn error_body(status: StatusCode, message: String, path: &str) -> Value {
    json!({
        "timestamp": chrono::Utc::now().timestamp_millis(),
        "status": status.as_u16(),
        "error": status.canonical_reason().unwrap_or(""),
        "message": message,
        "path": path,
    })
}

async fn not_found(uri: Uri) -> Response {
    let s = StatusCode::NOT_FOUND;
    json_response(s, &error_body(s, "No message available".into(), uri.path()))
}

async fn method_not_allowed(method: Method, uri: Uri) -> Response {
    let s = StatusCode::METHOD_NOT_ALLOWED;
    let mut resp = json_response(
        s,
        &error_body(
            s,
            format!("Request method '{method}' not supported"),
            uri.path(),
        ),
    );
    resp.headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
    resp
}

#[cfg(test)]
mod tests {
    use super::route_key;

    #[test]
    fn route_keys() {
        assert_eq!(route_key("/health"), "health");
        assert_eq!(route_key("/health.json"), "health");
        assert_eq!(route_key("/prometheus"), "prometheus");
        assert_eq!(route_key("/"), "star-star");
        assert_eq!(route_key("/env"), "star-star");
    }
}
