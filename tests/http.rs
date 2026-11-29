use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use queue_master::consumer::RabbitStatus;
use queue_master::http::{router, AppState};
use queue_master::metrics::Metrics;
use serde_json::Value;
use tower::ServiceExt;

fn state() -> AppState {
    AppState {
        metrics: Arc::new(Metrics::new()),
        rabbit: Arc::new(RabbitStatus::default()),
    }
}

async fn call(
    st: &AppState,
    method: Method,
    uri: &str,
) -> (StatusCode, String, String, Option<String>) {
    let resp = router(st.clone())
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    let allow = resp
        .headers()
        .get(header::ALLOW)
        .map(|v| v.to_str().unwrap().to_string());
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, ct, String::from_utf8(body.to_vec()).unwrap(), allow)
}

fn is_java_date(s: &str) -> bool {
    // yyyy-MM-dd'T'HH:mm:ss.SSSXXX in UTC, e.g. 2026-11-29T00:40:03.213Z
    let b = s.as_bytes();
    s.len() == 24
        && b[4] == b'-'
        && b[7] == b'-'
        && b[10] == b'T'
        && b[13] == b':'
        && b[16] == b':'
        && b[19] == b'.'
        && b[23] == b'Z'
        && s.chars()
            .enumerate()
            .all(|(i, c)| [4, 7, 10, 13, 16, 19, 23].contains(&i) || c.is_ascii_digit())
}

#[tokio::test]
async fn health_matches_java_shape() {
    let st = state();
    let (status, ct, body, _) = call(&st, Method::GET, "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, "application/json;charset=UTF-8");
    assert!(
        body.starts_with(r#"{"health":[{"service":"queue-master","status":"OK","date":""#),
        "{body}"
    );
    let v: Value = serde_json::from_str(&body).unwrap();
    let obj = v.as_object().unwrap();
    assert_eq!(obj.len(), 1);
    let checks = v["health"].as_array().unwrap();
    assert_eq!(checks.len(), 2);
    assert_eq!(checks[0]["service"], "queue-master");
    assert_eq!(checks[0]["status"], "OK");
    assert_eq!(checks[1]["service"], "queue-master-rabbitmq");
    assert_eq!(checks[1]["status"], "err");
    for c in checks {
        assert_eq!(c.as_object().unwrap().len(), 3);
        assert!(is_java_date(c["date"].as_str().unwrap()), "{}", c["date"]);
    }

    st.rabbit.set_connected(true);
    let (_, _, body, _) = call(&st, Method::GET, "/health.json").await;
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["health"][1]["status"], "OK");
}

#[tokio::test]
async fn prometheus_endpoint() {
    let st = state();
    st.metrics.shipments_received.inc_by(3);
    call(&st, Method::GET, "/health").await;
    let (status, ct, body, _) = call(&st, Method::GET, "/prometheus").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, "text/plain; version=0.0.4;charset=utf-8");
    assert!(
        body.contains("queue_master_shipments_received_total 3"),
        "{body}"
    );
    assert!(body.contains("counter_status_200_health 1.0"), "{body}");
    assert!(
        body.contains("# TYPE gauge_response_health gauge"),
        "{body}"
    );
}

#[tokio::test]
async fn metrics_endpoint_is_spring_style_json() {
    let st = state();
    call(&st, Method::GET, "/health").await;
    let (status, ct, body, _) = call(&st, Method::GET, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct, "application/json;charset=UTF-8");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["counter.status.200.health"], 1);
    assert!(v["uptime"].is_number());
    assert!(v["counter.shipments.received"].is_number());
}

#[tokio::test]
async fn info_is_empty_object() {
    let (status, _, body, _) = call(&state(), Method::GET, "/info").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "{}");
}

#[tokio::test]
async fn unknown_path_gives_spring_error_json() {
    let st = state();
    let (status, ct, body, _) = call(&st, Method::GET, "/env").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(ct, "application/json;charset=UTF-8");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["status"], 404);
    assert_eq!(v["error"], "Not Found");
    assert_eq!(v["message"], "No message available");
    assert_eq!(v["path"], "/env");
    assert!(v["timestamp"].is_i64());
    assert!(st
        .metrics
        .render_prometheus()
        .contains("counter_status_404_star_star 1.0"));
}

#[tokio::test]
async fn wrong_method_gives_405() {
    let (status, _, body, allow) = call(&state(), Method::POST, "/health").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(allow.as_deref(), Some("GET, HEAD"));
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["message"], "Request method 'POST' not supported");
    assert_eq!(v["path"], "/health");
}
