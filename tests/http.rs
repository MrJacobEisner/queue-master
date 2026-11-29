use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use queue_master::{http::router, state::AppState};
use serde_json::Value;
use tower::ServiceExt;

async fn call(
    state: &AppState,
    method: &str,
    uri: &str,
) -> (StatusCode, axum::http::HeaderMap, String) {
    let res = router(state.clone())
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let headers = res.headers().clone();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, headers, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn health_reports_rabbitmq_err_when_disconnected() {
    let state = AppState::new(80);
    let (status, headers, body) = call(&state, "GET", "/health").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["content-type"], "application/json;charset=UTF-8");
    assert_eq!(headers["x-application-context"], "application:80");
    let v: Value = serde_json::from_str(&body).unwrap();
    let checks = v["health"].as_array().unwrap();
    assert_eq!(checks.len(), 2);
    assert_eq!(checks[0]["service"], "queue-master");
    assert_eq!(checks[0]["status"], "OK");
    assert_eq!(checks[1]["service"], "queue-master-rabbitmq");
    assert_eq!(checks[1]["status"], "err");
    let date = checks[0]["date"].as_str().unwrap();
    assert_eq!(date.len(), "2016-11-29T00:34:38.213Z".len());
    assert!(date.ends_with('Z'));
}

#[tokio::test]
async fn wrong_method_is_405_with_allow_header() {
    let state = AppState::new(80);
    let (status, headers, body) = call(&state, "POST", "/health").await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers["allow"], "GET");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["status"], 405);
    assert_eq!(v["error"], "Method Not Allowed");
    assert_eq!(v["message"], "Request method 'POST' not supported");
    assert_eq!(v["path"], "/health");
}

#[tokio::test]
async fn unknown_path_is_spring_style_404() {
    let state = AppState::new(80);
    let (status, headers, body) = call(&state, "GET", "/foo").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        headers["content-type"],
        "application/hal+json;charset=UTF-8"
    );
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["status"], 404);
    assert_eq!(v["error"], "Not Found");
    assert_eq!(v["message"], "No message available");
    assert_eq!(v["path"], "/foo");
    assert!(v["timestamp"].is_i64());
}

#[tokio::test]
async fn prometheus_and_metrics_track_requests() {
    let state = AppState::new(80);
    call(&state, "GET", "/health").await;
    call(&state, "GET", "/health").await;
    call(&state, "GET", "/missing").await;

    let (status, headers, text) = call(&state, "GET", "/prometheus").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers["content-type"],
        "text/plain; version=0.0.4;charset=utf-8"
    );
    assert!(text.contains("counter_status_200_health 2.0\n"), "{text}");
    assert!(
        text.contains("counter_status_404_star_star 1.0\n"),
        "{text}"
    );
    assert!(
        text.contains("# TYPE gauge_response_health gauge\n"),
        "{text}"
    );

    let (status, _, body) = call(&state, "GET", "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["counter.status.200.health"], 2);
    assert_eq!(v["counter.status.200.prometheus"], 1);
    assert!(v["processors"].as_u64().unwrap() >= 1);
    assert!(v["uptime"].is_u64());
}

#[tokio::test]
async fn info_is_empty_object() {
    let state = AppState::new(80);
    let (status, _, body) = call(&state, "GET", "/info").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "{}");
}

#[tokio::test]
async fn health_aliases_match_spring_mvc_matching() {
    let state = AppState::new(80);
    for uri in ["/health/", "/health.json"] {
        let (status, _, body) = call(&state, "GET", uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}");
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["health"].as_array().unwrap().len(), 2, "{uri}");
    }
    let (_, _, prom) = call(&state, "GET", "/prometheus").await;
    assert!(prom.contains("counter_status_200_health 2"), "{prom}");
}
