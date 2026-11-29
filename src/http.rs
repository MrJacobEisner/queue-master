//! HTTP endpoints: `/health`, `/prometheus` and `/metrics`.

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{MatchedPath, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;

use crate::consumer::RabbitState;
use crate::metrics::{Metrics, SERVICE_NAME};

#[derive(Clone)]
pub struct AppState {
    pub metrics: Arc<Metrics>,
    pub rabbit: Arc<RabbitState>,
}

/// One entry of the `/health` response (Java `HealthCheck`).
#[derive(Debug, Serialize, PartialEq)]
pub struct HealthCheck {
    pub service: String,
    pub status: String,
    /// `yyyy-MM-dd'T'HH:mm:ss.SSSXXX` in UTC, e.g. `2026-11-29T00:33:20.060Z`.
    pub date: String,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct Health {
    pub health: Vec<HealthCheck>,
}

pub fn format_date(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Build the health document. As in Java the HTTP status is always 200 and
/// the broker entry reads `err` when the broker cannot be reached.
pub fn health_report(rabbit_ok: bool, now: DateTime<Utc>) -> Health {
    let date = format_date(now);
    Health {
        health: vec![
            HealthCheck {
                service: "queue-master".into(),
                status: "OK".into(),
                date: date.clone(),
            },
            HealthCheck {
                service: "queue-master-rabbitmq".into(),
                status: if rabbit_ok { "OK" } else { "err" }.into(),
                date,
            },
        ],
    }
}

async fn health(State(st): State<AppState>) -> Json<Health> {
    Json(health_report(st.rabbit.is_connected(), Utc::now()))
}

async fn prometheus(State(st): State<AppState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        st.metrics.render(),
    )
}

async fn track(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let start = Instant::now();
    let method = req.method().as_str().to_ascii_lowercase();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "unmatched".into());
    let resp = next.run(req).await;
    st.metrics
        .request_duration
        .with_label_values(&[SERVICE_NAME, &method, &route, resp.status().as_str()])
        .observe(start.elapsed().as_secs_f64());
    resp
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/prometheus", get(prometheus))
        .route("/metrics", get(prometheus))
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(middleware::from_fn_with_state(state.clone(), track))
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use chrono::TimeZone;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn state() -> AppState {
        AppState {
            metrics: Arc::new(Metrics::new()),
            rabbit: Arc::new(RabbitState::default()),
        }
    }

    async fn get_body(app: Router, path: &str) -> (StatusCode, String, Option<String>) {
        let resp = app
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap().to_string());
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap(), ct)
    }

    #[test]
    fn date_format_matches_java() {
        let t = Utc.with_ymd_and_hms(2026, 11, 29, 0, 33, 20).unwrap()
            + chrono::Duration::milliseconds(60);
        assert_eq!(format_date(t), "2026-11-29T00:33:20.060Z");
    }

    #[test]
    fn health_json_shape_matches_java() {
        let t = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let json = serde_json::to_string(&health_report(true, t)).unwrap();
        assert_eq!(
            json,
            r#"{"health":[{"service":"queue-master","status":"OK","date":"2026-01-02T03:04:05.000Z"},{"service":"queue-master-rabbitmq","status":"OK","date":"2026-01-02T03:04:05.000Z"}]}"#
        );
        assert_eq!(health_report(false, t).health[1].status, "err");
    }

    #[tokio::test]
    async fn health_endpoint_reports_broker_down() {
        let (status, body, ct) = get_body(router(state()), "/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(ct.as_deref(), Some("application/json"));
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["health"].as_array().unwrap().len(), 2);
        assert_eq!(v["health"][0]["service"], "queue-master");
        assert_eq!(v["health"][0]["status"], "OK");
        assert_eq!(v["health"][1]["service"], "queue-master-rabbitmq");
        assert_eq!(v["health"][1]["status"], "err");
    }

    #[tokio::test]
    async fn prometheus_and_metrics_endpoints() {
        let st = state();
        let app = router(st.clone());
        let _ = get_body(app.clone(), "/health").await;
        for path in ["/prometheus", "/metrics"] {
            let (status, body, ct) = get_body(app.clone(), path).await;
            assert_eq!(status, StatusCode::OK);
            assert!(ct.unwrap().starts_with("text/plain; version=0.0.4"));
            assert!(body.contains("queue_master_messages_received_total 0"));
            assert!(body.contains(
                r#"request_duration_seconds_count{method="get",route="/health",service="queue-master",status_code="200"} 1"#
            ));
        }
        let (status, _, _) = get_body(app, "/nope").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
