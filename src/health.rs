//! `GET /health` — Sock Shop style health payload including RabbitMQ.

use std::sync::Arc;

use axum::{extract::State, Json};
use chrono::{SecondsFormat, Utc};
use serde::Serialize;

use crate::consumer::AmqpState;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthCheck {
    /// Service identifier (JSON: `serviceName` per migration contract).
    pub service_name: String,
    pub status: String,
    pub time: String,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub health: Vec<HealthCheck>,
}

fn now_iso() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub async fn health_handler(State(amqp): State<Arc<AmqpState>>) -> Json<HealthResponse> {
    let time = now_iso();
    let app = HealthCheck {
        service_name: "queue-master".into(),
        status: "OK".into(),
        time: time.clone(),
    };

    let rabbit_status = if amqp.is_connected().await {
        "OK"
    } else {
        "err"
    };

    let rabbit = HealthCheck {
        service_name: "queue-master-rabbitmq".into(),
        status: rabbit_status.into(),
        time,
    };

    Json(HealthResponse {
        health: vec![app, rabbit],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_json_shape() {
        let h = HealthCheck {
            service_name: "queue-master".into(),
            status: "OK".into(),
            time: "2026-01-01T00:00:00.000Z".into(),
        };
        let v = serde_json::to_value(&h).unwrap();
        assert_eq!(v["serviceName"], "queue-master");
        assert_eq!(v["status"], "OK");
        assert!(v.get("time").is_some());
    }
}
