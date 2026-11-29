use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use queue_master::{router, AppState};
use std::sync::{atomic::Ordering, Arc};
use tower::ServiceExt;

#[tokio::test]
async fn health_preserves_java_contract() {
    let state = Arc::new(AppState::default());
    let app = router(state.clone());
    for connected in [false, true] {
        state.connected.store(connected, Ordering::Release);
        let response = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.headers()["content-type"],
            "application/json;charset=UTF-8"
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["health"][0]["service"], "queue-master");
        assert_eq!(value["health"][0]["status"], "OK");
        assert_eq!(value["health"][1]["service"], "queue-master-rabbitmq");
        assert_eq!(
            value["health"][1]["status"],
            if connected { "OK" } else { "err" }
        );
        let date = value["health"][0]["date"].as_str().unwrap();
        chrono::DateTime::parse_from_rfc3339(date).unwrap();
        assert_eq!(date.len(), 24);
    }
}

#[tokio::test]
async fn prometheus_is_text() {
    for path in ["/prometheus"] {
        let response = router(Arc::default())
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert!(response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain"));
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8_lossy(&body).contains("queue_master_shipments_total 0"));
    }
}

#[tokio::test]
async fn actuator_metrics_are_json() {
    let response = router(Arc::default())
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-type"],
        "application/json;charset=UTF-8"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["queue.master.shipments"], 0);
}
#[tokio::test]
async fn missing_route_has_spring_error_shape() {
    let response = router(Arc::default())
        .oneshot(Request::get("/missing").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["path"], "/missing");
    assert_eq!(value["error"], "Not Found");
}

#[tokio::test]
async fn http_methods_preserve_spring_contract() {
    let app = router(Arc::default());
    for (method, status, allow) in [
        ("HEAD", 200, None),
        ("OPTIONS", 200, Some("GET,HEAD")),
        ("POST", 405, Some("GET")),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(
            response.headers().get("allow").map(|h| h.to_str().unwrap()),
            allow
        );
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        if method == "POST" {
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["message"], "Request method 'POST' not supported");
            assert_eq!(
                body["exception"],
                "org.springframework.web.HttpRequestMethodNotSupportedException"
            );
        } else {
            assert!(bytes.is_empty());
        }
    }
}

#[tokio::test]
async fn rabbitmq_consumes_java_headers_and_rust_json() {
    if std::env::var("TEST_RABBITMQ").as_deref() != Ok("1") {
        eprintln!("Set TEST_RABBITMQ=1 to exercise a real RabbitMQ broker");
        return;
    }
    use lapin::{options::*, types::*, BasicProperties};
    use queue_master::{declare, run_consumer, Config, EXCHANGE, QUEUE};
    let config = Config::from_env().unwrap();
    let connection = config.connect().await.unwrap();
    let channel = connection.create_channel().await.unwrap();
    declare(&channel).await.unwrap();
    let state = Arc::new(AppState::default());
    let task = tokio::spawn(run_consumer(config, state.clone()));
    for java_header in [true, false] {
        let mut headers = FieldTable::default();
        if java_header {
            headers.insert(
                "__TypeId__".into(),
                AMQPValue::LongString("works.weave.socks.shipping.entities.Shipment".into()),
            );
        }
        channel
            .basic_publish(
                EXCHANGE,
                QUEUE,
                BasicPublishOptions::default(),
                br#"{"id":"compatibility-test","name":"Shipment compatibility test"}"#,
                BasicProperties::default()
                    .with_content_type("application/json".into())
                    .with_headers(headers),
            )
            .await
            .unwrap()
            .await
            .unwrap();
    }
    channel
        .basic_publish(
            EXCHANGE,
            QUEUE,
            BasicPublishOptions::default(),
            b"invalid JSON",
            BasicProperties::default().with_content_type("application/json".into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while state.processed.load(Ordering::Relaxed) < 2
            || state.rejected.load(Ordering::Relaxed) < 1
        {
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.processed.load(Ordering::Relaxed), 2);
    assert_eq!(state.rejected.load(Ordering::Relaxed), 1);
    task.abort();
}
