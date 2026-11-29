mod common;

use std::sync::Arc;

use common::*;
use queue_master::consumer::type_id_header;
use queue_master::handler::{IncomingMessage, Outcome, ShippingTaskHandler};
use queue_master::metrics::Metrics;
use queue_master::shipment::{decode, Shipment, JAVA_TYPE_ID};

fn expected() -> Shipment {
    Shipment {
        id: Some("9368b5cc-9b02-4e61-bd23-5020ce307b33".into()),
        name: Some("57a98d98e4b00679b4a830b2".into()),
    }
}

fn setup() -> (ShippingTaskHandler, Arc<Metrics>, Arc<RecordingSpawner>) {
    let metrics = Arc::new(Metrics::new());
    let spawner = recording();
    (
        ShippingTaskHandler::new(metrics.clone(), spawner.clone()),
        metrics,
        spawner,
    )
}

#[test]
fn fixture_bytes_match_recorded_hex() {
    let hex: String = JAVA_BODY.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(hex, java_properties_json()["body_hex"].as_str().unwrap());
}

#[test]
fn decodes_real_java_message_bytes() {
    assert_eq!(decode(JAVA_BODY), Ok(expected()));
}

#[test]
fn java_type_id_header_is_read_from_fixture_properties() {
    assert_eq!(
        type_id_header(&java_basic_properties()).as_deref(),
        Some(JAVA_TYPE_ID)
    );
}

#[test]
fn real_java_message_is_acked_and_spawns_one_worker() {
    let (handler, metrics, spawner) = setup();
    let props = java_basic_properties();
    let type_id = type_id_header(&props);
    let msg = IncomingMessage {
        body: JAVA_BODY,
        content_type: props.content_type().as_ref().map(|s| s.as_str()),
        type_id: type_id.as_deref(),
        delivery_tag: 1,
        redelivered: false,
    };
    assert_eq!(handler.handle(&msg), Outcome::Ack(expected()));
    assert_eq!(metrics.shipments_received.get(), 1);
    assert_eq!(metrics.messages_rejected.get(), 0);
    assert_eq!(*spawner.requests.lock().unwrap(), vec![expected()]);
}

#[test]
fn missing_or_foreign_type_id_and_content_type_are_tolerated() {
    let (handler, metrics, spawner) = setup();
    for (ct, tid) in [
        (None, None),
        (Some("application/json"), Some("com.example.Other")),
        (Some("text/plain"), None),
        (Some("application/octet-stream"), Some("")),
    ] {
        let msg = IncomingMessage {
            body: JAVA_BODY,
            content_type: ct,
            type_id: tid,
            ..Default::default()
        };
        assert_eq!(
            handler.handle(&msg),
            Outcome::Ack(expected()),
            "{ct:?} {tid:?}"
        );
    }
    assert_eq!(metrics.shipments_received.get(), 4);
    assert_eq!(spawner.requests.lock().unwrap().len(), 4);
}

#[test]
fn malformed_messages_are_rejected_without_spawning() {
    let (handler, metrics, spawner) = setup();
    let bodies: [&[u8]; 6] = [
        b"",
        b"garbage",
        b"{\"id\":",
        b"[\"a\"]",
        b"{\"id\":{\"nested\":true}}",
        &[0xff, 0x00, 0x13],
    ];
    for body in bodies {
        let msg = IncomingMessage {
            body,
            content_type: Some("application/json"),
            type_id: Some(JAVA_TYPE_ID),
            ..Default::default()
        };
        assert_eq!(handler.handle(&msg), Outcome::Reject, "{body:?}");
    }
    assert_eq!(metrics.messages_rejected.get(), bodies.len() as u64);
    assert_eq!(metrics.shipments_received.get(), 0);
    assert!(spawner.requests.lock().unwrap().is_empty());
}

#[test]
fn shipment_without_fields_is_still_acked() {
    let (handler, _, spawner) = setup();
    let msg = IncomingMessage {
        body: b"{}",
        ..Default::default()
    };
    assert_eq!(
        handler.handle(&msg),
        Outcome::Ack(Shipment {
            id: None,
            name: None
        })
    );
    assert_eq!(spawner.requests.lock().unwrap().len(), 1);
}
