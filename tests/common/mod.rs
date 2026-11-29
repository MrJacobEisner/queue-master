#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use lapin::BasicProperties;
use queue_master::shipment::Shipment;
use queue_master::spawner::WorkerSpawner;

pub const JAVA_BODY: &[u8] = include_bytes!("../fixtures/java-shipping-0.4.8-shipment.body");
pub const JAVA_PROPERTIES: &str =
    include_str!("../fixtures/java-shipping-0.4.8-shipment.properties.json");

pub fn java_properties_json() -> serde_json::Value {
    serde_json::from_str(JAVA_PROPERTIES).expect("fixture json")
}

/// AMQP properties exactly as the Java shipping service sets them.
pub fn java_basic_properties() -> BasicProperties {
    let p = java_properties_json();
    let mut headers = FieldTable::default();
    for (k, v) in p["headers"].as_object().unwrap() {
        headers.insert(
            ShortString::from(k.as_str()),
            AMQPValue::LongString(LongString::from(v.as_str().unwrap())),
        );
    }
    BasicProperties::default()
        .with_content_type(ShortString::from(p["content_type"].as_str().unwrap()))
        .with_content_encoding(ShortString::from(p["content_encoding"].as_str().unwrap()))
        .with_delivery_mode(p["delivery_mode"].as_u64().unwrap() as u8)
        .with_priority(p["priority"].as_u64().unwrap() as u8)
        .with_headers(headers)
}

#[derive(Default)]
pub struct RecordingSpawner {
    pub requests: Mutex<Vec<Shipment>>,
}

impl WorkerSpawner for RecordingSpawner {
    fn request_spawn(&self, shipment: &Shipment) {
        self.requests.lock().unwrap().push(shipment.clone());
    }
}

pub fn recording() -> Arc<RecordingSpawner> {
    Arc::new(RecordingSpawner::default())
}
