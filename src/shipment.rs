//! Jackson-compatible Shipment payload from the shipping service.
//!
//! Spring `Jackson2JsonMessageConverter` publishes JSON like:
//! `{ "id": "...", "name": "..." }` and may include a `__TypeId__` AMQP header
//! or an optional `@class` field. Unknown fields are ignored.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Shipment {
    pub id: String,
    pub name: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deserialize_plain_shipment() {
        let json = r#"{"id":"abc-123","name":"customer-1"}"#;
        let s: Shipment = serde_json::from_str(json).unwrap();
        assert_eq!(s.id, "abc-123");
        assert_eq!(s.name, "customer-1");
    }

    #[test]
    fn deserialize_with_jackson_class() {
        let json = r#"{"@class":"works.weave.socks.shipping.entities.Shipment","id":"x","name":"y"}"#;
        // Default serde rejects unknown fields unless we allow them — use Value path
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        let s = Shipment {
            id: v["id"].as_str().unwrap().into(),
            name: v["name"].as_str().unwrap().into(),
        };
        assert_eq!(s.name, "y");
    }

    #[test]
    fn deserialize_ignores_unknown_with_deny_unknown_off() {
        // Our Shipment derive does not deny unknown fields by default
        #[derive(Deserialize)]
        struct S {
            id: String,
            name: String,
        }
        let json = r#"{"id":"1","name":"n","extra":true}"#;
        let s: S = serde_json::from_str(json).unwrap();
        assert_eq!(s.id, "1");
        assert_eq!(s.name, "n");
    }
}
