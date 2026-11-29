//! The `Shipment` message published by the shipping service.
//!
//! The Java shipping service publishes with Spring AMQP's
//! `Jackson2JsonMessageConverter`, which produces:
//!
//! * body: `{"id":"<order id>","name":"<customer id>"}`
//! * `content_type: application/json`, `content_encoding: UTF-8`
//! * header `__TypeId__: works.weave.socks.shipping.entities.Shipment`

use serde::{Deserialize, Serialize};

/// Value of the `__TypeId__` header written by the Java publisher.
pub const JAVA_TYPE_ID: &str = "works.weave.socks.shipping.entities.Shipment";
/// Name of the Spring AMQP type header.
pub const TYPE_ID_HEADER: &str = "__TypeId__";

/// Mirrors `works.weave.socks.shipping.entities.Shipment`. Both fields are
/// nullable in Java, so both are optional here; unknown fields are ignored.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Shipment {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

impl Shipment {
    /// `name` as Java's `"..." + shipment.getName()` would print it.
    pub fn display_name(&self) -> &str {
        self.name.as_deref().unwrap_or("null")
    }

    pub fn display_id(&self) -> &str {
        self.id.as_deref().unwrap_or("null")
    }
}

/// Decode a message body into a [`Shipment`].
pub fn decode(payload: &[u8]) -> Result<Shipment, serde_json::Error> {
    serde_json::from_slice(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_java_payload() {
        // Byte-for-byte what Jackson emits for the shipping service's Shipment.
        let body = br#"{"id":"57a98d98e4b00679b4a830b2","name":"57a98d98e4b00679b4a830af"}"#;
        let s = decode(body).unwrap();
        assert_eq!(s.id.as_deref(), Some("57a98d98e4b00679b4a830b2"));
        assert_eq!(s.name.as_deref(), Some("57a98d98e4b00679b4a830af"));
    }

    #[test]
    fn tolerates_nulls_missing_and_unknown_fields() {
        let s = decode(br#"{"id":null,"extra":1}"#).unwrap();
        assert_eq!(s, Shipment::default());
        assert_eq!(s.display_name(), "null");
        assert_eq!(s.display_id(), "null");
    }

    #[test]
    fn rejects_non_json_and_wrong_shapes() {
        assert!(decode(b"not json").is_err());
        assert!(decode(b"[1,2]").is_err());
        assert!(decode(br#"{"id":5}"#).is_err());
        assert!(decode(b"").is_err());
    }

    #[test]
    fn round_trips() {
        let s = Shipment {
            id: Some("a".into()),
            name: Some("b".into()),
        };
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(json, r#"{"id":"a","name":"b"}"#);
        assert_eq!(decode(json.as_bytes()).unwrap(), s);
    }
}
