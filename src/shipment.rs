use serde::{Deserialize, Serialize};

/// Message published by the shipping service on the `shipping-task` queue
/// (Jackson-serialised `works.weave.socks.shipping.entities.Shipment`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Shipment {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
}

impl Shipment {
    pub fn from_json(body: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(body)
    }

    /// Same log line the Java `ShippingTaskHandler` printed.
    pub fn log_line(&self) -> String {
        format!(
            "Received shipment task: {}",
            self.name.as_deref().unwrap_or("null")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_shipping_service_payload() {
        let s = Shipment::from_json(
            br#"{"id":"57a98d98e4b00679b4a830af","name":"57a98d98e4b00679b4a830b2"}"#,
        )
        .unwrap();
        assert_eq!(s.id.as_deref(), Some("57a98d98e4b00679b4a830af"));
        assert_eq!(
            s.log_line(),
            "Received shipment task: 57a98d98e4b00679b4a830b2"
        );
    }

    #[test]
    fn tolerates_missing_and_unknown_fields() {
        let s = Shipment::from_json(br#"{"id":"1","extra":true}"#).unwrap();
        assert_eq!(s.name, None);
        assert_eq!(s.log_line(), "Received shipment task: null");
    }

    #[test]
    fn rejects_invalid_json() {
        assert!(Shipment::from_json(b"not json").is_err());
    }
}
