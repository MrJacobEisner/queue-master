use serde::Serialize;
use serde_json::Value;
use thiserror::Error;

/// `__TypeId__` header value written by Spring's `Jackson2JsonMessageConverter`
/// in the Java shipping service.
pub const JAVA_TYPE_ID: &str = "works.weave.socks.shipping.entities.Shipment";
pub const TYPE_ID_HEADER: &str = "__TypeId__";

/// Mirror of `works.weave.socks.shipping.entities.Shipment`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Shipment {
    pub id: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("empty message body")]
    Empty,
    #[error("message body is not valid JSON: {0}")]
    InvalidJson(String),
    #[error("expected a JSON object, got {0}")]
    NotAnObject(&'static str),
    #[error("field `{field}` must be a string, got {kind}")]
    BadField {
        field: &'static str,
        kind: &'static str,
    },
}

/// Decodes a shipping task body.
///
/// Accepts what Jackson would bind to the Java `Shipment` class: a JSON object
/// whose `id`/`name` are strings (scalars are coerced to strings, `null` or
/// missing become `None`). Unknown properties are ignored.
pub fn decode(body: &[u8]) -> Result<Shipment, DecodeError> {
    let body = body.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(body);
    if body.iter().all(u8::is_ascii_whitespace) {
        return Err(DecodeError::Empty);
    }
    let value: Value =
        serde_json::from_slice(body).map_err(|e| DecodeError::InvalidJson(e.to_string()))?;
    let Value::Object(map) = value else {
        return Err(DecodeError::NotAnObject(kind(&value)));
    };
    Ok(Shipment {
        id: string_field(map.get("id"), "id")?,
        name: string_field(map.get("name"), "name")?,
    })
}

fn string_field(v: Option<&Value>, field: &'static str) -> Result<Option<String>, DecodeError> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(Value::Number(n)) => Ok(Some(n.to_string())),
        Some(Value::Bool(b)) => Ok(Some(b.to_string())),
        Some(other) => Err(DecodeError::BadField {
            field,
            kind: kind(other),
        }),
    }
}

fn kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Printable, bounded preview of a message body for log lines.
pub fn body_preview(body: &[u8], max: usize) -> String {
    let cut = &body[..body.len().min(max)];
    let mut s: String = String::from_utf8_lossy(cut).escape_debug().collect();
    if body.len() > max {
        s.push_str(&format!("...({} bytes total)", body.len()));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ship(id: Option<&str>, name: Option<&str>) -> Shipment {
        Shipment {
            id: id.map(Into::into),
            name: name.map(Into::into),
        }
    }

    #[test]
    fn decodes_java_shape() {
        assert_eq!(
            decode(br#"{"id":"57a98d98e4b00679b4a830b2","name":"57a98d98e4b00679b4a830af"}"#),
            Ok(ship(
                Some("57a98d98e4b00679b4a830b2"),
                Some("57a98d98e4b00679b4a830af")
            ))
        );
    }

    #[test]
    fn tolerates_unknown_missing_and_null_fields() {
        assert_eq!(
            decode(br#"{"id":"a","name":"b","extra":[1,2]}"#),
            Ok(ship(Some("a"), Some("b")))
        );
        assert_eq!(decode(br#"{"name":"b"}"#), Ok(ship(None, Some("b"))));
        assert_eq!(decode(br#"{"id":null,"name":null}"#), Ok(ship(None, None)));
        assert_eq!(decode(b"{}"), Ok(ship(None, None)));
    }

    #[test]
    fn coerces_scalars_like_jackson() {
        assert_eq!(
            decode(br#"{"id":42,"name":true}"#),
            Ok(ship(Some("42"), Some("true")))
        );
    }

    #[test]
    fn strips_bom_and_whitespace() {
        assert_eq!(
            decode(b"\xEF\xBB\xBF  {\"id\":\"x\"}\n"),
            Ok(ship(Some("x"), None))
        );
    }

    #[test]
    fn rejects_malformed_bodies() {
        assert_eq!(decode(b""), Err(DecodeError::Empty));
        assert_eq!(decode(b"  \n"), Err(DecodeError::Empty));
        assert!(matches!(
            decode(b"{\"id\":"),
            Err(DecodeError::InvalidJson(_))
        ));
        assert!(matches!(
            decode(b"not json"),
            Err(DecodeError::InvalidJson(_))
        ));
        assert!(matches!(
            decode(b"\xff\xfe"),
            Err(DecodeError::InvalidJson(_))
        ));
        assert_eq!(decode(b"[1,2]"), Err(DecodeError::NotAnObject("array")));
        assert_eq!(decode(b"\"str\""), Err(DecodeError::NotAnObject("string")));
        assert_eq!(decode(b"null"), Err(DecodeError::NotAnObject("null")));
        assert_eq!(
            decode(br#"{"id":{"a":1}}"#),
            Err(DecodeError::BadField {
                field: "id",
                kind: "object"
            })
        );
        assert_eq!(
            decode(br#"{"name":["x"]}"#),
            Err(DecodeError::BadField {
                field: "name",
                kind: "array"
            })
        );
    }

    #[test]
    fn preview_is_bounded_and_escaped() {
        assert_eq!(body_preview(b"ab\ncd", 10), "ab\\ncd");
        assert_eq!(body_preview(b"abcdef", 3), "abc...(6 bytes total)");
    }
}
