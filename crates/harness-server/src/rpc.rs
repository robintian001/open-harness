//! JSON-RPC 2.0 request / response / notification codec (§24.1).
//!
//! Deliberately thin: a hand-rolled dispatch keeps the wire contract in one
//! place without pulling a heavy RPC framework. Invalid frames map to the
//! standard `-327xx` codes; harness-level failures reuse the §24.2 codes that
//! already live in [`harness_core::codes`].

use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

/// A decoded inbound JSON-RPC 2.0 frame. Notifications carry `id: None`.
#[derive(Debug, Clone, Deserialize)]
pub struct Request {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Json>,
    pub method: String,
    #[serde(default)]
    pub params: Json,
}

impl Request {
    /// A reply is required only when an `id` is present.
    pub fn is_notification(&self) -> bool {
        self.id.is_none()
    }
}

/// The error object embedded in a failure response (§24.1).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorObject {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Json>,
}

impl ErrorObject {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn with_data(mut self, data: Json) -> Self {
        self.data = Some(data);
        self
    }
}

/// Standard JSON-RPC 2.0 error codes (§24.1 table).
pub mod jsonrpc_codes {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL_ERROR: i64 = -32603;
}

/// An outbound frame: either a success `result` or an `error`.
#[derive(Debug, Clone, Serialize)]
pub struct Response {
    pub jsonrpc: &'static str,
    pub id: Json,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Json>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorObject>,
}

impl Response {
    pub fn ok(id: Json, result: Json) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Json, error: ErrorObject) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: None,
            error: Some(error),
        }
    }

    pub fn to_value(&self) -> Json {
        serde_json::to_value(self).unwrap_or(Json::Null)
    }
}

/// Encode a fire-and-forget notification frame `{"jsonrpc","method","params"}`.
pub fn notification(method: &str, params: Json) -> Json {
    serde_json::json!({
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
    })
}

/// Decode a raw text frame into a [`Request`], mapping any failure to the
/// matching JSON-RPC error object so the caller can reply immediately. The
/// error's first slot is the request id (when known) so a reply can carry it.
pub fn parse(text: &str) -> std::result::Result<Request, (Option<Json>, ErrorObject)> {
    let raw: Json = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(e) => {
            return Err((
                None,
                ErrorObject::new(jsonrpc_codes::PARSE_ERROR, e.to_string()),
            ))
        }
    };
    // A parseable object may still carry an id we can echo back on failure.
    let known_id = raw.get("id").cloned();
    let req: Request = match serde_json::from_value(raw) {
        Ok(r) => r,
        Err(e) => {
            return Err((
                known_id,
                ErrorObject::new(jsonrpc_codes::INVALID_REQUEST, e.to_string()),
            ))
        }
    };
    if req.jsonrpc != "2.0" {
        return Err((
            req.id.clone(),
            ErrorObject::new(jsonrpc_codes::INVALID_REQUEST, "jsonrpc must be \"2.0\""),
        ));
    }
    Ok(req)
}

/// Turn a `Result<Json, ErrorObject>` plus the request id into a response
/// frame value. Notifications (`id: null`) produce no reply.
pub fn reply(id: Option<Json>, outcome: std::result::Result<Json, ErrorObject>) -> Option<Json> {
    let id = id?;
    let resp = match outcome {
        Ok(result) => Response::ok(id, result),
        Err(error) => Response::err(id, error),
    };
    Some(resp.to_value())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_a_valid_request() {
        let req = parse(r#"{"jsonrpc":"2.0","id":1,"method":"health/ping"}"#).unwrap();
        assert_eq!(req.method, "health/ping");
        assert_eq!(req.id, Some(json!(1)));
        assert!(!req.is_notification());
    }

    #[test]
    fn notification_has_no_id() {
        let req = parse(r#"{"jsonrpc":"2.0","method":"ping"}"#).unwrap();
        assert!(req.is_notification());
    }

    #[test]
    fn rejects_malformed_json_with_parse_error() {
        let (_, err) = parse("{not json").unwrap_err();
        assert_eq!(err.code, jsonrpc_codes::PARSE_ERROR);
    }

    #[test]
    fn rejects_wrong_version_with_invalid_request() {
        let (_, err) = parse(r#"{"jsonrpc":"1.0","id":1,"method":"x"}"#).unwrap_err();
        assert_eq!(err.code, jsonrpc_codes::INVALID_REQUEST);
    }

    #[test]
    fn success_reply_shape() {
        let v = reply(Some(json!(7)), Ok(json!({"ok": true}))).unwrap();
        assert_eq!(v["jsonrpc"], "2.0");
        assert_eq!(v["id"], 7);
        assert_eq!(v["result"]["ok"], true);
        assert!(v.get("error").is_none());
    }

    #[test]
    fn error_reply_shape_and_notification_omits_id() {
        let v = reply(
            Some(json!(7)),
            Err(ErrorObject::new(harness_core::codes::UNAUTHORIZED, "no")),
        )
        .unwrap();
        assert_eq!(v["error"]["code"], harness_core::codes::UNAUTHORIZED);
        assert!(v.get("result").is_none());
        // A notification request never gets a reply frame.
        assert!(reply(None, Ok(json!(1))).is_none());
    }
}
