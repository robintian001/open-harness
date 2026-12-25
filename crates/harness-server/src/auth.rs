//! Connection authentication (§24.3).
//!
//! M3 ships the simplest thing that satisfies the red line: a shared bearer
//! token presented in the first frame. Full JWT / scope claims land in a later
//! milestone, so this module only answers "is this token acceptable".

use harness_core::error::codes;

use crate::rpc::ErrorObject;

/// Constant-time-ish token compare. M3 tokens are short-lived dev secrets, so
/// a plain equality after length check is acceptable; a real deployment swaps
/// this for JWT validation without touching the call sites.
pub fn authorize(presented: Option<&str>, expected: &str) -> Result<(), ErrorObject> {
    match presented {
        Some(p) if p == expected => Ok(()),
        _ => Err(ErrorObject::new(
            codes::UNAUTHORIZED,
            "invalid or missing token",
        )),
    }
}

/// Extract a token from an `auth` params object: `{"token": "..."}`.
pub fn token_from_params(params: &serde_json::Value) -> Option<&str> {
    params.get("token").and_then(|v| v.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matching_token_passes() {
        assert!(authorize(Some("secret"), "secret").is_ok());
    }

    #[test]
    fn missing_or_wrong_token_is_unauthorized() {
        assert_eq!(
            authorize(None, "secret").unwrap_err().code,
            codes::UNAUTHORIZED
        );
        assert_eq!(
            authorize(Some("nope"), "secret").unwrap_err().code,
            codes::UNAUTHORIZED
        );
    }

    #[test]
    fn reads_token_from_params() {
        assert_eq!(token_from_params(&json!({"token": "abc"})), Some("abc"));
        assert_eq!(token_from_params(&json!({})), None);
    }
}
