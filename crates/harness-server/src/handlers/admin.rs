//! Admin methods: `health/ping` and `config/get` (§24.2).
//!
//! `config/get` returns the active profile view with any secret-looking string
//! masked through the §13 `secret_mask`, so a client can inspect configuration
//! without exfiltrating a token that might have leaked into a value.

use harness_security::secret_mask;
use serde_json::{json, Value as Json};

use crate::rpc::ErrorObject;
use crate::state::ServerState;

pub async fn ping() -> Result<Json, ErrorObject> {
    Ok(json!({ "status": "ok" }))
}

pub async fn config(state: &ServerState) -> Result<Json, ErrorObject> {
    let mut view = serde_json::to_value(&*state.config).unwrap_or_else(|_| json!({}));
    mask_value(&mut view);
    Ok(view)
}

/// Recursively run every string leaf through [`secret_mask`].
fn mask_value(v: &mut Json) {
    match v {
        Json::String(s) => *s = secret_mask(s),
        Json::Object(map) => {
            for (_, val) in map.iter_mut() {
                mask_value(val);
            }
        }
        Json::Array(items) => {
            for item in items.iter_mut() {
                mask_value(item);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_nested_secret_looking_strings() {
        let mut v = json!({
            "llm": { "token": "sk-abcdef123456" },
            "list": ["password=hunter2keep"]
        });
        mask_value(&mut v);
        let s = v["llm"]["token"].as_str().unwrap();
        assert!(!s.contains("abcdef"), "secret body should be masked: {s}");
        let l = v["list"][0].as_str().unwrap();
        assert!(
            !l.contains("hunter"),
            "password value should be masked: {l}"
        );
    }
}
