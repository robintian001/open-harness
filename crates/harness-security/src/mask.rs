//! Secret masking (§13).
//!
//! Provides [`secret_mask`] for redacting credentials from display output and
//! log lines. Sensitive patterns (API keys, tokens, passwords) are detected by
//! heuristic and replaced with `****` + last-4 visible characters.

use std::sync::LazyLock;

use regex_lite::Regex;

/// Known secret patterns that should be masked in output.
static PATTERNS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    vec![
        // OpenAI-style keys: sk-..., sk-proj-...
        Regex::new(r"sk-[A-Za-z0-9_\-]{8,}").unwrap(),
        // Generic token=value or token: value
        Regex::new(r"(?i)(token|secret|password|api_key|apikey|auth)\s*[=:]\s*\S{8,}").unwrap(),
        // AWS-style access keys
        Regex::new(r"AKIA[A-Z0-9]{16}").unwrap(),
        // GitHub tokens: ghp_..., gho_...
        Regex::new(r"gh[pousr]_[A-Za-z0-9]{36,}").unwrap(),
        // Bearer tokens in headers
        Regex::new(r"(?i)Bearer\s+[A-Za-z0-9._\-]{20,}").unwrap(),
    ]
});

/// Mask secrets found in `text`, preserving the last 4 characters of each match.
pub fn secret_mask(text: &str) -> String {
    let mut result = text.to_string();
    for pattern in PATTERNS.iter() {
        result = pattern
            .replace_all(&result, |caps: &regex_lite::Captures<'_>| {
                let full = caps.get(0).unwrap().as_str();
                mask_token(full)
            })
            .to_string();
    }
    result
}

/// Mask a single token: keep prefix up to `=` or `:` (if any) and last 4 chars
/// of the value portion.
fn mask_token(raw: &str) -> String {
    // If there's a key=value separator, preserve the key side.
    if let Some(eq_pos) = raw.find('=').or_else(|| raw.find(':')) {
        let sep = &raw[eq_pos..eq_pos + 1];
        let key = &raw[..eq_pos + 1];
        let value = &raw[eq_pos + 1..].trim_start();
        return format!("{}{}{}", key, sep_style(sep), mask_tail(value));
    }
    // No key=value structure — mask the whole token.
    mask_tail(raw)
}

fn sep_style(sep: &str) -> &str {
    if sep == ":" {
        " "
    } else {
        ""
    }
}

fn mask_tail(value: &str) -> String {
    if value.len() <= 4 {
        "****".to_string()
    } else {
        format!("****{}", &value[value.len() - 4..])
    }
}

/// Mask a byte slice, showing only the last 4 bytes as hex.
pub fn mask_bytes(data: &[u8]) -> String {
    if data.len() <= 4 {
        "****".to_string()
    } else {
        let tail = &data[data.len() - 4..];
        let hex: String = tail.iter().map(|b| format!("{b:02x}")).collect();
        format!("****{hex}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_openai_style_key() {
        let text = "Using key sk-abc123def456ghi789 for auth";
        let masked = secret_mask(text);
        assert!(!masked.contains("abc123def456"));
        assert!(masked.contains("****"));
        // Last 4 should still be visible.
        assert!(masked.contains("i789"));
    }

    #[test]
    fn masks_key_value_pairs() {
        let text = "password: MyS3cretValue123";
        let masked = secret_mask(text);
        assert!(masked.contains("password:"));
        assert!(!masked.contains("MyS3cret"));
        assert!(masked.contains("****"));
    }

    #[test]
    fn masks_aws_access_key() {
        let text = "AWS key AKIAIOSFODNN7EXAMPLE used";
        let masked = secret_mask(text);
        assert!(!masked.contains("AKIAIOSFODNN7"));
        assert!(masked.contains("MPLE"));
    }

    #[test]
    fn leaves_normal_text_unchanged() {
        let text = "The quick brown fox jumps over the lazy dog";
        assert_eq!(secret_mask(text), text);
    }

    #[test]
    fn mask_bytes_short() {
        assert_eq!(mask_bytes(&[1, 2]), "****");
    }

    #[test]
    fn mask_bytes_long() {
        let data = vec![0xde, 0xad, 0xbe, 0xef, 0x01, 0x02];
        let masked = mask_bytes(&data);
        assert!(masked.starts_with("****"));
        assert!(masked.contains("0102"));
    }
}
