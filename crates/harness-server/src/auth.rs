//! Connection authentication (§24.3).
//!
//! M3 shipped the simplest thing that satisfied the red line: a shared bearer
//! token presented in the first frame. M5 grows this into real JWT verification
//! behind `[auth]`: the algorithm (HMAC / Ed25519 / RS256) and where its key
//! material comes from are configurable, and the tenant scope is derived from
//! the *signed claims* rather than anything the client asserts.
//!
//! The legacy shared-token path stays live while `[auth].enforce` is `false`, so
//! an existing single-tenant server keeps working unchanged (§16 tenancy only
//! "starts" in M5; full isolation lands in M6).

use std::time::{SystemTime, UNIX_EPOCH};

use harness_core::config::{AuthConfig, JwtAlg};
use harness_core::error::{codes, ScopeError};
use harness_core::ids::ScopeId;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};

use crate::rpc::ErrorObject;

/// Claims carried by a harness access token. `sub` is the tenant subject;
/// `scope` optionally refines the tenancy partition (falls back to `sub`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Claims {
    pub sub: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    pub iss: String,
    pub aud: String,
    pub exp: u64,
    pub iat: u64,
}

/// Constant-time-ish token compare for the M3 shared-token path. Kept verbatim
/// so the legacy handshake and its tests keep passing; enforce-mode callers use
/// [`verify_jwt`] instead.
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

fn to_algorithm(alg: JwtAlg) -> Algorithm {
    match alg {
        JwtAlg::Hmac => Algorithm::HS256,
        JwtAlg::Ed25519 => Algorithm::EdDSA,
        JwtAlg::Rs256 => Algorithm::RS256,
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Read the symmetric secret from the environment variable named in config. The
/// secret value never lives in the config file (§13 red line).
fn hmac_secret(cfg: &AuthConfig) -> Result<Vec<u8>, String> {
    let name = cfg
        .secret_env
        .as_deref()
        .ok_or("auth.secret_env is not configured")?;
    std::env::var(name)
        .map(String::into_bytes)
        .map_err(|_| format!("environment variable {name} is not set"))
}

fn read_pem(path: &Option<std::path::PathBuf>) -> Result<Vec<u8>, String> {
    let p = path.as_ref().ok_or("auth key path is not configured")?;
    std::fs::read(p).map_err(|e| format!("failed to read key {}: {e}", p.display()))
}

fn encoding_key(cfg: &AuthConfig) -> Result<EncodingKey, String> {
    match cfg.alg {
        JwtAlg::Hmac => Ok(EncodingKey::from_secret(&hmac_secret(cfg)?)),
        JwtAlg::Rs256 => Ok(EncodingKey::from_rsa_pem(&read_pem(&cfg.private_key_path)?)
            .map_err(|e| e.to_string())?),
        JwtAlg::Ed25519 => Ok(EncodingKey::from_ed_pem(&read_pem(&cfg.private_key_path)?)
            .map_err(|e| e.to_string())?),
    }
}

fn decoding_key(cfg: &AuthConfig) -> Result<DecodingKey, String> {
    match cfg.alg {
        JwtAlg::Hmac => Ok(DecodingKey::from_secret(&hmac_secret(cfg)?)),
        JwtAlg::Rs256 => Ok(DecodingKey::from_rsa_pem(&read_pem(&cfg.public_key_path)?)
            .map_err(|e| e.to_string())?),
        JwtAlg::Ed25519 => Ok(DecodingKey::from_ed_pem(&read_pem(&cfg.public_key_path)?)
            .map_err(|e| e.to_string())?),
    }
}

/// Issue a signed access token for `subject` (+ optional `scope`), returning the
/// compact JWS and its lifetime in seconds.
pub fn sign_token(
    cfg: &AuthConfig,
    subject: &str,
    scope: Option<&str>,
) -> Result<(String, u64), String> {
    let iat = now_secs();
    let exp = iat.saturating_add(cfg.access_ttl_secs);
    let claims = Claims {
        sub: subject.to_string(),
        scope: scope.map(str::to_string),
        iss: cfg.issuer.clone(),
        aud: cfg.audience.clone(),
        exp,
        iat,
    };
    let header = Header::new(to_algorithm(cfg.alg));
    let token = encode(&header, &claims, &encoding_key(cfg)?).map_err(|e| e.to_string())?;
    Ok((token, cfg.access_ttl_secs))
}

/// Verify an access token and return its claims. Every failure collapses to a
/// single `UNAUTHORIZED` so the wire never leaks *why* (expired vs bad
/// signature vs unknown key).
pub fn verify_jwt(token: &str, cfg: &AuthConfig) -> Result<Claims, ErrorObject> {
    let deny = || ErrorObject::new(codes::UNAUTHORIZED, "invalid or expired token");
    let key = decoding_key(cfg).map_err(|_| deny())?;
    let mut validation = Validation::new(to_algorithm(cfg.alg));
    validation.set_audience(&[&cfg.audience]);
    validation.set_issuer(&[&cfg.issuer]);
    validation.leeway = cfg.leeway_secs;
    validation.set_required_spec_claims(&["exp"]);
    decode::<Claims>(token, &key, &validation)
        .map(|data| data.claims)
        .map_err(|_| deny())
}

/// Derive the connection's tenant scope from verified claims: the explicit
/// `scope` claim, else the `sub`, else the configured default. Never trusts any
/// client-supplied scope string (§16).
///
/// The chosen string still goes through §27 parsing, because a signed token only
/// proves *who* issued it, not that its tenant path is well formed: `org//team`
/// or `a/b/c/d/e/f/g/h/i` would otherwise create a partition whose relation to
/// its intended parent is undefined, and `[auth].scope_tree` would rank it
/// arbitrarily. A subject that is not path-safe (an email, say) needs an
/// explicit `scope` claim rather than a silent merge into the default tenant —
/// merging distinct principals into one partition is exactly what §16 forbids.
pub fn scope_from_claims(claims: &Claims, cfg: &AuthConfig) -> Result<ScopeId, ErrorObject> {
    let bad = |e: ScopeError| {
        ErrorObject::new(
            codes::UNAUTHORIZED,
            format!("token tenant scope is not usable: {e}"),
        )
    };
    match claims
        .scope
        .clone()
        .or_else(|| Some(claims.sub.clone()))
        .filter(|s| !s.is_empty())
    {
        Some(raw) => ScopeId::parse(&raw).map_err(bad),
        None => cfg.parsed_default_scope().map_err(bad),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hmac_cfg() -> AuthConfig {
        // Unique var name so the process-global write cannot race sibling tests.
        std::env::set_var("HARNESS_TEST_AUTH_SECRET", "unit-test-secret-ignore");
        AuthConfig {
            enforce: true,
            alg: JwtAlg::Hmac,
            secret_env: Some("HARNESS_TEST_AUTH_SECRET".into()),
            access_ttl_secs: 60,
            leeway_secs: 0,
            ..AuthConfig::default()
        }
    }

    fn claims_with(sub: &str, scope: Option<&str>, exp: u64) -> Claims {
        Claims {
            sub: sub.to_string(),
            scope: scope.map(str::to_string),
            iss: "harness".into(),
            aud: "harness-client".into(),
            exp,
            iat: exp,
        }
    }

    #[test]
    fn sign_verify_roundtrip_yields_claims() {
        let cfg = hmac_cfg();
        let (tok, ttl) = sign_token(&cfg, "tenantA", Some("tenantA/s1")).unwrap();
        let claims = verify_jwt(&tok, &cfg).unwrap();
        assert_eq!(claims.sub, "tenantA");
        assert_eq!(claims.scope.as_deref(), Some("tenantA/s1"));
        assert_eq!(claims.iss, cfg.issuer);
        assert_eq!(ttl, 60);
    }

    #[test]
    fn tampered_or_foreign_secret_is_unauthorized() {
        let cfg = hmac_cfg();
        let (tok, _) = sign_token(&cfg, "t", None).unwrap();
        let mut bad = tok.clone();
        bad.push('x');
        assert_eq!(
            verify_jwt(&bad, &cfg).unwrap_err().code,
            codes::UNAUTHORIZED
        );

        std::env::set_var("HARNESS_TEST_AUTH_SECRET2", "other-secret");
        let cfg2 = AuthConfig {
            secret_env: Some("HARNESS_TEST_AUTH_SECRET2".into()),
            ..cfg.clone()
        };
        assert_eq!(
            verify_jwt(&tok, &cfg2).unwrap_err().code,
            codes::UNAUTHORIZED
        );
    }

    #[test]
    fn expired_token_is_rejected() {
        let cfg = hmac_cfg();
        let past = now_secs().saturating_sub(120);
        let tok = encode(
            &Header::new(Algorithm::HS256),
            &claims_with("t", None, past),
            &EncodingKey::from_secret(&hmac_secret(&cfg).unwrap()),
        )
        .unwrap();
        assert_eq!(
            verify_jwt(&tok, &cfg).unwrap_err().code,
            codes::UNAUTHORIZED
        );
    }

    #[test]
    fn wrong_audience_is_rejected() {
        let cfg = hmac_cfg();
        let other = AuthConfig {
            audience: "someone-else".into(),
            ..cfg.clone()
        };
        let (tok, _) = sign_token(&other, "t", None).unwrap();
        assert_eq!(
            verify_jwt(&tok, &cfg).unwrap_err().code,
            codes::UNAUTHORIZED
        );
    }

    #[test]
    fn scope_prefers_claim_then_sub_then_default() {
        let cfg = hmac_cfg();
        assert_eq!(
            scope_from_claims(&claims_with("s", Some("sc"), 0), &cfg).unwrap(),
            ScopeId::new("sc")
        );
        assert_eq!(
            scope_from_claims(&claims_with("sub-only", None, 0), &cfg).unwrap(),
            ScopeId::new("sub-only")
        );
        assert_eq!(
            scope_from_claims(&claims_with("", None, 0), &cfg).unwrap(),
            ScopeId::new(cfg.default_scope.clone())
        );
    }

    #[test]
    fn malformed_tenant_claim_is_refused_not_accepted() {
        // §27: a verified signature does not excuse an unusable partition path.
        let cfg = hmac_cfg();
        for bad in [
            "org//team",
            "/org",
            "org/",
            "org/team x",
            "a/b/c/d/e/f/g/h/i",
        ] {
            let err = scope_from_claims(&claims_with("s", Some(bad), 0), &cfg).unwrap_err();
            assert_eq!(err.code, codes::UNAUTHORIZED, "accepted {bad:?}");
        }
        // Same rule for the `sub` fallback and for the configured default.
        assert_eq!(
            scope_from_claims(&claims_with("user@example.com", None, 0), &cfg)
                .unwrap_err()
                .code,
            codes::UNAUTHORIZED
        );
        let cfg = AuthConfig {
            default_scope: "org//fallback".into(),
            ..cfg
        };
        assert_eq!(
            scope_from_claims(&claims_with("", None, 0), &cfg)
                .unwrap_err()
                .code,
            codes::UNAUTHORIZED
        );
    }

    #[test]
    fn legacy_authorize_and_param_read_still_work() {
        assert!(authorize(Some("s"), "s").is_ok());
        assert_eq!(authorize(None, "s").unwrap_err().code, codes::UNAUTHORIZED);
        assert_eq!(token_from_params(&json!({"token": "abc"})), Some("abc"));
        assert_eq!(token_from_params(&json!({})), None);
    }
}
