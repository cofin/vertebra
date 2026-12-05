use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde_json::Value;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GuardError {
    #[error("invalid token: {0}")]
    InvalidToken(String),
}

pub fn validate_jwt(
    token: &str,
    secret: &str,
    issuer: Option<&str>,
    audience: Option<&str>,
) -> Result<(), GuardError> {
    let mut validation = Validation::new(Algorithm::HS256);
    if let Some(issuer) = issuer {
        validation.set_issuer(&[issuer]);
    }
    if let Some(audience) = audience {
        validation.set_audience(&[audience]);
    }

    decode::<Value>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()),
        &validation,
    )
    .map(|_| ())
    .map_err(|err| GuardError::InvalidToken(err.to_string()))
}

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

/// Default maximum number of distinct keys retained in [`RateLimiter`].
pub const DEFAULT_MAX_RATE_LIMIT_KEYS: usize = 65_536;

#[derive(Debug)]
pub struct RateLimiter {
    max_tokens: f64,
    refill_per_second: f64,
    max_keys: usize,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    pub fn new(max_tokens: f64, refill_per_second: f64) -> Self {
        Self::with_max_keys(max_tokens, refill_per_second, DEFAULT_MAX_RATE_LIMIT_KEYS)
    }

    pub fn with_max_keys(max_tokens: f64, refill_per_second: f64, max_keys: usize) -> Self {
        let safe_max_tokens = if max_tokens.is_finite() && max_tokens > 0.0 {
            max_tokens
        } else {
            0.0
        };
        let safe_refill = if refill_per_second.is_finite() && refill_per_second > 0.0 {
            refill_per_second
        } else {
            0.0
        };
        Self {
            max_tokens: safe_max_tokens,
            refill_per_second: safe_refill,
            max_keys,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    pub fn len(&self) -> usize {
        self.buckets.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn allow(&self, key: &str) -> bool {
        self.allow_at(key, Instant::now())
    }

    pub(crate) fn allow_at(&self, key: &str, now: Instant) -> bool {
        if self.max_tokens <= 0.0 || self.max_keys == 0 {
            return false;
        }
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        let bucket = if let Some(existing) = buckets.get_mut(key) {
            existing
        } else {
            if buckets.len() >= self.max_keys && self.refill_per_second > 0.0 {
                let max_tokens = self.max_tokens;
                let refill_rate = self.refill_per_second;
                buckets.retain(|_, b| {
                    let elapsed = now.saturating_duration_since(b.last_refill).as_secs_f64();
                    let replenished = (b.tokens + elapsed * refill_rate).min(max_tokens);
                    replenished < max_tokens
                });
            }
            if buckets.len() >= self.max_keys {
                return false;
            }
            buckets.entry(key.to_string()).or_insert(Bucket {
                tokens: self.max_tokens,
                last_refill: now,
            })
        };

        let elapsed = now
            .saturating_duration_since(bucket.last_refill)
            .as_secs_f64();
        if elapsed > 0.0 && self.refill_per_second > 0.0 {
            let refill = elapsed * self.refill_per_second;
            bucket.tokens = (bucket.tokens + refill).min(self.max_tokens);
            bucket.last_refill = now;
        }

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde::Serialize;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    #[derive(Debug, Serialize)]
    struct Claims {
        sub: String,
        exp: usize,
        iss: String,
        aud: String,
    }

    #[test]
    fn jwt_validates_with_secret() {
        let secret = "secret";
        let claims = Claims {
            sub: "user".to_string(),
            exp: (SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock set")
                .as_secs()
                + 300) as usize,
            iss: "issuer".to_string(),
            aud: "audience".to_string(),
        };
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .expect("token encoded");

        let result = validate_jwt(&token, secret, Some("issuer"), Some("audience"));
        assert!(result.is_ok());
    }

    #[test]
    fn jwt_rejects_invalid_secret() {
        let secret = "secret";
        let claims = Claims {
            sub: "user".to_string(),
            exp: (SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock set")
                .as_secs()
                + 300) as usize,
            iss: "issuer".to_string(),
            aud: "audience".to_string(),
        };
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .expect("token encoded");

        let result = validate_jwt(&token, "wrong", Some("issuer"), Some("audience"));
        assert!(result.is_err());
    }

    #[test]
    fn rate_limiter_blocks_after_limit() {
        let limiter = RateLimiter::new(2.0, 0.0);
        assert!(limiter.allow("user"));
        assert!(limiter.allow("user"));
        assert!(!limiter.allow("user"));
    }

    #[test]
    fn rate_limiter_refills_tokens() {
        let limiter = RateLimiter::new(1.0, 1000.0);
        let t0 = Instant::now();
        assert!(limiter.allow_at("user", t0));
        assert!(!limiter.allow_at("user", t0));
        assert!(limiter.allow_at("user", t0 + Duration::from_millis(5)));
    }

    #[test]
    fn rate_limiter_enforces_max_keys_and_evicts_idle_entries() {
        let limiter = RateLimiter::with_max_keys(1.0, 100.0, 2);
        let t0 = Instant::now();
        assert!(limiter.allow_at("k1", t0));
        assert!(limiter.allow_at("k2", t0));
        assert!(!limiter.allow_at("k3", t0));
        assert_eq!(limiter.len(), 2);

        let later = t0 + Duration::from_millis(50);
        assert!(limiter.allow_at("k3", later));
        assert_eq!(limiter.len(), 1);
    }

    #[test]
    fn rate_limiter_rejects_non_finite_and_negative_rates() {
        let inf_refill = RateLimiter::new(1.0, f64::INFINITY);
        let t0 = Instant::now();
        assert!(inf_refill.allow_at("u", t0));
        assert!(!inf_refill.allow_at("u", t0 + Duration::from_secs(10)));

        let nan_refill = RateLimiter::new(1.0, f64::NAN);
        assert!(nan_refill.allow_at("u", t0));
        assert!(!nan_refill.allow_at("u", t0 + Duration::from_secs(10)));

        let inf_tokens = RateLimiter::new(f64::INFINITY, 1.0);
        assert!(!inf_tokens.allow_at("u", t0));
    }
}
