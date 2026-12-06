//! Dual Google authentication: Static Bearer, OAuth2 Refresh Token, and Service Account RS256 JWT
//! (`provider/gdrive/auth.go`).
//!
//! All secrets (`client_secret`, `refresh_token`, `private_key`, `bearer_token`) are wrapped in
//! [`SecretString`] and signed in pure Rust via `ring`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use blobkit_core::SecretString;
use blobkit_core::error::{Error, Kind, Result};
use chrono::Utc;
use ring::rand::SystemRandom;
use ring::signature::{RSA_PKCS1_SHA256, RsaKeyPair};
use serde::Deserialize;
use tokio::sync::Mutex;

/// Default Google OAuth2 token exchange endpoint.
pub const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
/// Default Google Drive API scope.
pub const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";

/// Async bearer token supplier.
#[async_trait]
pub trait TokenProvider: Send + Sync {
    async fn access_token(&self) -> Result<SecretString>;
}

/// Static bearer token provider (for tests or externally managed tokens).
#[derive(Debug, Clone)]
pub struct StaticTokenProvider(pub SecretString);

#[async_trait]
impl TokenProvider for StaticTokenProvider {
    async fn access_token(&self) -> Result<SecretString> {
        if self.0.is_empty() {
            return Err(Kind::InvalidCredentials.into());
        }
        Ok(self.0.clone())
    }
}

/// OAuth2 user refresh-token credentials.
#[derive(Debug, Clone)]
pub struct OAuth2Config {
    pub client_id: String,
    pub client_secret: SecretString,
    pub refresh_token: SecretString,
    pub token_uri: String,
}

/// Google Service Account JSON payload (only required fields).
#[derive(Debug, Clone, Deserialize)]
pub struct ServiceAccountJson {
    pub client_email: String,
    pub private_key: SecretString,
    #[serde(default)]
    pub token_uri: String,
}

struct CachedToken {
    token: SecretString,
    expires_at: Instant,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default = "default_expires")]
    expires_in: u64,
}

fn default_expires() -> u64 {
    3600
}

/// Caching OAuth2 refresh-token [`TokenProvider`].
pub struct OAuth2TokenProvider {
    cfg: OAuth2Config,
    http: reqwest::Client,
    cache: Mutex<Option<CachedToken>>,
}

impl OAuth2TokenProvider {
    pub fn new(mut cfg: OAuth2Config, http: reqwest::Client) -> Result<Self> {
        if cfg.client_id.trim().is_empty()
            || cfg.client_secret.is_empty()
            || cfg.refresh_token.is_empty()
        {
            return Err(Error::new(
                Kind::InvalidCredentials,
                "gdrive oauth2 requires client_id, client_secret, and refresh_token",
            ));
        }
        if cfg.token_uri.trim().is_empty() {
            cfg.token_uri = DEFAULT_TOKEN_URI.into();
        }
        Ok(Self {
            cfg,
            http,
            cache: Mutex::new(None),
        })
    }
}

#[async_trait]
impl TokenProvider for OAuth2TokenProvider {
    async fn access_token(&self) -> Result<SecretString> {
        let mut guard = self.cache.lock().await;
        if let Some(c) = &*guard
            && Instant::now() < c.expires_at
        {
            return Ok(c.token.clone());
        }
        let form = [
            ("grant_type", "refresh_token"),
            ("client_id", self.cfg.client_id.as_str()),
            ("client_secret", self.cfg.client_secret.expose_secret()),
            ("refresh_token", self.cfg.refresh_token.expose_secret()),
        ];
        let resp = self
            .http
            .post(&self.cfg.token_uri)
            .form(&form)
            .send()
            .await
            .map_err(|e| Error::new(Kind::ProviderUnavailable, format!("oauth2 request failed: {e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(Error::new(
                Kind::InvalidCredentials,
                format!("oauth2 token refresh failed ({status}): {text}"),
            ));
        }
        let parsed: TokenResponse = resp
            .json()
            .await
            .map_err(|e| Error::new(Kind::InvalidCredentials, format!("oauth2 decode: {e}")))?;
        let ttl = parsed.expires_in.saturating_sub(60).max(30);
        let token = SecretString::new(parsed.access_token);
        *guard = Some(CachedToken {
            token: token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl),
        });
        Ok(token)
    }
}

/// Caching Google Service Account RS256 JWT [`TokenProvider`].
pub struct ServiceAccountTokenProvider {
    client_email: String,
    token_uri: String,
    scope: String,
    key_pair: Arc<RsaKeyPair>,
    http: reqwest::Client,
    cache: Mutex<Option<CachedToken>>,
}

impl ServiceAccountTokenProvider {
    pub fn from_json(json_bytes: &[u8], scope: impl Into<String>, http: reqwest::Client) -> Result<Self> {
        let sa: ServiceAccountJson = serde_json::from_slice(json_bytes).map_err(|e| {
            Error::new(
                Kind::InvalidCredentials,
                format!("invalid service account json: {e}"),
            )
        })?;
        let pem_block = pem::parse(sa.private_key.expose_secret().as_bytes()).map_err(|e| {
            Error::new(
                Kind::InvalidCredentials,
                format!("invalid service account PEM private key: {e}"),
            )
        })?;
        let key_pair = RsaKeyPair::from_pkcs8(pem_block.contents())
            .or_else(|_| RsaKeyPair::from_der(pem_block.contents()))
            .map_err(|e| {
                Error::new(
                    Kind::InvalidCredentials,
                    format!("unsupported RSA private key format: {e}"),
                )
            })?;
        let token_uri = if sa.token_uri.trim().is_empty() {
            DEFAULT_TOKEN_URI.into()
        } else {
            sa.token_uri
        };
        Ok(Self {
            client_email: sa.client_email,
            token_uri,
            scope: scope.into(),
            key_pair: Arc::new(key_pair),
            http,
            cache: Mutex::new(None),
        })
    }

    fn build_signed_jwt(&self) -> Result<String> {
        let now = Utc::now().timestamp();
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256","typ":"JWT"}"#);
        let claims = serde_json::json!({
            "iss": self.client_email,
            "scope": self.scope,
            "aud": self.token_uri,
            "iat": now,
            "exp": now.saturating_add(3600),
        });
        let claims_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
        let signing_input = format!("{header}.{claims_b64}");
        let rng = SystemRandom::new();
        let mut sig = vec![0u8; self.key_pair.public().modulus_len()];
        self.key_pair
            .sign(&RSA_PKCS1_SHA256, &rng, signing_input.as_bytes(), &mut sig)
            .map_err(|_| Error::new(Kind::InvalidCredentials, "failed signing RS256 JWT"))?;
        let sig_b64 = URL_SAFE_NO_PAD.encode(&sig);
        Ok(format!("{signing_input}.{sig_b64}"))
    }
}

#[async_trait]
impl TokenProvider for ServiceAccountTokenProvider {
    async fn access_token(&self) -> Result<SecretString> {
        let mut guard = self.cache.lock().await;
        if let Some(c) = &*guard
            && Instant::now() < c.expires_at
        {
            return Ok(c.token.clone());
        }
        let assertion = self.build_signed_jwt()?;
        let form = [
            ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
            ("assertion", assertion.as_str()),
        ];
        let resp = self
            .http
            .post(&self.token_uri)
            .form(&form)
            .send()
            .await
            .map_err(|e| Error::new(Kind::ProviderUnavailable, format!("sa token request failed: {e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(Error::new(
                Kind::InvalidCredentials,
                format!("service account token exchange failed ({status}): {text}"),
            ));
        }
        let parsed: TokenResponse = resp
            .json()
            .await
            .map_err(|e| Error::new(Kind::InvalidCredentials, format!("sa token decode: {e}")))?;
        let ttl = parsed.expires_in.saturating_sub(60).max(30);
        let token = SecretString::new(parsed.access_token);
        *guard = Some(CachedToken {
            token: token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl),
        });
        Ok(token)
    }
}
