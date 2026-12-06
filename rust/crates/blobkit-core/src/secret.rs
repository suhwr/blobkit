//! Secret value wrapper with automatic memory zeroization and redacted formatting.
//!
//! Credentials (API tokens, AWS keys, OAuth secrets, PEM private keys, SFTP/WebDAV passwords)
//! MUST be stored in [`SecretString`] rather than plain `String` so they cannot accidentally
//! leak into `Debug`/`Display` logs or remain uncleared in heap memory after drop.

use std::fmt;

use subtle::ConstantTimeEq;
use zeroize::Zeroize;

/// A heap-allocated secret string that:
/// - zeroizes its buffer on [`Drop`];
/// - prints `[REDACTED]` for both [`fmt::Debug`] and [`fmt::Display`];
/// - compares equality in constant time via [`subtle::ConstantTimeEq`];
/// - intentionally does **not** implement `serde::Serialize` so secrets cannot be
///   accidentally serialized into logs or API responses.
#[derive(Clone, Default)]
pub struct SecretString(String);

impl Drop for SecretString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl SecretString {
    /// Wraps a secret string.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Exposes the underlying secret value explicitly at the call site where it is needed
    /// (e.g. signing a request or authenticating a connection).
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Returns `true` if the secret is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the byte length of the secret.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl From<String> for SecretString {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for SecretString {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl PartialEq for SecretString {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_bytes().ct_eq(other.0.as_bytes()).into()
    }
}

impl Eq for SecretString {}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl<'de> serde::Deserialize<'de> for SecretString {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_debug_and_display() {
        let s = SecretString::new("super-secret-token-123");
        assert_eq!(format!("{s:?}"), "[REDACTED]");
        assert_eq!(format!("{s}"), "[REDACTED]");
        assert_eq!(s.expose_secret(), "super-secret-token-123");
    }

    #[test]
    fn constant_time_equality() {
        let a = SecretString::from("alpha");
        let b = SecretString::from("alpha");
        let c = SecretString::from("beta");
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn deserializes_from_json() {
        let parsed: SecretString = serde_json::from_str("\"my-key\"").unwrap();
        assert_eq!(parsed.expose_secret(), "my-key");
    }
}
