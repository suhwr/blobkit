//! Public & CDN URL resolvers (`url.go`).

use std::time::Duration;

use crate::key::escape_url_path;

/// Default validity period for presigned URLs (15 minutes).
pub const DEFAULT_PRESIGN_EXPIRY: Duration = Duration::from_secs(15 * 60);

/// Maps a storage object key to a public or CDN access URL.
pub trait UrlResolver: Send + Sync {
    fn resolve_url(&self, key: &str) -> String;
}

/// Resolves keys against a base CDN domain (`https://cdn.example.com/<escaped-key>`).
#[derive(Debug, Clone)]
pub struct CdnResolver {
    base_url: String,
}

impl CdnResolver {
    #[must_use]
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_owned(),
        }
    }
}

impl UrlResolver for CdnResolver {
    fn resolve_url(&self, key: &str) -> String {
        if self.base_url.is_empty() || key.is_empty() {
            return String::new();
        }
        format!("{}/{}", self.base_url, escape_url_path(key))
    }
}

/// Resolves path-style S3 URLs (`<endpoint>/<bucket>/<escaped-key>`).
#[derive(Debug, Clone)]
pub struct S3PathResolver {
    endpoint: String,
    bucket: String,
}

impl S3PathResolver {
    #[must_use]
    pub fn new(endpoint: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            bucket: bucket.into(),
        }
    }
}

impl UrlResolver for S3PathResolver {
    fn resolve_url(&self, key: &str) -> String {
        if self.endpoint.is_empty() || self.bucket.is_empty() || key.is_empty() {
            return String::new();
        }
        format!("{}/{}/{}", self.endpoint, self.bucket, escape_url_path(key))
    }
}

/// Adapts any closure into a [`UrlResolver`].
pub struct CustomUrlResolver<F>(pub F);

impl<F> UrlResolver for CustomUrlResolver<F>
where
    F: Fn(&str) -> String + Send + Sync,
{
    fn resolve_url(&self, key: &str) -> String {
        (self.0)(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolvers_escape_paths_like_go() {
        let cdn = CdnResolver::new("https://cdn.example.com/");
        assert_eq!(
            cdn.resolve_url("users/a b/ü.txt"),
            "https://cdn.example.com/users/a%20b/%C3%BC.txt"
        );
        let s3 = S3PathResolver::new("https://s3.local/", "media");
        assert_eq!(
            s3.resolve_url("/dir/a+b.png"),
            "https://s3.local/media/dir/a+b.png"
        );
    }
}
