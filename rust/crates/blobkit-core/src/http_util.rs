//! Shared HTTP request header utilities for remote storage drivers (S3, GCS, Azure, WebDAV, GDrive).

use chrono::{DateTime, Utc};

use crate::object::GetOptions;

/// Formats a UTC timestamp as an RFC 7231 IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`).
#[must_use]
pub fn format_http_date(dt: DateTime<Utc>) -> String {
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

/// Collects standard HTTP Range and RFC 7232 conditional GET headers from [`GetOptions`].
#[must_use]
pub fn get_condition_headers(opts: &GetOptions) -> Vec<(&'static str, String)> {
    let mut headers = Vec::new();
    if !opts.range.is_empty() {
        headers.push(("range", opts.range.clone()));
    }
    if !opts.if_match.is_empty() {
        headers.push(("if-match", opts.if_match.clone()));
    }
    if !opts.if_none_match.is_empty() {
        headers.push(("if-none-match", opts.if_none_match.clone()));
    }
    if let Some(t) = opts.if_modified_since {
        headers.push(("if-modified-since", format_http_date(t)));
    }
    if let Some(t) = opts.if_unmodified_since {
        headers.push(("if-unmodified-since", format_http_date(t)));
    }
    headers
}
