//! Pure-Rust AWS Signature Version 4 (`AWS4-HMAC-SHA256`) request signing and URL presigning.

use std::collections::BTreeMap;
use std::time::Duration;

use blobkit_core::SecretString;
use blobkit_core::error::{Error, Kind, Result};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// AWS SigV4 URI encoding set (unreserved: `A-Z a-z 0-9 - _ . ~`).
const AWS_QUERY_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

const AWS_PATH_ENCODE: &AsciiSet = &AWS_QUERY_ENCODE.remove(b'/');

/// Credentials required for AWS SigV4 signing.
#[derive(Debug, Clone)]
pub struct Credentials {
    pub access_key_id: String,
    pub secret_access_key: SecretString,
    pub session_token: Option<SecretString>,
    pub region: String,
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    let mut mac = HmacSha256::new_from_slice(key)
        .map_err(|e| Error::new(Kind::InvalidCredentials, format!("hmac key error: {e}")))?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn signing_key(secret: &SecretString, date_stamp: &str, region: &str, service: &str) -> Result<Vec<u8>> {
    let mut k_secret = Vec::with_capacity(4 + secret.len());
    k_secret.extend_from_slice(b"AWS4");
    k_secret.extend_from_slice(secret.expose_secret().as_bytes());
    let k_date = hmac_sha256(&k_secret, date_stamp.as_bytes())?;
    let k_region = hmac_sha256(&k_date, region.as_bytes())?;
    let k_service = hmac_sha256(&k_region, service.as_bytes())?;
    hmac_sha256(&k_service, b"aws4_request")
}

#[must_use]
pub fn canonical_uri(path: &str) -> String {
    if path.is_empty() {
        return "/".into();
    }
    let prefixed = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    utf8_percent_encode(&prefixed, AWS_PATH_ENCODE).to_string()
}

#[must_use]
pub fn canonical_query(params: &[(String, String)]) -> String {
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| {
            (
                utf8_percent_encode(k, AWS_QUERY_ENCODE).to_string(),
                utf8_percent_encode(v, AWS_QUERY_ENCODE).to_string(),
            )
        })
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Parameters for SigV4 header signing.
pub struct SignRequest<'a> {
    pub method: &'a str,
    pub host: &'a str,
    pub path: &'a str,
    pub query: &'a [(String, String)],
    pub extra_headers: &'a BTreeMap<String, String>,
    pub payload_sha256: &'a str,
    pub now: DateTime<Utc>,
}

/// Parameters for SigV4 query-string presigning.
pub struct PresignRequest<'a> {
    pub scheme: &'a str,
    pub host: &'a str,
    pub path: &'a str,
    pub method: &'a str,
    pub expiry: Duration,
    pub extra_query: &'a [(String, String)],
    pub signed_headers: &'a BTreeMap<String, String>,
    pub now: DateTime<Utc>,
}

/// AWS SigV4 Trimall: trims leading/trailing whitespace and collapses internal runs of spaces.
fn collapse_header_whitespace(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    let mut prev_space = false;
    for ch in v.trim().chars() {
        if ch == ' ' || ch == '\t' {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out
}

/// Computes `Authorization`, `x-amz-date`, `x-amz-content-sha256`, and optional `x-amz-security-token`.
pub fn sign_headers(
    creds: &Credentials,
    req: &SignRequest<'_>,
) -> Result<BTreeMap<String, String>> {
    let amz_date = req.now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = req.now.format("%Y%m%d").to_string();

    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in req.extra_headers {
        headers.insert(k.to_ascii_lowercase(), collapse_header_whitespace(v));
    }
    headers.insert("host".into(), req.host.to_owned());
    headers.insert("x-amz-content-sha256".into(), req.payload_sha256.to_owned());
    headers.insert("x-amz-date".into(), amz_date.clone());
    if let Some(tok) = &creds.session_token
        && !tok.is_empty()
    {
        headers.insert(
            "x-amz-security-token".into(),
            tok.expose_secret().to_owned(),
        );
    }

    let mut canonical_headers = String::new();
    let mut signed_names = Vec::with_capacity(headers.len());
    for (k, v) in &headers {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_names.push(k.as_str());
    }
    let signed_headers = signed_names.join(";");

    let canonical_request = format!(
        "{}\n{}\n{}\n{canonical_headers}\n{signed_headers}\n{}",
        req.method,
        canonical_uri(req.path),
        canonical_query(req.query),
        req.payload_sha256,
    );
    let scope = format!("{date_stamp}/{}/s3/aws4_request", creds.region);
    let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");

    let key = signing_key(&creds.secret_access_key, &date_stamp, &creds.region, "s3")?;
    let sig = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes())?);

    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
        creds.access_key_id
    );

    let mut out = BTreeMap::new();
    out.insert("authorization".into(), auth);
    out.insert("x-amz-date".into(), amz_date);
    out.insert("x-amz-content-sha256".into(), req.payload_sha256.to_owned());
    if let Some(tok) = &creds.session_token
        && !tok.is_empty()
    {
        out.insert(
            "x-amz-security-token".into(),
            tok.expose_secret().to_owned(),
        );
    }
    Ok(out)
}

/// Generates a SigV4 query-string presigned URL valid for `req.expiry`.
pub fn presign_url(creds: &Credentials, req: &PresignRequest<'_>) -> Result<String> {
    let amz_date = req.now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = req.now.format("%Y%m%d").to_string();
    let scope = format!("{date_stamp}/{}/s3/aws4_request", creds.region);
    let expires_secs = req.expiry.as_secs().clamp(1, 7 * 24 * 3600).to_string();

    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in req.signed_headers {
        headers.insert(k.to_ascii_lowercase(), collapse_header_whitespace(v));
    }
    headers.insert("host".into(), req.host.to_owned());

    let mut canonical_headers = String::new();
    let mut signed_names = Vec::with_capacity(headers.len());
    for (k, v) in &headers {
        canonical_headers.push_str(k);
        canonical_headers.push(':');
        canonical_headers.push_str(v);
        canonical_headers.push('\n');
        signed_names.push(k.as_str());
    }
    let signed_headers_str = signed_names.join(";");

    let mut params: Vec<(String, String)> = req.extra_query.to_vec();
    params.push(("X-Amz-Algorithm".into(), "AWS4-HMAC-SHA256".into()));
    params.push((
        "X-Amz-Credential".into(),
        format!("{}/{scope}", creds.access_key_id),
    ));
    params.push(("X-Amz-Date".into(), amz_date.clone()));
    params.push(("X-Amz-Expires".into(), expires_secs));
    params.push(("X-Amz-SignedHeaders".into(), signed_headers_str.clone()));
    if let Some(tok) = &creds.session_token
        && !tok.is_empty()
    {
        params.push((
            "X-Amz-Security-Token".into(),
            tok.expose_secret().to_owned(),
        ));
    }

    let cq = canonical_query(&params);
    let cu = canonical_uri(req.path);
    let canonical_request = format!(
        "{}\n{cu}\n{cq}\n{canonical_headers}\n{signed_headers_str}\nUNSIGNED-PAYLOAD",
        req.method
    );
    let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");
    let key = signing_key(&creds.secret_access_key, &date_stamp, &creds.region, "s3")?;
    let sig = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes())?);

    Ok(format!(
        "{}://{}{cu}?{cq}&X-Amz-Signature={sig}",
        req.scheme, req.host
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn sigv4_signs_and_presigns_deterministically() {
        let creds = Credentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: SecretString::from("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
            session_token: None,
            region: "us-east-1".into(),
        };
        let now = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let empty_hash = hex::encode(Sha256::digest(b""));
        let hdrs = sign_headers(
            &creds,
            &SignRequest {
                method: "GET",
                host: "examplebucket.s3.amazonaws.com",
                path: "/test.txt",
                query: &[],
                extra_headers: &BTreeMap::new(),
                payload_sha256: &empty_hash,
                now,
            },
        )
        .unwrap();
        assert!(hdrs.get("authorization").unwrap().starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260102/us-east-1/s3/aws4_request"));

        let url = presign_url(
            &creds,
            &PresignRequest {
                scheme: "https",
                host: "examplebucket.s3.amazonaws.com",
                path: "/test.txt",
                method: "GET",
                expiry: Duration::from_secs(900),
                extra_query: &[],
                signed_headers: &BTreeMap::new(),
                now,
            },
        )
        .unwrap();
        assert!(url.contains("X-Amz-Algorithm=AWS4-HMAC-SHA256"));
        assert!(url.contains("X-Amz-Signature="));
    }
}
