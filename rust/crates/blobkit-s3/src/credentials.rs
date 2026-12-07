//! Pure-Rust AWS credential chain (`AWS_*` env vars + `~/.aws/credentials` INI profiles).

use std::path::PathBuf;

use blobkit_core::secret::SecretString;

/// Parsed AWS credential triple from environment or shared credentials file.
#[derive(Debug, Clone)]
pub struct ResolvedAwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: SecretString,
    pub session_token: Option<SecretString>,
}

/// Parses an AWS `~/.aws/credentials` INI payload for `profile` (e.g. `"default"`).
#[must_use]
pub fn parse_aws_credentials_ini(content: &str, profile: &str) -> Option<ResolvedAwsCredentials> {
    let target = profile.trim();
    let mut in_section = false;
    let mut access_key = String::new();
    let mut secret_key = String::new();
    let mut session_token = String::new();

    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(rest) = line.strip_prefix('[')
            && let Some(section) = rest.strip_suffix(']')
        {
            let name = section.trim();
            let normalized = name.strip_prefix("profile ").map(str::trim).unwrap_or(name);
            in_section = normalized == target;
            continue;
        }
        if !in_section {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_owned();
            match key.as_str() {
                "aws_access_key_id" => access_key = val,
                "aws_secret_access_key" => secret_key = val,
                "aws_session_token" => session_token = val,
                _ => {}
            }
        }
    }

    if access_key.is_empty() || secret_key.is_empty() {
        return None;
    }
    Some(ResolvedAwsCredentials {
        access_key_id: access_key,
        secret_access_key: SecretString::new(secret_key),
        session_token: if session_token.is_empty() {
            None
        } else {
            Some(SecretString::new(session_token))
        },
    })
}

/// Resolves credentials from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` env vars first,
/// falling back to `AWS_SHARED_CREDENTIALS_FILE` or `$HOME/.aws/credentials`.
#[must_use]
pub fn resolve_default_credentials() -> Option<ResolvedAwsCredentials> {
    if let (Ok(ak), Ok(sk)) = (
        std::env::var("AWS_ACCESS_KEY_ID"),
        std::env::var("AWS_SECRET_ACCESS_KEY"),
    ) && !ak.trim().is_empty()
        && !sk.trim().is_empty()
    {
        let st = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(SecretString::new);
        return Some(ResolvedAwsCredentials {
            access_key_id: ak.trim().to_owned(),
            secret_access_key: SecretString::new(sk.trim().to_owned()),
            session_token: st,
        });
    }

    let profile = std::env::var("AWS_PROFILE")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "default".into());
    let path: PathBuf = if let Ok(custom) = std::env::var("AWS_SHARED_CREDENTIALS_FILE")
        && !custom.trim().is_empty()
    {
        PathBuf::from(custom.trim())
    } else if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home).join(".aws").join("credentials")
    } else {
        return None;
    };
    let content = std::fs::read_to_string(path).ok()?;
    parse_aws_credentials_ini(&content, &profile)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_default_and_named_ini_profiles() {
        let ini = r#"
# comment
[default]
aws_access_key_id = AKIADEFAULT123
aws_secret_access_key = default-secret

[profile prod]
aws_access_key_id = AKIAPROD456
aws_secret_access_key = prod-secret
aws_session_token = prod-token
"#;
        let def = parse_aws_credentials_ini(ini, "default").unwrap();
        assert_eq!(def.access_key_id, "AKIADEFAULT123");
        assert_eq!(def.secret_access_key.expose_secret(), "default-secret");
        assert!(def.session_token.is_none());

        let prod = parse_aws_credentials_ini(ini, "prod").unwrap();
        assert_eq!(prod.access_key_id, "AKIAPROD456");
        assert_eq!(prod.secret_access_key.expose_secret(), "prod-secret");
        assert_eq!(
            prod.session_token.as_ref().unwrap().expose_secret(),
            "prod-token"
        );
        assert!(parse_aws_credentials_ini(ini, "missing").is_none());
    }
}
