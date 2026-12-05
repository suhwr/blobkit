//! `validate_key` / `escape_url_path` against Go (`tests/golden/keys.json`, made by
//! `tools/golden/gen.sh` from Go `ValidateKey` / `EscapeURLPath`).
#![allow(clippy::unwrap_used)]

use blobkit::Kind;
use blobkit::key::{escape_url_path, validate_key};

#[derive(serde::Deserialize)]
struct Row {
    key: String,
    result: String,
    escaped: String,
}

#[test]
fn keys_match_go() {
    let rows: Vec<Row> = serde_json::from_str(include_str!("golden/keys.json")).unwrap();
    assert!(rows.len() >= 46);
    let mut bad = Vec::new();
    for r in &rows {
        let got = match validate_key(&r.key) {
            Ok(()) => "ok",
            Err(Kind::SecurityViolation) => "security_violation",
            Err(Kind::InvalidKey) => "invalid_key",
            Err(_) => "other",
        };
        if got != r.result {
            bad.push(format!("validate {:?}: go={} rust={got}", r.key, r.result));
        }
        let esc = escape_url_path(&r.key);
        if esc != r.escaped {
            bad.push(format!("escape {:?}: go={} rust={esc}", r.key, r.escaped));
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}
