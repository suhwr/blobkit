//! Timestamp encoding/decoding compatible with both Go SQLite drivers and `chrono`.
//!
//! Go SQLite drivers (`modernc.org/sqlite`, `mattn/go-sqlite3`) format UTC timestamps either as
//! RFC3339 (`2026-01-02T03:04:05.123456789Z`) or space-separated (`2026-01-02 03:04:05.123456789+00:00`).
//! Writing fixed-width UTC RFC3339 ensures lexicographical SQLite `<=` / `>=` comparisons are
//! exact and readable by Go's `sql.Scanner`.

use chrono::{DateTime, NaiveDateTime, Utc};

use blobkit_core::error::{Error, Kind, Result};

/// Encodes a UTC timestamp in space-separated fixed-width UTC format matching Go's SQLite driver
/// (`"2026-01-02 03:04:05.123456789+00:00"`), ensuring exact lexicographical SQLite comparisons
/// across mixed Go/Rust databases.
#[must_use]
pub fn format_sqlite_ts(ts: DateTime<Utc>) -> String {
    ts.format("%Y-%m-%d %H:%M:%S%.9f+00:00").to_string()
}

/// Parses timestamps written by either Rust (`format_sqlite_ts`) or Go SQLite drivers.
pub fn parse_sqlite_ts(raw: &str) -> Result<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.with_timezone(&Utc));
    }
    // Handle Go `time.Time.String()` format: `2026-01-02 03:04:05.123456789 +0000 UTC`
    // and SQLite formats: `2026-01-02 03:04:05+00:00`, `2026-01-02 03:04:05 UTC`
    let normalized = if let Some(s) = trimmed.strip_suffix(" UTC") {
        let s = s.trim_end();
        // If Go already included a numeric offset like ` +0000` or `+00:00`, keep it as-is.
        if s.ends_with("00")
            && (s.contains(" +") || s.contains(" -") || s.contains('+') || s.contains(':'))
            && DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f %z")
                .or_else(|_| DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S %z"))
                .is_ok()
        {
            s.to_owned()
        } else {
            format!("{s}+00:00")
        }
    } else if let Some(s) = trimmed.strip_suffix('Z') {
        format!("{s}+00:00")
    } else {
        trimmed.to_owned()
    };
    let formats = [
        "%Y-%m-%d %H:%M:%S%.f %z",
        "%Y-%m-%d %H:%M:%S %z",
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%:z",
        "%Y-%m-%dT%H:%M:%S%.f%:z",
        "%Y-%m-%dT%H:%M:%S%:z",
    ];
    for fmt in formats {
        if let Ok(dt) = DateTime::parse_from_str(&normalized, fmt) {
            return Ok(dt.with_timezone(&Utc));
        }
    }
    let naive_formats = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"];
    for fmt in naive_formats {
        if let Ok(naive) = NaiveDateTime::parse_from_str(&normalized, fmt) {
            return Ok(naive.and_utc());
        }
    }
    Err(Error::new(
        Kind::Other,
        format!("unparseable sqlite timestamp: {raw:?}"),
    ))
}

pub fn parse_sqlite_opt_ts(raw: Option<String>) -> Result<Option<DateTime<Utc>>> {
    match raw {
        None => Ok(None),
        Some(s) if s.trim().is_empty() => Ok(None),
        Some(s) => parse_sqlite_ts(&s).map(Some),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn parses_go_and_rust_sqlite_timestamps() {
        let expected = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let samples = [
            "2026-01-02T03:04:05Z",
            "2026-01-02T03:04:05.000000000Z",
            "2026-01-02 03:04:05+00:00",
            "2026-01-02 03:04:05.000000000+00:00",
            "2026-01-02 03:04:05 UTC",
            "2026-01-02 03:04:05",
        ];
        for s in samples {
            assert_eq!(parse_sqlite_ts(s).unwrap(), expected, "sample={s}");
        }
    }
}
