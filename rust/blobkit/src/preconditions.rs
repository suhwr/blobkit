//! `CheckPreconditions` (`preconditions.go`): RFC 7232 with 1-second precision; weak ETags never
//! satisfy `If-Match`.

use chrono::{DateTime, Timelike, Utc};

use crate::error::Kind;
use crate::object::GetOptions;

fn trunc(t: DateTime<Utc>) -> DateTime<Utc> {
    t.with_nanosecond(0).unwrap_or(t)
}

/// `mod_time = None` is Go's zero time.
pub fn check_preconditions(
    etag: &str,
    mod_time: Option<DateTime<Utc>>,
    o: &GetOptions,
) -> Result<(), Kind> {
    let t = etag.trim();
    let is_weak = t.starts_with("W/");
    let clean = t.strip_prefix("W/").unwrap_or(t).trim_matches('"');
    if !o.if_match.is_empty() {
        if o.if_match == "*" {
            if clean.is_empty() && mod_time.is_none() {
                return Err(Kind::PreconditionFailed);
            }
        } else {
            if is_weak {
                return Err(Kind::PreconditionFailed);
            }
            let matched = o
                .if_match
                .split(',')
                .map(str::trim)
                .filter(|m| !m.starts_with("W/"))
                .any(|m| m.trim_matches('"') == clean);
            if !matched {
                return Err(Kind::PreconditionFailed);
            }
        }
    }
    if !o.if_none_match.is_empty() {
        if o.if_none_match == "*" {
            return Err(Kind::PreconditionFailed);
        }
        let hit = o
            .if_none_match
            .split(',')
            .map(str::trim)
            .any(|m| m.strip_prefix("W/").unwrap_or(m).trim_matches('"') == clean);
        if hit {
            return Err(Kind::PreconditionFailed);
        }
    }
    if let (true, Some(since), Some(mt)) =
        (o.if_none_match.is_empty(), o.if_modified_since, mod_time)
        && trunc(mt) <= trunc(since)
    {
        return Err(Kind::PreconditionFailed);
    }
    if let (true, Some(since), Some(mt)) = (o.if_match.is_empty(), o.if_unmodified_since, mod_time)
        && trunc(mt) > trunc(since)
    {
        return Err(Kind::PreconditionFailed);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn rfc7232_like_go() {
        let mt = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 10).unwrap()
            + chrono::Duration::milliseconds(700);
        let e = "\"abc\"";
        let ok = |o: GetOptions| check_preconditions(e, Some(mt), &o);
        let g = GetOptions::default;
        assert_eq!(
            ok(GetOptions {
                if_match: "\"abc\"".into(),
                ..g()
            }),
            Ok(())
        );
        assert_eq!(
            ok(GetOptions {
                if_match: "\"x\", \"abc\"".into(),
                ..g()
            }),
            Ok(())
        );
        assert_eq!(
            ok(GetOptions {
                if_match: "W/\"abc\"".into(),
                ..g()
            }),
            Err(Kind::PreconditionFailed)
        );
        assert_eq!(
            check_preconditions(
                "W/\"abc\"",
                Some(mt),
                &GetOptions {
                    if_match: "\"abc\"".into(),
                    ..g()
                }
            ),
            Err(Kind::PreconditionFailed)
        );
        assert_eq!(
            ok(GetOptions {
                if_match: "*".into(),
                ..g()
            }),
            Ok(())
        );
        assert_eq!(
            check_preconditions(
                "",
                None,
                &GetOptions {
                    if_match: "*".into(),
                    ..g()
                }
            ),
            Err(Kind::PreconditionFailed)
        );
        assert_eq!(
            ok(GetOptions {
                if_none_match: "W/\"abc\"".into(),
                ..g()
            }),
            Err(Kind::PreconditionFailed)
        );
        assert_eq!(
            ok(GetOptions {
                if_none_match: "*".into(),
                ..g()
            }),
            Err(Kind::PreconditionFailed)
        );
        assert_eq!(
            ok(GetOptions {
                if_none_match: "\"zzz\"".into(),
                ..g()
            }),
            Ok(())
        );
        // 1-second precision: same second counts as "not modified since".
        let same = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 10).unwrap();
        assert_eq!(
            ok(GetOptions {
                if_modified_since: Some(same),
                ..g()
            }),
            Err(Kind::PreconditionFailed)
        );
        assert_eq!(
            ok(GetOptions {
                if_modified_since: Some(same - chrono::Duration::seconds(1)),
                ..g()
            }),
            Ok(())
        );
        assert_eq!(
            ok(GetOptions {
                if_unmodified_since: Some(same),
                ..g()
            }),
            Ok(())
        );
        assert_eq!(
            ok(GetOptions {
                if_unmodified_since: Some(same - chrono::Duration::seconds(1)),
                ..g()
            }),
            Err(Kind::PreconditionFailed)
        );
        // If-None-Match disables If-Modified-Since; If-Match disables If-Unmodified-Since.
        assert_eq!(
            ok(GetOptions {
                if_none_match: "\"zzz\"".into(),
                if_modified_since: Some(same),
                ..g()
            }),
            Ok(())
        );
        assert_eq!(
            ok(GetOptions {
                if_match: "\"abc\"".into(),
                if_unmodified_since: Some(same - chrono::Duration::seconds(1)),
                ..g()
            }),
            Ok(())
        );
    }
}
