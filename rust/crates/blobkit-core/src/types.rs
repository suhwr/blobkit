//! Type-safe domain primitives that eliminate invalid states at compile time:
//! - [`ExpectedSize`]: replaces negative-size / `explicit_size` boolean ambiguity;
//! - [`PartNumber`]: enforces part numbers `>= 1` at the type level;
//! - [`ByteRange`]: checked RFC 7233 `bytes=…` range parsing shared across all drivers.

use std::num::NonZeroU16;

use crate::error::{Error, Kind, Result};
use crate::object::PutOptions;

/// Exact vs unknown payload size for streaming ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExpectedSize {
    /// Stream length is not declared upfront; read until EOF.
    #[default]
    Unknown,
    /// Stream MUST yield exactly `n` bytes (short read or surplus byte fails with `SizeMismatch`).
    Exact(u64),
}

impl ExpectedSize {
    /// Derives [`ExpectedSize`] from Go-compatible [`PutOptions`].
    ///
    /// Returns `Err(Kind::SizeMismatch)` if `explicit_size` is set with a negative `size`.
    pub fn from_put_options(opts: &PutOptions) -> Result<Self> {
        if opts.explicit_size {
            let n = u64::try_from(opts.size).map_err(|_| {
                Error::new(
                    Kind::SizeMismatch,
                    format!("negative explicit size: {}", opts.size),
                )
            })?;
            Ok(Self::Exact(n))
        } else if opts.size > 0 {
            let n = u64::try_from(opts.size)
                .map_err(|_| Error::new(Kind::SizeMismatch, "invalid size"))?;
            Ok(Self::Exact(n))
        } else {
            Ok(Self::Unknown)
        }
    }

    /// Converts to `Option<u64>` for readers expecting an optional exact bound.
    #[must_use]
    pub const fn as_option(self) -> Option<u64> {
        match self {
            Self::Unknown => None,
            Self::Exact(n) => Some(n),
        }
    }
}

/// Validated multipart part number (`1..=65535`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartNumber(NonZeroU16);

impl PartNumber {
    /// Creates a `PartNumber` from a raw `u16` (`0` is rejected).
    pub fn new(n: u16) -> Result<Self> {
        NonZeroU16::new(n)
            .map(Self)
            .ok_or_else(|| Error::new(Kind::MultipartInvalidState, "part number must be >= 1"))
    }

    /// Converts a Go-compatible `i32` part number into [`PartNumber`].
    pub fn from_i32(n: i32) -> Result<Self> {
        let v = u16::try_from(n).map_err(|_| {
            Error::new(
                Kind::MultipartInvalidState,
                format!("part number out of range: {n}"),
            )
        })?;
        Self::new(v)
    }

    #[must_use]
    pub const fn get(self) -> u16 {
        self.0.get()
    }

    #[must_use]
    pub const fn as_i32(self) -> i32 {
        self.0.get() as i32
    }
}

/// Inclusive resolved byte range `[start, end]` against a known object length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    /// Number of bytes covered by this inclusive range (checked against overflow).
    #[must_use]
    pub fn len(self) -> u64 {
        self.end.saturating_sub(self.start).saturating_add(1)
    }

    #[must_use]
    pub const fn is_empty(self) -> bool {
        false
    }

    /// Parses an HTTP `Range` header (`bytes=a-b`, `bytes=a-`, `bytes=-suffix`) against `total`.
    ///
    /// Matches Go BlobKit semantics:
    /// - Empty header or non-`bytes=` unit returns `Ok(None)` (full object).
    /// - Malformed syntax or out-of-bounds range returns `Err(Kind::Other)`.
    /// - `total == 0` with a `bytes=` range returns `Err(Kind::Other)`.
    pub fn parse(header: &str, total: u64) -> Result<Option<Self>> {
        let Some(spec) = header.strip_prefix("bytes=") else {
            return Ok(None);
        };
        let parts: Vec<&str> = spec.split('-').collect();
        let [raw_start, raw_end] = parts.as_slice() else {
            return Err(Error::new(Kind::Other, format!("invalid range: {header}")));
        };
        if total == 0 {
            return Err(Error::new(
                Kind::PreconditionFailed,
                format!("range out of bounds for empty object: {header}"),
            ));
        }
        let last = total.saturating_sub(1);
        let (start, end) = match (*raw_start, *raw_end) {
            ("", "") => {
                return Err(Error::new(Kind::Other, format!("invalid range: {header}")));
            }
            ("", suffix_str) => {
                let suffix: u64 = suffix_str
                    .parse()
                    .map_err(|_| Error::new(Kind::Other, format!("invalid range: {header}")))?;
                if suffix == 0 {
                    return Err(Error::new(
                        Kind::PreconditionFailed,
                        format!("range out of bounds: {header}"),
                    ));
                }
                let start = total.saturating_sub(suffix);
                (start, last)
            }
            (start_str, "") => {
                let start: u64 = start_str
                    .parse()
                    .map_err(|_| Error::new(Kind::Other, format!("invalid range: {header}")))?;
                (start, last)
            }
            (start_str, end_str) => {
                let start: u64 = start_str
                    .parse()
                    .map_err(|_| Error::new(Kind::Other, format!("invalid range: {header}")))?;
                let end: u64 = end_str
                    .parse()
                    .map_err(|_| Error::new(Kind::Other, format!("invalid range: {header}")))?;
                if start > end {
                    return Err(Error::new(
                        Kind::PreconditionFailed,
                        format!("range out of bounds: {header}"),
                    ));
                }
                (start, end.min(last))
            }
        };
        if start > end || start >= total {
            return Err(Error::new(
                Kind::PreconditionFailed,
                format!("range out of bounds: {header}"),
            ));
        }
        Ok(Some(Self { start, end }))
    }

    /// Formats as an HTTP `Range` header value (`bytes=start-end`).
    #[must_use]
    pub fn to_http_header(self) -> String {
        format!("bytes={}-{}", self.start, self.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_range_parsing_matches_go() {
        assert_eq!(
            ByteRange::parse("bytes=2-4", 10).unwrap(),
            Some(ByteRange { start: 2, end: 4 })
        );
        assert_eq!(
            ByteRange::parse("bytes=7-", 10).unwrap(),
            Some(ByteRange { start: 7, end: 9 })
        );
        assert_eq!(
            ByteRange::parse("bytes=-3", 10).unwrap(),
            Some(ByteRange { start: 7, end: 9 })
        );
        assert_eq!(
            ByteRange::parse("bytes=-30", 10).unwrap(),
            Some(ByteRange { start: 0, end: 9 })
        );
        assert_eq!(
            ByteRange::parse("bytes=8-100", 10).unwrap(),
            Some(ByteRange { start: 8, end: 9 })
        );
        assert_eq!(ByteRange::parse("items=0-1", 10).unwrap(), None);
        assert!(ByteRange::parse("bytes=10-12", 10).is_err());
        assert!(ByteRange::parse("bytes=5-2", 10).is_err());
        assert!(ByteRange::parse("bytes=1-2-3", 10).is_err());
        assert!(ByteRange::parse("bytes=0-0", 0).is_err());
    }

    #[test]
    fn part_number_rejects_zero_and_negative() {
        assert!(PartNumber::new(0).is_err());
        assert!(PartNumber::from_i32(-1).is_err());
        assert!(PartNumber::from_i32(0).is_err());
        assert_eq!(PartNumber::from_i32(1).unwrap().get(), 1);
    }

    #[test]
    fn expected_size_rejects_negative_explicit() {
        let bad = PutOptions {
            size: -5,
            explicit_size: true,
            ..PutOptions::default()
        };
        assert_eq!(
            ExpectedSize::from_put_options(&bad).unwrap_err().kind,
            Kind::SizeMismatch
        );
    }
}
