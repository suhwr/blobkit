//! Phase 6 property-based & adversarial fuzzing verification suite (100% offline & deterministic).
//!
//! Covers Go's `property_test.go`, `fuzz_test.go`, plus Rust-specific XML/ByteRange/Pipeline hardening:
//! - CLM-013: Error sanitization (`sanitize_error_message`) across 20,000 adversarial inputs.
//! - CLM-014: Exact byte accounting across randomized sizes [0..65536] + short/surplus abort.
//! - CLM-015: RFC 7232 HTTP precondition parity across 20,000 randomized ETag & timestamp pairs.
//! - Key security invariants (`validate_key` & `ValidatedKey`) across 20,000 adversarial inputs.
//! - Hardened XML parser (`parse_xml`) across 10,000 adversarial & XXE/depth-bomb inputs.
//! - Checked RFC 7233 `ByteRange::parse` across 10,000 randomized headers & sizes.

use std::io::Cursor;
use std::sync::Arc;

use blobkit::client::ClientBuilder;
use blobkit::error::{Kind, sanitize_error_message};
use blobkit::key::{ValidatedKey, validate_key};
use blobkit::keygen::{
    DatePrefixGenerator, HashShardedGenerator, KeyGenerator, KeyInput, UuidV7Generator,
};
use blobkit::object::{GetOptions, PutOptions};
use blobkit::preconditions::check_preconditions;
use blobkit::provider::memory::{self, MemoryDriver};
use blobkit::types::ByteRange;
use blobkit::xml::{MAX_XML_DEPTH, parse_xml};
use chrono::{Duration, TimeZone, Utc};
use tokio::io::AsyncReadExt;

/// Deterministic xorshift64* PRNG for reproducible offline property/fuzz runs.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            out.push((self.next_u64() & 0xFF) as u8);
        }
        out
    }
}

#[tokio::test]
async fn property_exact_byte_length_and_short_or_surplus_reads() {
    let driver = Arc::new(MemoryDriver::new(memory::Config {
        bucket: "prop-bucket".into(),
        ..memory::Config::default()
    }));
    let client = ClientBuilder::new().driver(driver).build().unwrap();
    let mut rng = Rng::new(0x5EED_C0DE_0014);

    // 64 randomized payloads spanning 0 bytes up to 65535 bytes (matches Go TestProperty_ExactByteLength)
    for i in 0..64 {
        let size = match i {
            0 => 0,
            1 => 1,
            2 => 512,
            3 => 65_535,
            _ => rng.range(65_536),
        };
        let payload = rng.bytes(size);
        let obj = client
            .put(
                Box::pin(Cursor::new(payload.clone())),
                PutOptions {
                    explicit_size: true,
                    size: size as i64,
                    ..PutOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(obj.size, size as i64);

        let head = client.head(&obj.key).await.unwrap();
        assert_eq!(head.size, size as i64);

        let mut reader = client.get(&obj.key, &GetOptions::default()).await.unwrap();
        let mut downloaded = Vec::new();
        reader.body.read_to_end(&mut downloaded).await.unwrap();
        assert_eq!(downloaded, payload);

        // Short read (declare size + 1) must fail with SizeMismatch.
        let short_err = client
            .put(
                Box::pin(Cursor::new(payload.clone())),
                PutOptions {
                    explicit_size: true,
                    size: (size as i64) + 1,
                    ..PutOptions::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(short_err.kind, Kind::SizeMismatch);

        // Surplus read (declare size - 1 when size > 0) must fail with SizeMismatch.
        if size > 0 {
            let surplus_err = client
                .put(
                    Box::pin(Cursor::new(payload)),
                    PutOptions {
                        explicit_size: true,
                        size: (size as i64) - 1,
                        ..PutOptions::default()
                    },
                )
                .await
                .unwrap_err();
            assert_eq!(surplus_err.kind, Kind::SizeMismatch);
        }

        client.delete(&obj.key).await.unwrap();
    }
}

#[test]
fn property_key_generators_always_produce_valid_keys() {
    let mut rng = Rng::new(0x5EED_6E11_0001);
    let alphabet = b"abcdefghijklmnopqrstuvwxyz0123456789-_";
    let uuid_gen = UuidV7Generator;
    let date_gen = DatePrefixGenerator;
    let hash_gen = HashShardedGenerator::default();

    for _ in 0..200 {
        let ns_len = 1 + rng.range(16);
        let ns: String = (0..ns_len)
            .map(|_| alphabet[rng.range(alphabet.len())] as char)
            .collect();
        let input = KeyInput {
            namespace: ns,
            filename: "report final (2026).PDF".into(),
            ..KeyInput::default()
        };
        for generator in [
            &uuid_gen as &dyn KeyGenerator,
            &date_gen as &dyn KeyGenerator,
            &hash_gen as &dyn KeyGenerator,
        ] {
            let k = generator.generate(&input).unwrap();
            assert!(
                ValidatedKey::parse(k.as_str()).is_ok(),
                "generated invalid key: {k:?}"
            );
        }
    }
}

#[test]
fn fuzz_validate_key_20k_cases() {
    let seeds = [
        "avatar.png",
        "users/123/profile.jpg",
        "documents/2026/report.pdf",
        "",
        "../secret",
        "foo/../../bar",
        "/absolute/path",
        "double//slash",
        "null\0byte",
        "back\\slash",
        "foo%2e%2ebar",
        "foo%252e%252ebar",
        "foo%25252e%25252ebar",
        "dir%2fsecret",
        "unicode\u{202E}override",
        "unicode\u{2066}isolate",
        "fullwidth\u{FF0F}slash",
        "fullwidth\u{FF3C}backslash",
        "control\r\nchar",
    ];

    let atoms: &[&str] = &[
        "a",
        "z",
        "0",
        "/",
        "\\",
        ".",
        "..",
        "%2e",
        "%2f",
        "%25",
        "%5c",
        "%00",
        "\0",
        "\r",
        "\n",
        "\x1f",
        "\x7f",
        "\u{202E}",
        "\u{2066}",
        "\u{FF0F}",
        "\u{FF3C}",
        " ",
        "-",
        "_",
    ];

    let check_invariants = |key: &str| {
        if validate_key(key).is_ok() {
            assert!(!key.is_empty());
            assert!(key.len() <= 1024);
            assert!(!key.starts_with('/') && !key.starts_with('\\'));
            assert!(!key.contains('\0'));
            for ch in key.chars() {
                let cp = ch as u32;
                assert!(cp >= 0x20 && cp != 0x7F, "control char leaked: {key:?}");
                assert!(!(0x202A..=0x202E).contains(&cp), "bidi override leaked: {key:?}");
                assert!(!(0x2066..=0x2069).contains(&cp), "bidi isolate leaked: {key:?}");
                assert!(cp != 0xFF0F && cp != 0xFF3C, "fullwidth slash leaked: {key:?}");
            }
            let mut cur = key.to_owned();
            for _ in 0..3 {
                let norm = cur.replace('\\', "/");
                for seg in norm.split('/') {
                    let clean = seg.trim();
                    assert!(clean != "." && clean != "..", "traversal leaked: {key:?}");
                }
                let next = percent_encoding::percent_decode_str(&cur)
                    .decode_utf8_lossy()
                    .into_owned();
                if next == cur {
                    break;
                }
                cur = next;
            }
        }
    };

    for s in seeds {
        check_invariants(s);
    }

    let mut rng = Rng::new(0xFA22_4E70_0001);
    for _ in 0..20_000 {
        let count = 1 + rng.range(12);
        let mut s = String::new();
        for _ in 0..count {
            s.push_str(atoms[rng.range(atoms.len())]);
        }
        check_invariants(&s);
    }
}

#[test]
fn fuzz_sanitize_error_message_20k_cases() {
    let mut rng = Rng::new(0xFA22_5A11_0013);
    let alnum = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    for i in 0..20_000 {
        let tok: String = (0..24)
            .map(|_| alnum[rng.range(alnum.len())] as char)
            .collect();
        let aws_key: String = (0..16)
            .map(|_| b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"[rng.range(36)] as char)
            .collect();
        let full_aws = format!("AKIA{aws_key}");

        let raw = match i % 7 {
            0 => format!("Authorization: Bearer {tok} failed on 10.0.{}.{}:9000", i % 255, (i / 255) % 255),
            1 => format!("Authorization: Basic {tok} while dialing 127.0.0.1:8080"),
            2 => format!("https://storage.local/obj?token={tok}&sig={tok}"),
            3 => format!("AWS error for key {full_aws} on 192.168.1.{}:443", i % 254 + 1),
            4 => format!(r#"{{"client_secret":"{tok}","access_token":"{tok}"}}"#),
            5 => format!("-----BEGIN RSA PRIVATE KEY-----\n{tok}\n-----END RSA PRIVATE KEY-----"),
            _ => format!("dial tcp [fc00::1]:8080: password={tok}"),
        };

        let sanitized = sanitize_error_message(&raw);
        assert!(
            !sanitized.contains(&tok),
            "secret token leaked at iter {i}: {sanitized}"
        );
        assert!(
            !sanitized.contains(&full_aws),
            "AWS key leaked at iter {i}: {sanitized}"
        );
        assert!(
            !(sanitized.contains("-----BEGIN") && sanitized.contains("PRIVATE KEY-----")),
            "PEM private key leaked at iter {i}: {sanitized}"
        );
    }
}

#[test]
fn fuzz_check_preconditions_20k_cases() {
    let mut rng = Rng::new(0xFA22_7232_0015);
    let etags = [
        "",
        "\"abc\"",
        "W/\"abc\"",
        "\"def\"",
        "W/\"def\"",
        "*",
        "\"abc\", \"def\"",
        "W/\"abc\", \"xyz\"",
    ];
    let base = Utc.with_ymd_and_hms(2026, 6, 1, 12, 0, 0).unwrap();

    for _ in 0..20_000 {
        let obj_etag = etags[rng.range(etags.len())];
        let if_match = etags[rng.range(etags.len())];
        let if_none_match = etags[rng.range(etags.len())];
        let delta_ms = (rng.range(10_000) as i64) - 5_000;
        let obj_time = base + Duration::milliseconds(delta_ms);
        let cond_time = base + Duration::seconds((rng.range(10) as i64) - 5);

        let opts = GetOptions {
            if_match: if_match.to_owned(),
            if_none_match: if_none_match.to_owned(),
            if_modified_since: if rng.range(2) == 0 { Some(cond_time) } else { None },
            if_unmodified_since: if rng.range(2) == 0 { Some(cond_time) } else { None },
            ..GetOptions::default()
        };
        let res = check_preconditions(obj_etag, Some(obj_time), &opts);
        // Any Err must specifically be PreconditionFailed (never Other/panic).
        if let Err(kind) = res {
            assert_eq!(kind, Kind::PreconditionFailed);
        }
    }

    // Explicit 1-second HTTP date precision parity (sub-second nanos truncated).
    let t_with_nanos = base + Duration::milliseconds(900);
    let opts = GetOptions {
        if_modified_since: Some(base),
        ..GetOptions::default()
    };
    assert_eq!(
        check_preconditions("\"abc\"", Some(t_with_nanos), &opts).unwrap_err(),
        Kind::PreconditionFailed
    );
}

#[test]
fn fuzz_xml_parser_10k_cases() {
    let mut rng = Rng::new(0xFA22_0000_0001);
    let tokens = [
        "<a>", "</a>", "<b/>", "<D:x>", "</D:x>", "text", "&amp;", "&lt;", "&#65;", "&#x41;",
        "<!--c-->", "<?xml version=\"1.0\"?>", "<![CDATA[hi]]>", "<", ">", "\"", "'", "/",
    ];

    for _ in 0..10_000 {
        let n = 1 + rng.range(16);
        let mut s = String::new();
        for _ in 0..n {
            s.push_str(tokens[rng.range(tokens.len())]);
        }
        // Must NEVER panic on arbitrary malformed XML.
        let _ = parse_xml(&s);
    }

    // XXE & depth bomb always yield Kind::SecurityViolation.
    for dtd in [
        "<!DOCTYPE x [<!ENTITY a 'b'>]><r/>",
        "<!doctype html><r/>",
        "<r><!ENTITY xxe SYSTEM 'file:///etc/passwd'></r>",
    ] {
        assert_eq!(parse_xml(dtd).unwrap_err().kind, Kind::SecurityViolation);
    }
    let bomb = format!(
        "{}{}",
        "<a>".repeat(MAX_XML_DEPTH + 10),
        "</a>".repeat(MAX_XML_DEPTH + 10)
    );
    assert_eq!(parse_xml(&bomb).unwrap_err().kind, Kind::SecurityViolation);
}

#[test]
fn property_byte_range_parsing_10k_cases() {
    let mut rng = Rng::new(0xFA22_7233_0001);
    for _ in 0..10_000 {
        let total = rng.next_u64() % 1_000_000;
        let a = rng.next_u64() % 1_200_000;
        let b = rng.next_u64() % 1_200_000;
        let header = match rng.range(5) {
            0 => format!("bytes={a}-{b}"),
            1 => format!("bytes={a}-"),
            2 => format!("bytes=-{a}"),
            3 => "items=0-5".to_owned(),
            _ => format!("bytes={a}-{b}-extra"),
        };
        if let Ok(Some(br)) = ByteRange::parse(&header, total) {
            assert!(br.start <= br.end, "invalid range {br:?} for {header}");
            assert!(br.end < total, "range past EOF {br:?} >= {total}");
            assert_eq!(br.len(), br.end - br.start + 1);
        }
    }
}
