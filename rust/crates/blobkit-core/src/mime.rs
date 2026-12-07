//! Streaming magic-byte MIME sniffer (`mime/sniffer.go`).
//!
//! Peeks at most [`SNIFF_SIZE`] (512) bytes from an [`AsyncRead`] body, detects the MIME type
//! from magic signatures with extension fallback, and chains the peeked bytes back onto the
//! stream so zero bytes are lost and full payloads are never buffered into RAM.

use tokio::io::AsyncReadExt;

use crate::error::Result;
use crate::object::Body;

/// Standard magic-byte inspection window (matching Go `http.DetectContentType`).
pub const SNIFF_SIZE: usize = 512;

/// Peeks up to 512 bytes from `body` to determine the content MIME type and returns a
/// reconstructed [`Body`] that replays those bytes followed by the remainder of the stream.
///
/// If `hint_mime` is non-empty and not `application/octet-stream`, it takes precedence without
/// consuming any bytes from `body`.
pub async fn sniff_body(
    mut body: Body,
    filename: &str,
    hint_mime: &str,
) -> Result<(Body, String)> {
    let trimmed_hint = hint_mime.trim();
    if !trimmed_hint.is_empty() && !trimmed_hint.eq_ignore_ascii_case("application/octet-stream") {
        return Ok((body, trimmed_hint.to_owned()));
    }

    let mut buf = vec![0u8; SNIFF_SIZE];
    let mut filled = 0usize;
    while filled < SNIFF_SIZE {
        let Some(dst) = buf.get_mut(filled..) else {
            break;
        };
        let n = body.read(dst).await?;
        if n == 0 {
            break;
        }
        filled = filled.saturating_add(n);
    }
    buf.truncate(filled);

    let detected = detect_mime(&buf, filename);
    let reconstructed: Body = Box::pin(std::io::Cursor::new(buf).chain(body));
    Ok((reconstructed, detected))
}

/// Detects MIME type from magic byte signatures with file-extension fallback.
#[must_use]
pub fn detect_mime(sample: &[u8], filename: &str) -> String {
    if sample.is_empty() {
        return extension_mime(filename).unwrap_or_else(|| "application/octet-stream".into());
    }

    if let Some(sig) = detect_magic_signature(sample) {
        return sig.to_owned();
    }

    let guessed = if is_probable_utf8_text(sample) {
        "text/plain"
    } else {
        "application/octet-stream"
    };

    if let Some(ext_mime) = extension_mime(filename) {
        return ext_mime;
    }

    guessed.to_owned()
}

fn detect_magic_signature(sample: &[u8]) -> Option<&'static str> {
    // WebP: RIFF ???? WEBP
    if sample.get(0..4) == Some(b"RIFF") && sample.get(8..12) == Some(b"WEBP") {
        return Some("image/webp");
    }
    // WAV: RIFF ???? WAVE
    if sample.get(0..4) == Some(b"RIFF") && sample.get(8..12) == Some(b"WAVE") {
        return Some("audio/wav");
    }
    // AVI: RIFF ???? AVI
    if sample.get(0..4) == Some(b"RIFF") && sample.get(8..12) == Some(b"AVI ") {
        return Some("video/avi");
    }
    // PNG
    if sample.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    // JPEG
    if sample.starts_with(b"\xff\xd8\xff") {
        return Some("image/jpeg");
    }
    // GIF
    if sample.starts_with(b"GIF87a") || sample.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    // BMP
    if sample.starts_with(b"BM") {
        return Some("image/bmp");
    }
    // ICO
    if sample.starts_with(&[0x00, 0x00, 0x01, 0x00]) {
        return Some("image/x-icon");
    }
    // WebM / EBML
    if sample.starts_with(&[0x1A, 0x45, 0xDF, 0xA3]) {
        return Some("video/webm");
    }
    // PDF
    if sample.starts_with(b"%PDF-") {
        return Some("application/pdf");
    }
    // Ogg Vorbis/Opus
    if sample.starts_with(b"OggS") {
        return Some("audio/ogg");
    }
    // MP4 / ISO BMFF: ????ftyp
    if sample.get(4..8) == Some(b"ftyp") {
        return Some("video/mp4");
    }
    // UTF-16 BOMs must NOT be misclassified as MP3 sync bytes (0xFF 0xFE).
    if sample.starts_with(&[0xFF, 0xFE]) || sample.starts_with(&[0xFE, 0xFF]) {
        return None;
    }
    // MP3 (ID3 tag or valid MPEG audio frame sync: 11 sync bits + non-reserved layer bits)
    if sample.starts_with(b"ID3")
        || (sample.first() == Some(&0xFF)
            && sample
                .get(1)
                .is_some_and(|b| (b & 0xE0) == 0xE0 && (b & 0x06) != 0 && *b != 0xFF))
    {
        return Some("audio/mpeg");
    }
    // GZIP
    if sample.starts_with(&[0x1F, 0x8B, 0x08]) {
        return Some("application/gzip");
    }
    // ZIP
    if sample.starts_with(b"PK\x03\x04") {
        return Some("application/zip");
    }
    // WASM
    if sample.starts_with(b"\x00asm") {
        return Some("application/wasm");
    }
    // Windows PE / DOS executable
    if sample.starts_with(b"MZ") {
        return Some("application/x-dosexec");
    }
    // ELF executable
    if sample.starts_with(b"\x7FELF") {
        return Some("application/x-elf");
    }
    // Shell script shebang
    if sample.starts_with(b"#!") {
        return Some("application/x-sh");
    }

    let trimmed = trim_ascii_whitespace(sample);
    if trimmed.is_empty() {
        return None;
    }

    // HTML detection (Go `http.DetectContentType` tag list with tag-terminating delimiter so
    // `<header>` is not misclassified as `<head>`).
    let html_tags: &[&[u8]] = &[
        b"<!doctype html",
        b"<html",
        b"<head",
        b"<script",
        b"<iframe",
        b"<h1",
        b"<div",
        b"<font",
        b"<table",
        b"<a",
        b"<style",
        b"<title",
        b"<b",
        b"<body",
        b"<br",
        b"<p",
        b"<!--",
    ];
    if html_tags.iter().any(|tag| starts_with_html_tag(trimmed, tag)) {
        return Some("text/html");
    }

    // SVG XML
    if (trimmed.starts_with(b"<?xml") || trimmed.starts_with(b"<svg"))
        && contains_subslice(trimmed, b"<svg")
    {
        return Some("image/svg+xml");
    }

    // XML
    if trimmed.starts_with(b"<?xml") {
        return Some("text/xml");
    }

    // JSON object/array
    if (trimmed.starts_with(b"{") && trimmed.ends_with(b"}"))
        || (trimmed.starts_with(b"[") && trimmed.ends_with(b"]"))
    {
        return Some("application/json");
    }

    None
}

fn extension_mime(filename: &str) -> Option<String> {
    let ext_with_dot = crate::keygen::go_filepath_ext(filename);
    let ext = ext_with_dot.strip_prefix('.')?.to_ascii_lowercase();
    if ext.is_empty() {
        return None;
    }
    let custom = match ext.as_str() {
        "webp" => Some("image/webp"),
        "json" => Some("application/json"),
        "svg" => Some("image/svg+xml"),
        "mp4" => Some("video/mp4"),
        "mp3" => Some("audio/mpeg"),
        "ogg" => Some("audio/ogg"),
        "wav" => Some("audio/wav"),
        "pdf" => Some("application/pdf"),
        "csv" => Some("text/csv"),
        _ => None,
    };
    if let Some(m) = custom {
        return Some(m.to_owned());
    }
    mime_guess::from_ext(&ext)
        .first()
        .map(|m| clean_mime(m.as_ref()))
}

fn clean_mime(m: &str) -> String {
    m.split(';').next().unwrap_or(m).trim().to_owned()
}

fn trim_ascii_whitespace(mut s: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = s.split_first() {
        if first.is_ascii_whitespace() {
            s = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = s.split_last() {
        if last.is_ascii_whitespace() {
            s = rest;
        } else {
            break;
        }
    }
    s
}

fn starts_with_html_tag(haystack: &[u8], tag: &[u8]) -> bool {
    if !starts_with_ignore_ascii_case(haystack, tag) {
        return false;
    }
    if tag == b"<!--" {
        return true;
    }
    // Tag-terminating byte per WHATWG MIME sniffing / Go `net/http`: space, tab, CR, LF, or `>`.
    matches!(
        haystack.get(tag.len()),
        Some(b' ' | b'>' | b'\t' | b'\r' | b'\n')
    )
}

fn starts_with_ignore_ascii_case(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .get(..needle.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(needle))
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

fn is_probable_utf8_text(sample: &[u8]) -> bool {
    // Match Go `net/http.isBinaryByte`: reject NUL, non-text C0 controls (allowing TAB, LF, FF,
    // CR, ESC), and DEL (0x7F).
    !sample.iter().any(|&b| {
        matches!(b, 0x00..=0x08 | 0x0B | 0x0E..=0x1A | 0x1C..=0x1F | 0x7F)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::body;

    #[test]
    fn detects_magic_signatures() {
        assert_eq!(detect_mime(b"\x89PNG\r\n\x1a\nrest", "a.bin"), "image/png");
        assert_eq!(detect_mime(b"RIFF1234WEBPdata", "x.bin"), "image/webp");
        assert_eq!(detect_mime(b"OggS....", "x.bin"), "audio/ogg");
        assert_eq!(detect_mime(b"0000ftypisom", "x.bin"), "video/mp4");
        assert_eq!(detect_mime(b"<html><body>hi</body></html>", "evil.jpg"), "text/html");
        assert_eq!(detect_mime(b"MZ\x90\x00", "fake.png"), "application/x-dosexec");
        assert_eq!(detect_mime(b"#!/bin/sh\necho hi", "pic.png"), "application/x-sh");
        assert_eq!(detect_mime(b"{\"ok\":true}", "data.txt"), "application/json");
        assert_eq!(detect_mime(b"", "photo.webp"), "image/webp");
    }

    #[tokio::test]
    async fn sniff_body_preserves_all_bytes() {
        let payload = b"\x89PNG\r\n\x1a\n".iter().chain(b"hello world".iter()).copied().collect::<Vec<_>>();
        let (mut rebuilt, mime) = sniff_body(body(payload.clone()), "img.bin", "").await.unwrap();
        assert_eq!(mime, "image/png");
        let mut out = Vec::new();
        rebuilt.read_to_end(&mut out).await.unwrap();
        assert_eq!(out, payload);
    }
}
