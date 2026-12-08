//! AWS SigV4 verification (algorithm `AWS4-HMAC-SHA256`) for the S3
//! surface (Plan 3, Task 8). Canonical Request, StringToSign, signing-key
//! chain (kDate -> kRegion -> kService -> kSigning) and constant-time
//! comparison of the signature.
//!
//! Payload rule (plan decision, LAN trust): `x-amz-content-sha256` is
//! accepted as the declared value — real hex SHA256 OR the word
//! `UNSIGNED-PAYLOAD`; content integrity comes from BLAKE3/manifest,
//! not from this check. If the header is missing, the hash of the empty
//! body applies (what an AWS-conform client without header assumes
//! itself).
//!
//! Skew window (Plan 5, Task 9): `x-amz-date` must lie within ±15
//! minutes of the server clock — outside -> [`SigV4Error::RequestTimeTooSkewed`]
//! (S3 code `RequestTimeTooSkewed`, 403). This is the replay bound of
//! the LAN surface; the documented LAN trust bound (no TLS) stays a
//! design decision. Edge case: exactly ±15 minutes is still accepted
//! (AWS semantics "too large" = strictly greater).

use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::users::S3User;

/// Request parts that the axum handler (Task 10) assembles from
/// `HeaderMap` + request: method, path, raw query (without leading `?`)
/// and the headers as pairs (names lowercased). Deliberately without
/// axum/http dependency — the handler does the conversion.
#[derive(Debug)]
pub struct RequestParts<'a> {
    pub method: &'a str,
    /// Path as sent (S3 does not normalize); empty counts as "/".
    pub path: &'a str,
    pub query: &'a str,
    /// Headers as (name, value) pairs; `host`, `x-amz-date` and
    /// `authorization` are needed, `x-amz-content-sha256` optional.
    pub headers: &'a [(&'a str, &'a str)],
}

#[derive(Debug, Error)]
pub enum SigV4Error {
    #[error("header missing: {0}")]
    MissingHeader(&'static str),
    #[error("SigV4 data malformed: {0}")]
    Malformed(String),
    #[error("credential names a foreign access key")]
    CredentialMismatch,
    #[error("signature does not match")]
    SignatureMismatch,
    /// `x-amz-date` lies outside the ±15-minute window (Plan 5,
    /// Task 9) — the replay bound of the LAN surface.
    #[error("x-amz-date outside the skew window (±15 minutes)")]
    RequestTimeTooSkewed,
}

/// Skew window: ±15 minutes around the server clock (S3 semantics:
/// "too large" = strictly greater — exactly ±15 minutes still counts as
/// inside).
const SKEW_WINDOW_SECS: u64 = 15 * 60;

/// Credential scope from the Authorization header:
/// `access_key/date/region/service/term`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Credential<'a> {
    pub access_key: &'a str,
    pub date: &'a str,
    pub region: &'a str,
    pub service: &'a str,
    pub term: &'a str,
}

/// Parses the authorization value and returns (credential, signed
/// headers, signature). Checks scope form (5 parts, 8-digit date) and
/// that service is `s3` and term `aws4_request` — this end verifies
/// only for that.
pub fn parse_authorization(
    value: &str,
) -> Result<(Credential<'_>, Vec<String>, String), SigV4Error> {
    let rest = value
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or_else(|| SigV4Error::Malformed("algorithm is not AWS4-HMAC-SHA256".into()))?;
    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;
    for part in rest.split(',') {
        let part = part.trim();
        let (key, val) = part.split_once('=').ok_or_else(|| {
            SigV4Error::Malformed(format!("authorization part without '=': {part}"))
        })?;
        match key.trim() {
            "Credential" => credential = Some(val.trim()),
            "SignedHeaders" => signed_headers = Some(val.trim()),
            "Signature" => signature = Some(val.trim()),
            other => {
                return Err(SigV4Error::Malformed(format!(
                    "unknown authorization field: {other}"
                )))
            }
        }
    }
    let credential =
        credential.ok_or_else(|| SigV4Error::Malformed("credential missing".into()))?;
    let signed_headers =
        signed_headers.ok_or_else(|| SigV4Error::Malformed("SignedHeaders missing".into()))?;
    let signature = signature.ok_or_else(|| SigV4Error::Malformed("signature missing".into()))?;

    let scope: Vec<&str> = credential.split('/').collect();
    if scope.len() != 5 {
        return Err(SigV4Error::Malformed(
            "credential scope needs 5 parts (access_key/date/region/service/term)".into(),
        ));
    }
    let cred = Credential {
        access_key: scope[0],
        date: scope[1],
        region: scope[2],
        service: scope[3],
        term: scope[4],
    };
    if cred.access_key.is_empty()
        || cred.date.len() != 8
        || !cred.date.bytes().all(|b| b.is_ascii_digit())
        || cred.region.is_empty()
    {
        return Err(SigV4Error::Malformed(
            "credential scope incomplete (access_key/8-digit date/region)".into(),
        ));
    }
    if cred.service != "s3" || cred.term != "aws4_request" {
        return Err(SigV4Error::Malformed(format!(
            "scope here only for s3/aws4_request, got: {}/{}",
            cred.service, cred.term
        )));
    }

    let signed: Vec<String> = signed_headers
        .split(';')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if !signed.iter().any(|s| s == "host") {
        return Err(SigV4Error::Malformed(
            "SignedHeaders needs at least host".into(),
        ));
    }
    if signature.len() != 64 || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(SigV4Error::Malformed(
            "signature must be 64 hex characters".into(),
        ));
    }
    Ok((cred, signed, signature.to_string()))
}

/// Verifies a SigV4-signed request against the user. The access key in
/// the credential must match the passed user (otherwise
/// [`SigV4Error::CredentialMismatch`] — the lookup in the user register
/// is done by Task 10 via [`parse_authorization`]).
pub fn verify_sigv4(req: &RequestParts<'_>, user: &S3User) -> Result<(), SigV4Error> {
    verify_sigv4_at(req, user, SystemTime::now())
}

/// Like [`verify_sigv4`], but with injectable clock ([`SystemTime`]) —
/// the seam for the skew window tests (the edge case exactly ±15
/// minutes would otherwise be a race against the real clock). Product
/// path: [`verify_sigv4`] with `SystemTime::now()`.
pub(crate) fn verify_sigv4_at(
    req: &RequestParts<'_>,
    user: &S3User,
    now: SystemTime,
) -> Result<(), SigV4Error> {
    let auth = header(req, "authorization").ok_or(SigV4Error::MissingHeader("authorization"))?;
    let (cred, signed, given_sig) = parse_authorization(auth)?;
    if cred.access_key != user.access_key {
        return Err(SigV4Error::CredentialMismatch);
    }
    let amz_date = header(req, "x-amz-date").ok_or(SigV4Error::MissingHeader("x-amz-date"))?;
    // AWS rule: the date from X-Amz-Date must match the credential
    // scope.
    if amz_date.get(..8) != Some(cred.date) {
        return Err(SigV4Error::Malformed(
            "x-amz-date does not match the credential scope".into(),
        ));
    }
    // Skew window (Plan 5, Task 9): x-amz-date must lie within ±15
    // minutes of the server clock — outside -> RequestTimeTooSkewed
    // (403). Edge inclusive: exactly ±15 minutes still counts as inside
    // (AWS semantics "too large" = strictly greater). Malformed stamps
    // -> Malformed (avoid wrong diagnosis: no skew problem, but broken
    // date).
    let req_secs = amz_epoch_secs(amz_date).ok_or_else(|| {
        SigV4Error::Malformed("x-amz-date needs the form YYYYMMDDTHHMMSSZ".into())
    })?;
    let now_secs = now
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if now_secs.abs_diff(req_secs) > SKEW_WINDOW_SECS {
        return Err(SigV4Error::RequestTimeTooSkewed);
    }
    // Declared payload hash; if the header is missing, the hash of the
    // empty body applies (plan decision: UNSIGNED-PAYLOAD and real hex
    // are accepted, integrity comes from BLAKE3/manifest).
    let empty_hash = sha256_hex(b"");
    let payload_hash = header(req, "x-amz-content-sha256")
        .map(str::trim)
        .unwrap_or(&empty_hash);
    let canonical = canonical_request(req, &signed, payload_hash)?;
    let scope = format!(
        "{}/{}/{}/{}",
        cred.date, cred.region, cred.service, cred.term
    );
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date.trim(),
        scope,
        sha256_hex(canonical.as_bytes())
    );
    let key = signing_key(
        &user.secret,
        cred.date,
        cred.region,
        cred.service,
        cred.term,
    );
    let expected = hmac_hex(&key, to_sign.as_bytes());
    // Constant-time comparison (house pattern like
    // `nodaric-raftbase::http`).
    if constant_time_eq(expected.as_bytes(), given_sig.as_bytes()) {
        Ok(())
    } else {
        Err(SigV4Error::SignatureMismatch)
    }
}

fn header<'a>(req: &RequestParts<'a>, name: &str) -> Option<&'a str> {
    req.headers
        .iter()
        .find(|(h, _)| h.eq_ignore_ascii_case(name))
        .map(|(_, v)| *v)
}

/// Canonical Request per AWS spec: method, path, sorted query,
/// canonical headers of the signed list, signed header names, payload
/// hash. The header block carries a trailing '\n' per header (AWS docs:
/// "ends with a newline") — the empty field before the signed names
/// comes from the separating '\n' of the chain.
fn canonical_request(
    req: &RequestParts<'_>,
    signed: &[String],
    payload_hash: &str,
) -> Result<String, SigV4Error> {
    let path = if req.path.is_empty() { "/" } else { req.path };
    let mut headers_block = String::new();
    for name in signed {
        let value = header(req, name)
            .ok_or_else(|| SigV4Error::Malformed(format!("signed header missing: {name}")))?;
        headers_block.push_str(name);
        headers_block.push(':');
        headers_block.push_str(&normalize_header_value(value));
        headers_block.push('\n');
    }
    Ok(format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        req.method.to_ascii_uppercase(),
        path,
        canonical_query(req.query),
        headers_block,
        signed.join(";"),
        payload_hash
    ))
}

/// AWS: leading/trailing spaces off, inner runs of spaces collapsed to
/// one character.
fn normalize_header_value(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Canonical query per SigV4 spec (Task 13): every pair is
/// percent-decoded and re-encoded per component (unreserved =
/// A-Za-z0-9 + '-','.','_','~', RFC 3986), then sorted. This form
/// serves both client worlds: botocore/aws-cli sends the already
/// encoded query 1:1 and signs the same — decode+re-encode is for
/// well-formed encoding identical (round trip; no %25 double
/// encoding). s3fs by contrast sends the RAW query (e.g. `delimiter=/`)
/// but signs the encoded form (`delimiter=%2F`, s3fs urlEncodeQuery) —
/// without decode+re-encode that would be a SignatureMismatch.
/// Broken percent encoding (no valid UTF-8 after decode) falls back to
/// the raw pair (documented shortcut — such queries do not come from
/// spec clients).
fn canonical_query(query: &str) -> String {
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (canonical_component(k), canonical_component(v))
        })
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// One canonical query component: decode + re-encode with the
/// unreserved set (RFC 3986). Broken encoding -> raw (shortcut).
fn canonical_component(s: &str) -> String {
    match percent_encoding::percent_decode(s.as_bytes()).decode_utf8() {
        Ok(decoded) => {
            let mut out = String::with_capacity(decoded.len());
            for b in decoded.as_bytes() {
                if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                    out.push(*b as char);
                } else {
                    out.push_str(&format!("%{b:02X}"));
                }
            }
            out
        }
        Err(_) => s.to_string(),
    }
}

/// HMAC-SHA256 without extra dependency (sha2 0.11 has no HMAC): block
/// length 64, key pre-hashed on overrun.
fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(BLOCK + msg.len());
    inner.extend(k.iter().map(|b| b ^ 0x36));
    inner.extend_from_slice(msg);
    let inner_hash = Sha256::digest(&inner);
    let mut outer = Vec::with_capacity(BLOCK + 32);
    outer.extend(k.iter().map(|b| b ^ 0x5c));
    outer.extend_from_slice(&inner_hash);
    Sha256::digest(&outer).into()
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn hmac_hex(key: &[u8], msg: &[u8]) -> String {
    hmac_sha256(key, msg)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Signing-key chain: kDate -> kRegion -> kService -> kSigning.
fn signing_key(secret: &str, date: &str, region: &str, service: &str, term: &str) -> [u8; 32] {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, term.as_bytes())
}

/// Days since the Unix epoch for a civil date (Howard Hinnant's
/// algorithm — without chrono dependency; 1970-01-01 = 0).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `x-amz-date` (YYYYMMDDTHHMMSSZ, UTC) -> seconds since the Unix
/// epoch. Format or range error -> `None` (caller: Malformed).
/// shortcut: invalid day numbers (e.g. Feb 30.) are normalized by
/// `days_from_civil` instead of rejected — the request fails only later
/// at the signature check; the skew date stays correct by a few days.
/// A request that comes this far already knows the secret.
fn amz_epoch_secs(stamp: &str) -> Option<u64> {
    let b = stamp.as_bytes();
    if b.len() != 16 || b[8] != b'T' || b[15] != b'Z' {
        return None;
    }
    if !b[..8].iter().all(u8::is_ascii_digit) || !b[9..15].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let y: i64 = stamp[..4].parse().ok()?;
    let m: i64 = stamp[4..6].parse().ok()?;
    let d: i64 = stamp[6..8].parse().ok()?;
    let hh: u64 = stamp[9..11].parse().ok()?;
    let mi: u64 = stamp[11..13].parse().ok()?;
    let s: u64 = stamp[13..15].parse().ok()?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mi > 59 || s > 59 {
        return None;
    }
    let epoch = days_from_civil(y, m, d);
    if epoch < 0 {
        return None;
    }
    Some(epoch as u64 * 86_400 + hh * 3600 + mi * 60 + s)
}

/// Comparison without early exit on the first deviation — house pattern
/// like in `nodaric-raftbase::http` (there private, hence the same
/// lineage here).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    diff == 0
}

/// `pub(crate)` since Task 3: the routes auth test reuses the signing
/// helper (`t_sign_at_now`) — one signer for the whole crate's tests.
#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    // ---------------------------------------------------------------------
    // Fixed vectors (from AWS docs / AWS test suite, independent ground
    // truth)
    // ---------------------------------------------------------------------

    /// AWS S3 docs example "GET Object": full set with canonical
    /// request text, signing key and signature.
    const S3_AK: &str = "AKIAIOSFODNN7EXAMPLE";
    const S3_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const S3_DATE: &str = "20130524";
    const S3_AMZ_DATE: &str = "20130524T000000Z";
    pub(crate) const EMPTY_SHA256: &str =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const S3_SIGNATURE: &str = "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
    const S3_CANONICAL: &str = "GET\n/test.txt\n\nhost:examplebucket.s3.amazonaws.com\nrange:bytes=0-9\nx-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nx-amz-date:20130524T000000Z\n\nhost;range;x-amz-content-sha256;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    /// Signing key of the chain for the same vector (docs computation).
    const S3_SIGNING_KEY: &str = "dbb893acc010964918f1fd433add87c70e8b0db6be30c1fbeafefa5ec6ba8378";

    /// AWS test suite "get-vanilla" (service `service`): validates the
    /// test signer itself before it produces more cases.
    const VANILLA_SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
    const VANILLA_SIGNATURE: &str =
        "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31";

    // ---------------------------------------------------------------------
    // Independent test signer (deliberately does NOT use the impl of
    // this module) — first validated against the two AWS fixed vectors.
    // ---------------------------------------------------------------------

    fn t_sha256_hex(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    fn t_hmac(key: &[u8], msg: &[u8]) -> [u8; 32] {
        const BLOCK: usize = 64;
        let mut k = [0u8; BLOCK];
        if key.len() > BLOCK {
            k[..32].copy_from_slice(&Sha256::digest(key));
        } else {
            k[..key.len()].copy_from_slice(key);
        }
        let mut inner = Vec::with_capacity(BLOCK + msg.len());
        inner.extend(k.iter().map(|b| b ^ 0x36));
        inner.extend_from_slice(msg);
        let inner_hash = Sha256::digest(&inner);
        let mut outer = Vec::with_capacity(BLOCK + 32);
        outer.extend(k.iter().map(|b| b ^ 0x5c));
        outer.extend_from_slice(&inner_hash);
        Sha256::digest(&outer).into()
    }

    /// Signs and returns only the hex signature. `query_canonical` is
    /// the already canonical query part — this way one can also sign
    /// with the sorting MISPLACED (negative case).
    #[allow(clippy::too_many_arguments)]
    fn t_sign(
        secret: &str,
        date: &str,
        amz_date: &str,
        region: &str,
        service: &str,
        method: &str,
        path: &str,
        query_canonical: &str,
        headers: &[(&str, &str)],
        signed: &[&str],
        payload_hash: &str,
    ) -> String {
        let mut block = String::new();
        for name in signed {
            let value = headers
                .iter()
                .find(|(h, _)| h.eq_ignore_ascii_case(name))
                .map(|(_, v)| *v)
                .unwrap_or("");
            block.push_str(name);
            block.push(':');
            block.push_str(value);
            block.push('\n');
        }
        let canonical = format!(
            "{method}\n{path}\n{query_canonical}\n{block}\n{}\n{payload_hash}",
            signed.join(";")
        );
        let scope = format!("{date}/{region}/{service}/aws4_request");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            t_sha256_hex(canonical.as_bytes())
        );
        let mut key = t_hmac(format!("AWS4{secret}").as_bytes(), date.as_bytes());
        key = t_hmac(&key, region.as_bytes());
        key = t_hmac(&key, service.as_bytes());
        key = t_hmac(&key, b"aws4_request");
        let sig = t_hmac(&key, to_sign.as_bytes());
        sig.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn t_user(access_key: &str, secret: &str) -> S3User {
        S3User {
            access_key: access_key.into(),
            secret: secret.into(),
            owner: String::new(),
            status: crate::users::SecretStatus::Active,
            created_ms: 0,
            label: String::new(),
        }
    }

    /// Headers of the S3 docs vector (owner-lease: host/range/content-sha/date).
    fn s3_headers() -> Vec<(&'static str, &'static str)> {
        vec![
            ("host", "examplebucket.s3.amazonaws.com"),
            ("range", "bytes=0-9"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", S3_AMZ_DATE),
        ]
    }

    fn s3_signed() -> Vec<String> {
        vec![
            "host".into(),
            "range".into(),
            "x-amz-content-sha256".into(),
            "x-amz-date".into(),
        ]
    }

    fn s3_authorization(signature: &str) -> String {
        format!(
            "AWS4-HMAC-SHA256 Credential={S3_AK}/{S3_DATE}/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature={signature}"
        )
    }

    /// RequestParts with extra Authorization header.
    fn with_auth<'a>(headers: &'a [(&'a str, &'a str)], auth: &'a str) -> Vec<(&'a str, &'a str)> {
        let mut h: Vec<(&str, &str)> = headers.to_vec();
        h.push(("authorization", auth));
        h
    }

    /// Epoch seconds -> x-amz-date stamp (YYYYMMDDTHHMMSSZ, UTC) — the
    /// inverse of the product parser, test-side (no chrono in workspace).
    fn t_epoch_to_amz(secs: u64) -> String {
        let days = (secs / 86_400) as i64;
        let rest = secs % 86_400;
        // Civil-from-days (Howard Hinnant): epoch days -> (year, month, day).
        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = z - era * 146_097;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
        let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
        let y = if m <= 2 { y + 1 } else { y };
        format!(
            "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
            rest / 3600,
            (rest % 3600) / 60,
            rest % 60
        )
    }

    /// Borrowed view for [`RequestParts`] (whose header field demands
    /// `&[(&str, &str)]`).
    fn t_borrow(pairs: &[(String, String)]) -> Vec<(&str, &str)> {
        pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    /// The S3 docs vector, signed at the CURRENT time (Plan-5-Task-9
    /// adaptation): the ±15-minute skew window rejects the fixed date
    /// of the vector (20130524). The signature logic is unchanged —
    /// `t_sign` stays pinned to the AWS fixed vector in
    /// `test_signer_uses_aws_test_vectors`; here only the date is
    /// dynamic. Returns the complete header list including
    /// Authorization (x-amz-date is inserted by the helper itself).
    /// `access_key`/`secret` name the user the request signs as —
    /// Task 3: the routes auth test signs two users with this one
    /// helper (same secret, only the status differs).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn t_sign_at_now(
        access_key: &str,
        secret: &str,
        method: &str,
        path: &str,
        query_canonical: &str,
        headers: &[(&str, &str)],
        signed: &[&str],
        payload_hash: &str,
    ) -> Vec<(String, String)> {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch?")
            .as_secs();
        let amz = t_epoch_to_amz(secs);
        let date: String = amz[..8].into();
        let mut full: Vec<(&str, &str)> = headers.to_vec();
        full.push(("x-amz-date", amz.as_str()));
        let sig = t_sign(
            secret,
            &date,
            &amz,
            "us-east-1",
            "s3",
            method,
            path,
            query_canonical,
            &full,
            signed,
            payload_hash,
        );
        let mut out: Vec<(String, String)> = full
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        out.push((
            "authorization".into(),
            format!(
                "AWS4-HMAC-SHA256 Credential={access_key}/{date}/us-east-1/s3/aws4_request, SignedHeaders={}, Signature={sig}",
                signed.join(";")
            ),
        ));
        out
    }

    #[test]
    fn test_signer_uses_aws_test_vectors() {
        // get-vanilla (service `service`): GET /, host + x-amz-date.
        let sig = t_sign(
            VANILLA_SECRET,
            "20150830",
            "20150830T123600Z",
            "us-east-1",
            "service",
            "GET",
            "/",
            "",
            &[
                ("host", "example.amazonaws.com"),
                ("x-amz-date", "20150830T123600Z"),
            ],
            &["host", "x-amz-date"],
            EMPTY_SHA256,
        );
        assert_eq!(sig, VANILLA_SIGNATURE, "get-vanilla Vector");
        // S3 docs example: full signature reproducible.
        let sig = t_sign(
            S3_SECRET,
            S3_DATE,
            S3_AMZ_DATE,
            "us-east-1",
            "s3",
            "GET",
            "/test.txt",
            "",
            &s3_headers(),
            &["host", "range", "x-amz-content-sha256", "x-amz-date"],
            EMPTY_SHA256,
        );
        assert_eq!(sig, S3_SIGNATURE, "S3-GET-Object Vector");
    }

    #[test]
    fn sigv4_valid_signature_ok() {
        // Adapted (Plan 5 Task 9): dynamic date — the skew window
        // rejects the fixed date of the vector; signature logic
        // unchanged (t_sign pinned at the AWS fixed vector, see test
        // above).
        let owned = t_sign_at_now(
            S3_AK,
            S3_SECRET,
            "GET",
            "/test.txt",
            "",
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("range", "bytes=0-9"),
                ("x-amz-content-sha256", EMPTY_SHA256),
            ],
            &["host", "range", "x-amz-content-sha256", "x-amz-date"],
            EMPTY_SHA256,
        );
        let headers = t_borrow(&owned);
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        let user = t_user(S3_AK, S3_SECRET);
        verify_sigv4(&req, &user).expect("AWS vector must pass");
    }

    #[test]
    fn canonical_request_exactly_like_aws_docs() {
        let headers = s3_headers();
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        let canonical = canonical_request(&req, &s3_signed(), EMPTY_SHA256).unwrap();
        assert_eq!(canonical, S3_CANONICAL);
    }

    #[test]
    fn signing_key_chain_like_aws_docs() {
        let key = signing_key(S3_SECRET, S3_DATE, "us-east-1", "s3", "aws4_request");
        let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, S3_SIGNING_KEY);
    }

    #[test]
    fn tampered_secret_rejected() {
        // Adapted (Plan 5 Task 9): dynamic date (see t_sign_at_now).
        let owned = t_sign_at_now(
            S3_AK,
            S3_SECRET,
            "GET",
            "/test.txt",
            "",
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("range", "bytes=0-9"),
                ("x-amz-content-sha256", EMPTY_SHA256),
            ],
            &["host", "range", "x-amz-content-sha256", "x-amz-date"],
            EMPTY_SHA256,
        );
        let headers = t_borrow(&owned);
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        let mut user = t_user(S3_AK, S3_SECRET);
        let mut bytes = user.secret.into_bytes();
        let last = bytes.len() - 1;
        bytes[last] = b'Z';
        user.secret = String::from_utf8(bytes).unwrap();
        assert!(matches!(
            verify_sigv4(&req, &user),
            Err(SigV4Error::SignatureMismatch)
        ));
    }

    #[test]
    fn missing_header_rejected() {
        // Without authorization: MissingHeader.
        let headers = s3_headers();
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        assert!(matches!(
            verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
            Err(SigV4Error::MissingHeader("authorization"))
        ));
        // Authorization present, but x-amz-date missing.
        let mut without_date: Vec<(&str, &str)> = headers
            .iter()
            .filter(|(k, _)| *k != "x-amz-date")
            .copied()
            .collect();
        let auth = s3_authorization(S3_SIGNATURE);
        without_date.push(("authorization", &auth));
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &without_date,
        };
        assert!(matches!(
            verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
            Err(SigV4Error::MissingHeader("x-amz-date"))
        ));
    }

    #[test]
    fn unsigned_payload_accepted() {
        // UNSIGNED-PAYLOAD as declared payload hash (plan decision).
        // Adapted (Plan 5 Task 9): dynamic date (see t_sign_at_now).
        let owned = t_sign_at_now(
            S3_AK,
            S3_SECRET,
            "PUT",
            "/bucket/object",
            "",
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ],
            &["host", "x-amz-content-sha256", "x-amz-date"],
            "UNSIGNED-PAYLOAD",
        );
        let headers = t_borrow(&owned);
        let req = RequestParts {
            method: "PUT",
            path: "/bucket/object",
            query: "",
            headers: &headers,
        };
        verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)).expect("UNSIGNED-PAYLOAD must count");
    }

    #[test]
    fn query_sorting_canonical() {
        // Adapted (Plan 5 Task 9): dynamic date (see t_sign_at_now).
        let base: &[(&str, &str)] = &[("host", "examplebucket.s3.amazonaws.com")];
        // Raw query unsorted, canonically signed WITH sorting.
        let owned_sorted = t_sign_at_now(
            S3_AK,
            S3_SECRET,
            "GET",
            "/bucket",
            "a=1&b=2",
            base,
            &["host", "x-amz-date"],
            EMPTY_SHA256,
        );
        let headers_sorted = t_borrow(&owned_sorted);
        let req = RequestParts {
            method: "GET",
            path: "/bucket",
            query: "b=2&a=1",
            headers: &headers_sorted,
        };
        verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)).expect("sorted canonicalization");
        // Negative case: whoever signs unsorted does not match.
        let owned_unsorted = t_sign_at_now(
            S3_AK,
            S3_SECRET,
            "GET",
            "/bucket",
            "b=2&a=1",
            base,
            &["host", "x-amz-date"],
            EMPTY_SHA256,
        );
        let headers_unsorted = t_borrow(&owned_unsorted);
        let req = RequestParts {
            method: "GET",
            path: "/bucket",
            query: "b=2&a=1",
            headers: &headers_unsorted,
        };
        assert!(matches!(
            verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
            Err(SigV4Error::SignatureMismatch)
        ));
    }

    /// Review finding Task 8 + Task-13 finding (s3fs): real clients
    /// sign the encoded query — botocore sends it already encoded 1:1
    /// (round trip identical), s3fs sends raw and signs encoded
    /// (decode+re-encode gets the encoded form out).
    #[test]
    fn canonical_query_encoded_as_signed() {
        // Already-encoded query stays unchanged (botocore round trip).
        assert_eq!(canonical_query("prefix=my%20dir"), "prefix=my%20dir");
        // Two pairs: sorted, encoded characters stay as on the wire.
        assert_eq!(
            canonical_query("prefix=a%2Fb%3Dc%2Bd&list-type=2"),
            "list-type=2&prefix=a%2Fb%3Dc%2Bd"
        );
        // Pair without '=' follows botocore: key with empty value.
        assert_eq!(canonical_query("uploads"), "uploads=");
        // s3fs form (Task 13): raw query on the wire, signed encoded —
        // `delimiter=/` becomes `delimiter=%2F`.
        assert_eq!(
            canonical_query("delimiter=/&list-type=2&max-keys=2&prefix="),
            "delimiter=%2F&list-type=2&max-keys=2&prefix="
        );
        // Space in value: decode -> re-encode.
        assert_eq!(canonical_query("prefix=a+b"), "prefix=a%2Bb");
        // Invalid percent sequence: percent_decode lets it pass, the
        // re-encode makes %25 out of it (the spec form for a literal
        // '%'); only UTF-8 broken after decode falls back to raw.
        assert_eq!(canonical_query("prefix=a%zzb"), "prefix=a%25zzb");
    }

    #[test]
    fn wrong_scope_or_foreign_credential_rejected() {
        // Service `iam` instead of `s3` -> malformed for this end.
        let auth = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=0000000000000000000000000000000000000000000000000000000000000000";
        let base = s3_headers();
        let headers = with_auth(&base, auth);
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        assert!(matches!(
            verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
            Err(SigV4Error::Malformed(_))
        ));
        // Foreign access key in the credential -> CredentialMismatch.
        let auth = s3_authorization(S3_SIGNATURE).replace(S3_AK, "AKIDFOREIGNKEY");
        let headers = with_auth(&base, &auth);
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        assert!(matches!(
            verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
            Err(SigV4Error::CredentialMismatch)
        ));
        // X-Amz-Date deviates from the credential scope.
        let auth = s3_authorization(S3_SIGNATURE).replace(S3_DATE, "20130525");
        let headers = with_auth(&base, &auth);
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        assert!(matches!(
            verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
            Err(SigV4Error::Malformed(_))
        ));
    }

    /// Plan 5 Task 9: the ±15-minute skew window. The seam
    /// (`verify_sigv4_at`) injects the clock, so the edge case is
    /// deterministically testable. Edge semantics: exactly ±15 minutes
    /// is still accepted (inclusive); strictly greater ->
    /// RequestTimeTooSkewed.
    #[test]
    fn skew_window_15_minutes() {
        const R: u64 = 1_767_225_600; // 2026-01-01T00:00:00Z
        let amz = t_epoch_to_amz(R);
        let date: String = amz[..8].into();
        let sig = t_sign(
            S3_SECRET,
            &date,
            &amz,
            "us-east-1",
            "s3",
            "GET",
            "/test.txt",
            "",
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("x-amz-date", amz.as_str()),
            ],
            &["host", "x-amz-date"],
            EMPTY_SHA256,
        );
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={S3_AK}/{date}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={sig}"
        );
        let base = [
            ("host", "examplebucket.s3.amazonaws.com"),
            ("x-amz-date", amz.as_str()),
        ];
        let headers = with_auth(&base, &auth);
        let req = RequestParts {
            method: "GET",
            path: "/test.txt",
            query: "",
            headers: &headers,
        };
        let user = t_user(S3_AK, S3_SECRET);
        let at =
            |secs: u64| std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs);
        // Inside: now, ±10 minutes, edge ±15 minutes (inclusive).
        assert!(verify_sigv4_at(&req, &user, at(R)).is_ok(), "date = now");
        assert!(verify_sigv4_at(&req, &user, at(R + 600)).is_ok(), "+10 min");
        assert!(verify_sigv4_at(&req, &user, at(R - 600)).is_ok(), "-10 min");
        assert!(
            verify_sigv4_at(&req, &user, at(R + 900)).is_ok(),
            "+15 min edge (inclusive)"
        );
        assert!(
            verify_sigv4_at(&req, &user, at(R - 900)).is_ok(),
            "-15 min edge (inclusive)"
        );
        // Outside: ±15 min + 1 second and ±16 minutes.
        assert!(
            matches!(
                verify_sigv4_at(&req, &user, at(R + 901)),
                Err(SigV4Error::RequestTimeTooSkewed)
            ),
            "+15 min + 1 s"
        );
        assert!(
            matches!(
                verify_sigv4_at(&req, &user, at(R - 901)),
                Err(SigV4Error::RequestTimeTooSkewed)
            ),
            "-15 min - 1 s"
        );
        assert!(
            matches!(
                verify_sigv4_at(&req, &user, at(R + 960)),
                Err(SigV4Error::RequestTimeTooSkewed)
            ),
            "+16 min"
        );
        assert!(
            matches!(
                verify_sigv4_at(&req, &user, at(R - 960)),
                Err(SigV4Error::RequestTimeTooSkewed)
            ),
            "-16 min"
        );
    }

    /// Malformed x-amz-date (time part invalid) -> Malformed BEFORE the
    /// clock: scope date stays consistent with the credential, the
    /// stamp itself is junk. (Without this check such stamps would run
    /// through to the signature check — failing there, but with wrong
    /// diagnosis.)
    #[test]
    fn x_amz_date_malformed_rejected() {
        for bad in [
            "20130524T250000Z", // hour 25
            "20130524T006100Z", // minute 61
            "20130524T000060Z", // second 60 (x-amz-date knows no leap second)
            "20130524T0000Z",   // too short
            "20130524 000000Z", // separator is not 'T'
            "20130524T000000z", // lowercase 'z'
            "20131324T000000Z", // month 13
        ] {
            let auth = format!(
                "AWS4-HMAC-SHA256 Credential={S3_AK}/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={}",
                "0".repeat(64)
            );
            let base = [
                ("host", "examplebucket.s3.amazonaws.com"),
                ("x-amz-date", bad),
            ];
            let headers = with_auth(&base, &auth);
            let req = RequestParts {
                method: "GET",
                path: "/test.txt",
                query: "",
                headers: &headers,
            };
            assert!(
                matches!(
                    verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)),
                    Err(SigV4Error::Malformed(_))
                ),
                "{bad} must be Malformed"
            );
        }
    }
}
