//! AWS SigV4-Verifizierung (Algorithmus `AWS4-HMAC-SHA256`) fuer die S3-
//! Oberflaeche (Plan 3, Task 8). Canonical Request, StringToSign,
//! Signing-Key-Kette (kDate -> kRegion -> kService -> kSigning) und
//! Constant-Time-Vergleich der Signatur.
//!
//! Payload-Regel (Plan-Entscheid, LAN-Trust): `x-amz-content-sha256` wird als
//! angemeldeter Wert akzeptiert — echtes Hex-SHA256 ODER das Wort
//! `UNSIGNED-PAYLOAD`; inhaltliche Integritaet kommt aus BLAKE3/Manifest,
//! nicht aus dieser Pruefung. Fehlt der Header, gilt der Hash des leeren
//! Koerpers (was ein AWS-konformer Client ohne Header selbst annimmt).
//!
//! Skew-Fenster (Plan 5, Task 9): `x-amz-date` muss innerhalb ±15 Minuten der
//! Server-Uhr liegen — ausserhalb -> [`SigV4Error::RequestTimeTooSkewed`]
//! (S3-Code `RequestTimeTooSkewed`, 403). Das ist die Replay-Grenze der
//! LAN-Oberflaeche; die dokumentierte LAN-Trust-Grenze (kein TLS) bleibt
//! Design-Entscheid. Randfall: genau ±15 Minuten wird noch akzeptiert
//! (AWS-Semantik "too large" = strikt groesser).

use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::users::S3User;

/// Request-Teile, die der axum-Handler (Task 10) aus `HeaderMap` + Request
/// zusammensetzt: Methode, Pfad, rohe Query (ohne fuehrendes `?`) und die
/// Headers als Paare (Namen klein geschrieben). Bewusst ohne axum/http-
/// Abhaengigkeit — die Umrechnung macht der Handler.
#[derive(Debug)]
pub struct RequestParts<'a> {
    pub method: &'a str,
    /// Pfad wie gesendet (S3 normalisiert nicht); leer zaehlt als "/".
    pub path: &'a str,
    pub query: &'a str,
    /// Headers als (Name, Wert)-Paare; `host`, `x-amz-date` und
    /// `authorization` werden gebraucht, `x-amz-content-sha256` optional.
    pub headers: &'a [(&'a str, &'a str)],
}

#[derive(Debug, Error)]
pub enum SigV4Error {
    #[error("Header fehlt: {0}")]
    MissingHeader(&'static str),
    #[error("SigV4-Daten missgebildet: {0}")]
    Malformed(String),
    #[error("Credential nennt einen fremden Access-Key")]
    CredentialMismatch,
    #[error("Signatur stimmt nicht")]
    SignatureMismatch,
    /// `x-amz-date` liegt ausserhalb des ±15-Minuten-Fensters (Plan 5,
    /// Task 9) — die Replay-Grenze der LAN-Oberflaeche.
    #[error("x-amz-date ausserhalb des Skew-Fensters (±15 Minuten)")]
    RequestTimeTooSkewed,
}

/// Skew-Fenster: ±15 Minuten um die Server-Uhr (S3-Semantik: "too large" =
/// strikt groesser — genau ±15 Minuten zaehlt noch als innen).
const SKEW_WINDOW_SECS: u64 = 15 * 60;

/// Credential-Scope aus dem Authorization-Header:
/// `access_key/date/region/service/term`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Credential<'a> {
    pub access_key: &'a str,
    pub date: &'a str,
    pub region: &'a str,
    pub service: &'a str,
    pub term: &'a str,
}

/// Parst den Authorization-Wert und liefert (Credential, signierte Header,
/// Signatur). Prueft Scope-Form (5 Teile, 8-stelliges Datum) und dass Service
/// `s3` und Term `aws4_request` sind — dieses Ende verifiziert nur dafuer.
pub fn parse_authorization(
    value: &str,
) -> Result<(Credential<'_>, Vec<String>, String), SigV4Error> {
    let rest = value
        .strip_prefix("AWS4-HMAC-SHA256 ")
        .ok_or_else(|| SigV4Error::Malformed("Algorithmus ist nicht AWS4-HMAC-SHA256".into()))?;
    let mut credential = None;
    let mut signed_headers = None;
    let mut signature = None;
    for part in rest.split(',') {
        let part = part.trim();
        let (key, val) = part
            .split_once('=')
            .ok_or_else(|| SigV4Error::Malformed(format!("Authorization-Teil ohne '=': {part}")))?;
        match key.trim() {
            "Credential" => credential = Some(val.trim()),
            "SignedHeaders" => signed_headers = Some(val.trim()),
            "Signature" => signature = Some(val.trim()),
            other => {
                return Err(SigV4Error::Malformed(format!(
                    "unbekanntes Authorization-Feld: {other}"
                )))
            }
        }
    }
    let credential = credential.ok_or_else(|| SigV4Error::Malformed("Credential fehlt".into()))?;
    let signed_headers =
        signed_headers.ok_or_else(|| SigV4Error::Malformed("SignedHeaders fehlt".into()))?;
    let signature = signature.ok_or_else(|| SigV4Error::Malformed("Signature fehlt".into()))?;

    let scope: Vec<&str> = credential.split('/').collect();
    if scope.len() != 5 {
        return Err(SigV4Error::Malformed(
            "Credential-Scope braucht 5 Teile (access_key/date/region/service/term)".into(),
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
            "Credential-Scope unvollstaendig (access_key/8-stelliges datum/region)".into(),
        ));
    }
    if cred.service != "s3" || cred.term != "aws4_request" {
        return Err(SigV4Error::Malformed(format!(
            "Scope gilt hier nur fuer s3/aws4_request, bekommen: {}/{}",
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
            "SignedHeaders braucht mindestens host".into(),
        ));
    }
    if signature.len() != 64 || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(SigV4Error::Malformed(
            "Signature muss 64 Hex-Zeichen sein".into(),
        ));
    }
    Ok((cred, signed, signature.to_string()))
}

/// Verifiziert einen SigV4-signierten Request gegen den Benutzer. Der
/// Access-Key im Credential muss zum uebergebenen Benutzer passen
/// (Sonst [`SigV4Error::CredentialMismatch`] — die Suche im
/// Benutzerregister macht Task 10 ueber [`parse_authorization`]).
pub fn verify_sigv4(req: &RequestParts<'_>, user: &S3User) -> Result<(), SigV4Error> {
    verify_sigv4_at(req, user, SystemTime::now())
}

/// Wie [`verify_sigv4`], aber mit injizierbarer Uhr ([`SystemTime`]) — die
/// Naht fuer die Skew-Fenster-Tests (Grenzfall genau ±15 Minuten waere
/// sonst ein Wettrennen gegen die echte Uhr). Produkt-Pfad:
/// [`verify_sigv4`] mit `SystemTime::now()`.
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
    // AWS-Regel: das Datum von X-Amz-Date muss zum Credential-Scope passen.
    if amz_date.get(..8) != Some(cred.date) {
        return Err(SigV4Error::Malformed(
            "x-amz-date passt nicht zum Credential-Scope".into(),
        ));
    }
    // Skew-Fenster (Plan 5, Task 9): x-amz-date muss innerhalb ±15 Minuten
    // der Server-Uhr liegen — ausserhalb -> RequestTimeTooSkewed (403).
    // Rand inklusiv: genau ±15 Minuten zaehlt noch als innen (AWS-Semantik
    // "too large" = strikt groesser). Missgebildete Stempel -> Malformed
    // (Falschdiagnose vermeiden: kein Skew-Problem, sondern kaputtes Datum).
    let req_secs = amz_epoch_secs(amz_date).ok_or_else(|| {
        SigV4Error::Malformed("x-amz-date braucht die Form YYYYMMDDTHHMMSSZ".into())
    })?;
    let now_secs = now
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if now_secs.abs_diff(req_secs) > SKEW_WINDOW_SECS {
        return Err(SigV4Error::RequestTimeTooSkewed);
    }
    // Angemeldeter Payload-Hash; fehlt der Header, gilt der Hash des leeren
    // Koerpers (Plan-Entscheid: UNSIGNED-PAYLOAD und echtes Hex werden
    // akzeptiert, Integritaet kommt aus BLAKE3/Manifest).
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
    // Constant-Time-Vergleich (Haus-Muster wie `nodaric-raftbase::http`).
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

/// Canonical Request nach AWS-Spec: Methode, Pfad, sortierte Query,
/// kanonische Headers der signierten Liste, signierte Header-Namen,
/// Payload-Hash. Der Header-Block traegt pro Header ein abschliessendes
/// '\n' (AWS-Doku: "ends with a newline") — das leere Feld vor den
/// signierten Namen entsteht durch das trennende '\n' der Verkettung.
fn canonical_request(
    req: &RequestParts<'_>,
    signed: &[String],
    payload_hash: &str,
) -> Result<String, SigV4Error> {
    let path = if req.path.is_empty() { "/" } else { req.path };
    let mut headers_block = String::new();
    for name in signed {
        let value = header(req, name)
            .ok_or_else(|| SigV4Error::Malformed(format!("signierter Header fehlt: {name}")))?;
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

/// AWS: fuehrende/abschliessende Leerschlaege weg, innere Laufze von
/// Leerzeichen auf ein Zeichen kollabiert.
fn normalize_header_value(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Kanonische Query nach SigV4-Spec (Task 13): jedes Paar wird
/// percent-dekodiert und pro Komponente neu kodiert (unreserved =
/// A-Za-z0-9 + '-','.','_','~', RFC 3986), dann sortiert. Diese Form
/// bedient beide Client-Welten: botocore/aws-cli sendet die bereits
/// kodierte Query 1:1 und signiert dieselbe — Decode+Re-Encode ist fuer
/// wohlgeformte Kodierung identisch (Round-Trip; kein %25-Doppelencoding).
/// s3fs dagegen sendet die ROHE Query (z. B. `delimiter=/`) signiert aber
/// die kodierte Form (`delimiter=%2F`, s3fs urlEncodeQuery) — ohne
/// Decode+Re-Encode waere das ein SignatureMismatch.
/// Defekte Prozent-Kodierung (kein gueltiges UTF-8 nach Decode) faellt auf
/// das rohe Paar zurueck (dokumentierter Shortcut — solche Queries kommen
/// von Spec-Clients nicht vor).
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

/// Eine kanonische Query-Komponente: Decode + Re-Encode mit dem
/// unreserved-Set (RFC 3986). Defekte Kodierung -> roh (Shortcut).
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

/// HMAC-SHA256 ohne zusaetzliche Abhaengigkeit (sha2 0.11 hat kein HMAC):
/// Blocklaenge 64, Schluessel bei Ueherlaenge vorab gehasht.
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

/// Signing-Key-Kette: kDate -> kRegion -> kService -> kSigning.
fn signing_key(secret: &str, date: &str, region: &str, service: &str, term: &str) -> [u8; 32] {
    let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, term.as_bytes())
}

/// Tage seit der Unix-Epoche fuer ein buergerliches Datum (Howard Hinnants
/// Algorithmus — ohne chrono-Abhaengigkeit; 1970-01-01 = 0).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `x-amz-date` (YYYYMMDDTHHMMSSZ, UTC) -> Sekunden seit der Unix-Epoche.
/// Format- oder Bereichsfehler -> `None` (Aufrufer: Malformed).
/// shortcut: ungueltige Tageszahlen (z. B. 30.02.) werden von
/// `days_from_civil` normalisiert rather than rejected — the request fails
/// afterwards at the signature check; the skew epoch remains correct to
/// within a few days. A request that gets this far already knows the secret.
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

/// Vergleich ohne Early-Exit auf die erste Abweichung — Haus-Muster wie in
/// `nodaric-raftbase::http` (dort privat, daher hier die gleiche Zeilensippe).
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

#[cfg(test)]
mod tests {
    use super::*;

    // ---------------------------------------------------------------------
    // Festvektoren (aus AWS-Doku / AWS-Test-Suite, unabhaengige Ground Truth)
    // ---------------------------------------------------------------------

    /// AWS-S3-Doku-Beispiel "GET Object": voller Satz mit kanonischem
    /// Canonical-Request-Text, Signing-Key und Signatur.
    const S3_AK: &str = "AKIAIOSFODNN7EXAMPLE";
    const S3_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const S3_DATE: &str = "20130524";
    const S3_AMZ_DATE: &str = "20130524T000000Z";
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const S3_SIGNATURE: &str = "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
    const S3_CANONICAL: &str = "GET\n/test.txt\n\nhost:examplebucket.s3.amazonaws.com\nrange:bytes=0-9\nx-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nx-amz-date:20130524T000000Z\n\nhost;range;x-amz-content-sha256;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    /// Signing-Key der Kette fuer denselben Vektor (Doku-Rechnung).
    const S3_SIGNING_KEY: &str = "dbb893acc010964918f1fd433add87c70e8b0db6be30c1fbeafefa5ec6ba8378";

    /// AWS-Test-Suite "get-vanilla" (Service `service`): validiert den
    /// Test-Signer selbst, bevor er weitere Faelle erzeugt.
    const VANILLA_SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
    const VANILLA_SIGNATURE: &str =
        "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31";

    // ---------------------------------------------------------------------
    // Unabhaengiger Test-Signer (nutzt absichtlich NICHT die Impl dieses
    // Moduls) — zuerst gegen die beiden AWS-Festvektoren validiert.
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

    /// Signiert und liefert nur die Hex-Signatur. `query_canonical` ist der
    /// bereits kanonische Query-Teil — so laesst sich auch MITTERSEITS der
    /// Sortierung signen (Negativfall).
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
        }
    }

    /// Headers des S3-Doku-Vektors (owner-lease: host/range/content-sha/date).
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

    /// RequestParts mit zusaetzlichem Authorization-Header.
    fn with_auth<'a>(headers: &'a [(&'a str, &'a str)], auth: &'a str) -> Vec<(&'a str, &'a str)> {
        let mut h: Vec<(&str, &str)> = headers.to_vec();
        h.push(("authorization", auth));
        h
    }

    /// Epoch-Sekunden -> x-amz-date-Stempel (YYYYMMDDTHHMMSSZ, UTC) — die
    /// Umkehrung des Produkt-Parsers, testseitig (kein chrono im Workspace).
    fn t_epoch_to_amz(secs: u64) -> String {
        let days = (secs / 86_400) as i64;
        let rest = secs % 86_400;
        // Civil-from-days (Howard Hinnant): Epoch-Tage -> (Jahr, Monat, Tag).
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

    /// Geliehene Sicht fuer [`RequestParts`] (dessen Header-Feld
    /// `&[(&str, &str)]` verlangt).
    fn t_borrow(pairs: &[(String, String)]) -> Vec<(&str, &str)> {
        pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect()
    }

    /// Der S3-Doku-Vektor, zur AKTUELLEN Zeit signiert (Plan-5-Task-9-
    /// Adaption): das ±15-Minuten-Skew-Fenster lehnt das Fix-Datum des
    /// Vektors (20130524) ab. Die Signatur-Logik ist unveraendert — `t_sign`
    /// bleibt in `test_signer_stuetzt_sich_auf_aws_festvektoren` an den AWS-
    /// Festvektor gepinnt; hier wird nur das Datum dynamisch. Liefert die
    /// komplette Header-Liste inklusive Authorization (x-amz-date wird
    /// vom Helfer selbst eingesetzt).
    fn t_sign_at_now(
        method: &str,
        path: &str,
        query_canonical: &str,
        headers: &[(&str, &str)],
        signed: &[&str],
        payload_hash: &str,
    ) -> Vec<(String, String)> {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Uhr vor Epoch?")
            .as_secs();
        let amz = t_epoch_to_amz(secs);
        let date: String = amz[..8].into();
        let mut full: Vec<(&str, &str)> = headers.to_vec();
        full.push(("x-amz-date", amz.as_str()));
        let sig = t_sign(
            S3_SECRET,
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
                "AWS4-HMAC-SHA256 Credential={S3_AK}/{date}/us-east-1/s3/aws4_request, SignedHeaders={}, Signature={sig}",
                signed.join(";")
            ),
        ));
        out
    }

    #[test]
    fn test_signer_stuetzt_sich_auf_aws_festvektoren() {
        // get-vanilla (Service `service`): GET /, host + x-amz-date.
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
        // S3-Doku-Beispiel: volle Signatur reproduzierbar.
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
        // Adaptiert (Plan 5 Task 9): dynamisches Datum — das Skew-Fenster
        // lehnt das Fix-Datum des Vektors ab; Signatur-Logik unveraendert
        // (t_sign am AWS-Festvektor gepinnt, s. Test oben).
        let owned = t_sign_at_now(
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
        verify_sigv4(&req, &user).expect("AWS-Vektor muss durchgehen");
    }

    #[test]
    fn canonical_request_exakt_wie_aws_doku() {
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
    fn signing_key_chain_wie_aws_doku() {
        let key = signing_key(S3_SECRET, S3_DATE, "us-east-1", "s3", "aws4_request");
        let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, S3_SIGNING_KEY);
    }

    #[test]
    fn tampered_secret_rejected() {
        // Adaptiert (Plan 5 Task 9): dynamisches Datum (s. t_sign_at_now).
        let owned = t_sign_at_now(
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
        // Ohne Authorization: MissingHeader.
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
        // Authorization da, aber x-amz-date fehlt.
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
        // UNSIGNED-PAYLOAD als angemeldeter Payload-Hash (Plan-Entscheid).
        // Adaptiert (Plan 5 Task 9): dynamisches Datum (s. t_sign_at_now).
        let owned = t_sign_at_now(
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
        verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)).expect("UNSIGNED-PAYLOAD muessen gelten");
    }

    #[test]
    fn query_sortierung_kanonisch() {
        // Adaptiert (Plan 5 Task 9): dynamisches Datum (s. t_sign_at_now).
        let base: &[(&str, &str)] = &[("host", "examplebucket.s3.amazonaws.com")];
        // Rohe Query unsortiert, kanonisch signiert MIT Sortierung.
        let owned_sorted = t_sign_at_now(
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
        verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)).expect("sortierte Kanonisierung");
        // Negativfall: wer unsortiert signiert, passt nicht.
        let owned_unsorted = t_sign_at_now(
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

    /// Review-Befund Task 8 + Task-13-Fund (s3fs): echte Clients signieren
    /// die kodierte Query — botocore sendet sie bereits kodierte 1:1
    /// (Round-Trip identisch), s3fs sendet roh und signiert kodiert
    /// (Decode+Re-Encode holt die kodierte Form heraus).
    #[test]
    fn canonical_query_kodiert_wie_signiert() {
        // Already-encoded Query bleibt unveraendert (botocore-Round-Trip).
        assert_eq!(canonical_query("prefix=my%20dir"), "prefix=my%20dir");
        // Zwei Paare: sortiert, kodierte Zeichen bleiben wie am Draht.
        assert_eq!(
            canonical_query("prefix=a%2Fb%3Dc%2Bd&list-type=2"),
            "list-type=2&prefix=a%2Fb%3Dc%2Bd"
        );
        // Paar ohne '=' folgt botocore: Schluessel mit leerem Wert.
        assert_eq!(canonical_query("uploads"), "uploads=");
        // s3fs-Form (Task 13): rohe Query am Draht, signiert wird kodiert —
        // `delimiter=/` wird zu `delimiter=%2F`.
        assert_eq!(
            canonical_query("delimiter=/&list-type=2&max-keys=2&prefix="),
            "delimiter=%2F&list-type=2&max-keys=2&prefix="
        );
        // Leerzeichen im Wert: Decode -> Re-Encode.
        assert_eq!(canonical_query("prefix=a+b"), "prefix=a%2Bb");
        // Ungueltige Prozent-Folge: percent_decode laesst sie passierend
        // durch, der Re-Encode macht daraus %25 (die Spec-Form fuer ein
        // literals '%'); nur nach Decode deftiges UTF-8 faellt auf roh.
        assert_eq!(canonical_query("prefix=a%zzb"), "prefix=a%25zzb");
    }

    #[test]
    fn falscher_scope_oder_fremdes_credential_ablehnt() {
        // Service `iam` statt `s3` -> missgebildet fuer dieses Ende.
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
        // Fremder Access-Key im Credential -> CredentialMismatch.
        let auth = s3_authorization(S3_SIGNATURE).replace(S3_AK, "AKIDFREMDSCHLUESSEL");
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
        // X-Amz-Date weicht vom Credential-Scope ab.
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

    /// Plan 5 Task 9: das ±15-Minuten-Skew-Fenster. Die Naht
    /// (`verify_sigv4_at`) injiziert die Uhr, damit der Randfall
    /// deterministisch pruefbar ist. Rand-Semantik: genau ±15 Minuten wird
    /// noch akzeptiert (inklusiv); strikt groesser -> RequestTimeTooSkewed.
    #[test]
    fn skew_fenster_15_minuten() {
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
        // Innen: jetzt, ±10 Minuten, Rand ±15 Minuten (inklusive).
        assert!(verify_sigv4_at(&req, &user, at(R)).is_ok(), "Datum = jetzt");
        assert!(verify_sigv4_at(&req, &user, at(R + 600)).is_ok(), "+10 min");
        assert!(verify_sigv4_at(&req, &user, at(R - 600)).is_ok(), "-10 min");
        assert!(
            verify_sigv4_at(&req, &user, at(R + 900)).is_ok(),
            "+15 min Rand (inklusiv)"
        );
        assert!(
            verify_sigv4_at(&req, &user, at(R - 900)).is_ok(),
            "-15 min Rand (inklusiv)"
        );
        // Aussen: ±15 min + 1 Sekunde und ±16 Minuten.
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

    /// Missgebildetes x-amz-date (Zeit-Teil ungueltig) -> Malformed VOR der
    /// Uhr: Scope-Datum bleibt konsistent zum Credential, der Stempel selbst
    /// ist Muell. (Ohne diese Pruefung liefen solche Stempel bis zur
    /// Signaturpruefung durch — dort faellig, aber mit falscher Diagnose.)
    #[test]
    fn x_amz_date_missgebildet_ablehnt() {
        for bad in [
            "20130524T250000Z", // Stunde 25
            "20130524T006100Z", // Minute 61
            "20130524T000060Z", // Sekunde 60 (x-amz-date kennt keine Schaltsekunde)
            "20130524T0000Z",   // zu kurz
            "20130524 000000Z", // Trenner ist kein 'T'
            "20130524T000000z", // klein geschriebenes 'z'
            "20131324T000000Z", // Monat 13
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
                "{bad} muss Malformed sein"
            );
        }
    }
}
