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
}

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
        let auth = s3_authorization(S3_SIGNATURE);
        let base = s3_headers();
        let headers = with_auth(&base, &auth);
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
        let auth = s3_authorization(S3_SIGNATURE);
        let base = s3_headers();
        let headers = with_auth(&base, &auth);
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
        let sig = t_sign(
            S3_SECRET,
            S3_DATE,
            S3_AMZ_DATE,
            "us-east-1",
            "s3",
            "PUT",
            "/bucket/object",
            "",
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
                ("x-amz-date", S3_AMZ_DATE),
            ],
            &["host", "x-amz-content-sha256", "x-amz-date"],
            "UNSIGNED-PAYLOAD",
        );
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={S3_AK}/{S3_DATE}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}"
        );
        let headers = with_auth(
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
                ("x-amz-date", S3_AMZ_DATE),
            ],
            &auth,
        );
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
        let base_headers: Vec<(&str, &str)> = vec![
            ("host", "examplebucket.s3.amazonaws.com"),
            ("x-amz-date", S3_AMZ_DATE),
        ];
        // Rohe Query unsortiert, kanonisch signiert MIT Sortierung.
        let sig_sorted = t_sign(
            S3_SECRET,
            S3_DATE,
            S3_AMZ_DATE,
            "us-east-1",
            "s3",
            "GET",
            "/bucket",
            "a=1&b=2",
            &base_headers,
            &["host", "x-amz-date"],
            EMPTY_SHA256,
        );
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={S3_AK}/{S3_DATE}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={sig_sorted}"
        );
        let headers = with_auth(&base_headers, &auth);
        let req = RequestParts {
            method: "GET",
            path: "/bucket",
            query: "b=2&a=1",
            headers: &headers,
        };
        verify_sigv4(&req, &t_user(S3_AK, S3_SECRET)).expect("sortierte Kanonisierung");
        // Negativfall: wer unsortiert signiert, passt nicht.
        let sig_unsorted = t_sign(
            S3_SECRET,
            S3_DATE,
            S3_AMZ_DATE,
            "us-east-1",
            "s3",
            "GET",
            "/bucket",
            "b=2&a=1",
            &base_headers,
            &["host", "x-amz-date"],
            EMPTY_SHA256,
        );
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={S3_AK}/{S3_DATE}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature={sig_unsorted}"
        );
        let headers = with_auth(&base_headers, &auth);
        let req = RequestParts {
            method: "GET",
            path: "/bucket",
            query: "b=2&a=1",
            headers: &headers,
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
}
