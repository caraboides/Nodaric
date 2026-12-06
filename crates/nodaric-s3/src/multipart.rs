//! Multipart-Operationen der S3-Oberflaeche (Plan 3, Task 12):
//! CreateMultipartUpload (POST ?uploads), UploadPart (PUT
//! ?partNumber=N&uploadId=), ListParts (GET ?uploadId=),
//! CompleteMultipartUpload (POST ?uploadId= mit XML-Koerper) und
//! AbortMultipartUpload (DELETE ?uploadId=) — gegengecheckt an denselben
//! Objekt-Routen wie die Task-11-Operationen (dieselbe SigV4-Middleware,
//! `Extension<AuthUser>`; der Dispatch sitzt in den Objektor-Handlern).
//!
//! Backend-Naht: die fünf Methoden von [`crate::buckets::S3Backend`]
//! implementiert der Knoten (nodaric-node) gegen die Task-12-Pipeline
//! (`nodaric_data::multipart`) — Session-Zeile unter `!uploads/...` (Meta-
//! SM, interner Schreibpfad), Part-Chunks ueber die T2-Routen, Manifest-
//! Montage + Register-Commit beim Complete. Der Bucket-FAKTOR geht dort als
//! `replication` in die Pipeline (Ledger H2 — auch fuer die Part-Platzierung).
//!
//! Wire-Formen: UploadId = 16 Hex (OS-Zufall, hier erzeugt); Part-ETag =
//! MD5 des Parts (gequotet); Multipart-ETag = `md5(concat der Part-MD5s)-N`
//! (S3-Regel — rechnet der Knoten, hier nur gerendert). Das
//! CompleteMultipartUpload-XML wird ohne XML-Crate geparst (String-Suche,
//! Haus-Muster wie SigV4 — kein XML-Crate im Workspace): missgebildetes XML
//! -> 400 MalformedXML.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::header;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Extension;

use crate::buckets::{iso8601, xml_escape, S3Backend};
use crate::objects::strict_param;
use crate::routes::{has_param, valid_bucket_name, valid_object_key, AuthUser, S3State};
use crate::xml::S3Error;

// ---------------------------------------------------------------------------
// Backend-Vertragstypen (Projectionen fuer die S3-Schicht — der Knoten
// uebersetzt sie von seinen Pipeline-Typen).
// ---------------------------------------------------------------------------

/// Ergebnis von UploadPart: der Part-ETag (MD5-Hex des Parts, ohne Quotes —
/// der Handler quotet fuer den Header).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartPut {
    pub etag: String,
}

/// Ein gelisteter Part (ListParts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartInfo {
    pub part_number: u32,
    pub size: u64,
    /// MD5-Hex des Parts (ohne Quotes).
    pub etag: String,
}

/// Ergebnis von ListParts: die Session-Parts (sortiert nach part_number)
/// plus den Session-Zeitstempel (LastModified je Part — die Session-Zeile
/// traegt keinen Zeitstempel je Part; dokumentiert im Report).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartsList {
    /// Erstellungszeit der Session in ms seit der Epoch.
    pub created_at_ms: u64,
    pub parts: Vec<PartInfo>,
}

/// Eine Part-Angabe aus dem Complete-Request (XML geparst, Quotes
/// gestrippt).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletePart {
    pub part_number: u32,
    pub etag: String,
}

/// Ergebnis von CompleteMultipartUpload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteOut {
    /// Multipart-ETag `md5-N` (ohne Quotes).
    pub etag: String,
    pub size: u64,
}

// ---------------------------------------------------------------------------
// UploadId + Validierung
// ---------------------------------------------------------------------------

/// ZufallsUploadId: 8 OS-Zufallsbytes als 16 Hex (gleicher Pfad wie
/// `xml::request_id` — getrandom; die uploadId ist ein opaque Token, das
/// Schema verlangt nur Eindeutigkeit + Key-Tauglichkeit: kein `/`, kein
/// NUL, nicht leer).
pub fn random_upload_id() -> String {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("kein Zufallsgenerator verfügbar");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// UploadId an der Kante: nicht leer, max. 64 Zeichen, kein `/`
/// (Key-Segment-Trenner der Session-Zeile) und kein NUL.
fn valid_upload_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && !id.contains('/') && !id.contains('\0')
}

// ---------------------------------------------------------------------------
// Handler (Dispatch sitzt in objects.rs / routes.rs)
// ---------------------------------------------------------------------------

/// POST /v1/s3/{bucket}/{key} — `?uploads` (CreateMultipartUpload) oder
/// `?uploadId=` (CompleteMultipartUpload); beides/neins -> 400.
pub(crate) async fn object_post(
    State(state): State<S3State>,
    Extension(_auth): Extension<AuthUser>,
    axum::extract::Path((bucket, key)): axum::extract::Path<(String, String)>,
    axum::extract::RawQuery(q): axum::extract::RawQuery,
    body: Body,
) -> Response {
    let Some(backend) = state.backend() else {
        return S3Error::ServiceUnavailable.to_response();
    };
    if !valid_bucket_name(&bucket) || !valid_object_key(&key) {
        return S3Error::InvalidRequest.to_response();
    }
    let upload_id = match strict_param(q.as_deref(), "uploadId") {
        Ok(v) => v,
        Err(()) => return S3Error::InvalidRequest.to_response(),
    };
    if has_param(q.as_deref(), "uploads") {
        // ?uploads + uploadId waere mehrdeutig; ?uploads allein = Initiate.
        if upload_id.is_some() {
            return S3Error::InvalidRequest.to_response();
        }
        return initiate(&backend, &bucket, &key).await;
    }
    let Some(upload_id) = upload_id else {
        // POST auf einem Objektpfad ohne Multipart-Query: kein S3-Operation.
        return S3Error::InvalidRequest.to_response();
    };
    if !valid_upload_id(&upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    // Complete: XML-Koerper parsen (Kappe 4 MiB — 10000 Parts zu ~100 Bytes
    // passen mit Kopf).
    let bytes = match axum::body::to_bytes(body, 4 * 1024 * 1024).await {
        Ok(b) => b,
        Err(_) => return S3Error::InternalError.to_response(),
    };
    let parts = match parse_complete_body(&bytes) {
        Ok(p) => p,
        Err(()) => return S3Error::MalformedXML.to_response(),
    };
    complete(&backend, &bucket, &key, &upload_id, parts).await
}

/// CreateMultipartUpload: UploadId hier erzeugen (16 Hex), Zeile schreibt
/// der Knoten. 200 + InitiateMultipartUploadResult-XML.
async fn initiate(backend: &Arc<dyn S3Backend>, bucket: &str, key: &str) -> Response {
    let upload_id = random_upload_id();
    match backend
        .create_multipart_upload(bucket.to_string(), key.to_string(), upload_id.clone())
        .await
    {
        Ok(()) => xml_response(initiate_multipart_xml(bucket, key, &upload_id)),
        Err(e) => e.to_response(),
    }
}

/// UploadPart: 200 + ETag-Header (Part-MD5, gequotet). UploadId/PartNumber
/// werden hier an der Kante geprueft (InvalidArgument — die Pipeline
/// validiert zusaetzlich, aber die S3-Codes sitzen hier).
pub(crate) async fn upload_part(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: &str,
    body: Body,
) -> Response {
    if !valid_upload_id(upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    let part_number: u32 = match part_number.trim().parse() {
        Ok(v) if (PART_NUMBER_MIN..=PART_NUMBER_MAX).contains(&v) => v,
        _ => return S3Error::InvalidArgument.to_response(),
    };
    match backend
        .upload_part(
            bucket.to_string(),
            key.to_string(),
            upload_id.to_string(),
            part_number,
            body,
        )
        .await
    {
        Ok(out) => (
            StatusCode::OK,
            [(header::ETAG, format!("\"{}\"", out.etag))],
        )
            .into_response(),
        Err(e) => e.to_response(),
    }
}

/// Part-Nummer-Bereich (S3-Spec; gespiegelt aus der Pipeline — die
/// Kante antwortet InvalidArgument, die Pipeline InvalidPart).
const PART_NUMBER_MIN: u32 = 1;
const PART_NUMBER_MAX: u32 = 10000;

/// ListParts: 200 + ListPartsResult-XML (Parts sortiert).
pub(crate) async fn list_parts(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Response {
    if !valid_upload_id(upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    match backend
        .list_parts(bucket.to_string(), key.to_string(), upload_id.to_string())
        .await
    {
        Ok(list) => xml_response(list_parts_xml(bucket, key, upload_id, &list)),
        Err(e) => e.to_response(),
    }
}

/// CompleteMultipartUpload: 200 + CompleteMultipartUploadResult-XML.
async fn complete(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
    parts: Vec<CompletePart>,
) -> Response {
    match backend
        .complete_multipart_upload(
            bucket.to_string(),
            key.to_string(),
            upload_id.to_string(),
            parts,
        )
        .await
    {
        Ok(out) => xml_response(complete_multipart_xml(bucket, key, &out.etag)),
        Err(e) => e.to_response(),
    }
}

/// AbortMultipartUpload: 204 (abgebrochen) oder 404 NoSuchUpload (Zeile
/// fehlte/tot — die Session ist nicht mehr abortierbar; dokumentierte Wahl
/// statt 409).
pub(crate) async fn abort(
    backend: &Arc<dyn S3Backend>,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Response {
    if !valid_upload_id(upload_id) {
        return S3Error::InvalidArgument.to_response();
    }
    match backend
        .abort_multipart_upload(bucket.to_string(), key.to_string(), upload_id.to_string())
        .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => S3Error::NoSuchUpload.to_response(),
        Err(e) => e.to_response(),
    }
}

// ---------------------------------------------------------------------------
// Antwort-XML-Formen
// ---------------------------------------------------------------------------

/// InitiateMultipartUploadResult-XML (S3-Spec; bewusst minimal —
/// Initiator/Owner weglassen: Clients brauchen UploadId/Bucket/Key, und
/// weniger Felder sind weniger Escape-Flaeche; dokumentiert im Report).
pub fn initiate_multipart_xml(bucket: &str, key: &str, upload_id: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult>\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <UploadId>{}</UploadId>\n</InitiateMultipartUploadResult>\n",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(upload_id),
    )
}

/// ListPartsResult-XML (S3-Spec-Form; Pagination-Felder stehen auf den
/// V1-Werten — alle Parts werden geliefert, IsTruncated false;
/// part-number-marker/max-keys sind kein Plan-3-Thema). LastModified je
/// Part = Session-Zeitstempel (die Zeile traegt keinen je Part).
pub fn list_parts_xml(bucket: &str, key: &str, upload_id: &str, list: &PartsList) -> String {
    let mut s = String::new();
    s.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    s.push_str("<ListPartsResult>\n");
    s.push_str(&format!("  <Bucket>{}</Bucket>\n", xml_escape(bucket)));
    s.push_str(&format!("  <Key>{}</Key>\n", xml_escape(key)));
    s.push_str(&format!(
        "  <UploadId>{}</UploadId>\n",
        xml_escape(upload_id)
    ));
    s.push_str("  <PartNumberMarker>0</PartNumberMarker>\n");
    let next = list.parts.last().map(|p| p.part_number).unwrap_or(0);
    s.push_str(&format!(
        "  <NextPartNumberMarker>{next}</NextPartNumberMarker>\n"
    ));
    s.push_str("  <IsTruncated>false</IsTruncated>\n");
    s.push_str("  <MaxParts>1000</MaxParts>\n");
    s.push_str("  <StorageClass>STANDARD</StorageClass>\n");
    for p in &list.parts {
        s.push_str(&format!(
            "  <Part>\n    <PartNumber>{}</PartNumber>\n    <LastModified>{}</LastModified>\n    <ETag>\"{}\"</ETag>\n    <Size>{}</Size>\n  </Part>\n",
            p.part_number,
            iso8601(list.created_at_ms / 1000),
            xml_escape(&p.etag),
            p.size
        ));
    }
    s.push_str("</ListPartsResult>\n");
    s
}

/// CompleteMultipartUploadResult-XML (S3-Spec-Form; Location = Pfad-Form
/// `/{bucket}/{key}` — der Root-Mount ist Task 13's Entscheidung).
pub fn complete_multipart_xml(bucket: &str, key: &str, etag: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult>\n  <Location>/{}/{}</Location>\n  <Bucket>{}</Bucket>\n  <Key>{}</Key>\n  <ETag>\"{}\"</ETag>\n</CompleteMultipartUploadResult>\n",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(etag),
    )
}

/// XML-Antwort mit application/xml.
fn xml_response(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        body,
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// CompleteMultipartUpload-XML-Parse (hand-gerastert, kein XML-Crate im
// Workspace — Haus-Muster wie SigV4)
// ---------------------------------------------------------------------------

/// Ein `<Tag>Inhalt</Tag>`-Wert aus einem Textblock (erste Stelle).
/// pub(crate) seit Task 13 (DeleteObjects-Body-Parse in `objects`).
pub(crate) fn extract_tag<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let start = text.find(&open)? + open.len();
    let close = format!("</{tag}>");
    let end = text[start..].find(&close)?;
    Some(&text[start..start + end])
}

/// Inhalt eines Root-Elements (Task 13): das Oeffnungs-Tag darf Attribute
/// tragen — botocore sendet die S3-Namespace am Root-Element
/// (`<Delete xmlns="...">`, `<CompleteMultipartUpload xmlns="...">`); das
/// Schliess-Tag hat keine Attribute. Der Buchstabe nach dem Tag-Namen
/// muessen '>' oder Whitespace sein — sonst ist es ein anderes Tag
/// (z. B. `<DeleteFoo>` oder `<Deleted>`). `None` = Root fehlt/missgebildet.
pub(crate) fn root_body<'a>(text: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}");
    let start = text.find(&open)? + open.len();
    let after = &text[start..];
    let rest = match after.chars().next() {
        Some('>') => &after[1..],
        Some(c) if c.is_whitespace() => &after[after.find('>')? + 1..],
        _ => return None,
    };
    let close = format!("</{tag}>");
    let end = rest.find(&close)?;
    Some(&rest[..end])
}

/// CompleteMultipartUpload-XML parsen: Wurzel + mindestens ein `<Part>`
/// mit `<PartNumber>` (Zahl) und `<ETag>` (Quotes werden gestrippt).
/// Muell/fehlende Felder/leere Liste -> `Err(())` (400 MalformedXML). Die
/// Reihenfolge/Eindeutigkeit der Nummern prueft die Pipeline gegen die
/// Session (InvalidPart — dort fehlt der Session-Vergleich).
pub(crate) fn parse_complete_body(bytes: &[u8]) -> Result<Vec<CompletePart>, ()> {
    let text = std::str::from_utf8(bytes).map_err(|_| ())?;
    // Root toleriert das xmlns-Attribut von botocore (Task 13 — root_body).
    let body = root_body(text, "CompleteMultipartUpload").ok_or(())?;
    let mut parts = Vec::new();
    let mut rest = body;
    while let Some(p_start) = rest.find("<Part>") {
        let after = &rest[p_start + "<Part>".len()..];
        let Some(p_end) = after.find("</Part>") else {
            return Err(());
        };
        let block = &after[..p_end];
        let number = extract_tag(block, "PartNumber")
            .map(str::trim)
            .and_then(|v| v.parse::<u32>().ok())
            .ok_or(())?;
        let etag = extract_tag(block, "ETag")
            .map(str::trim)
            .map(|v| v.trim_matches('"').to_string())
            .ok_or(())?;
        if etag.is_empty() {
            return Err(());
        }
        parts.push(CompletePart {
            part_number: number,
            etag,
        });
        rest = &after[p_end + "</Part>".len()..];
    }
    if parts.is_empty() {
        return Err(());
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// UploadId-Form: 16 Kleinhex, Zufall (50 Ziehungen ohne Kollision —
    /// wie request_id_zufaellig).
    #[test]
    fn upload_id_form_und_zufaellig() {
        let mut ids = std::collections::BTreeSet::new();
        for _ in 0..50 {
            let id = random_upload_id();
            assert_eq!(id.len(), 16);
            assert!(id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
            assert!(
                ids.insert(id),
                "UploadId-Kollision nach {} Ziehungen",
                ids.len()
            );
        }
    }

    /// UploadId-Kantengrenze: leer/`/`/NUL/zu-lang -> invalid; Hex passt.
    #[test]
    fn upload_id_grenzen() {
        assert!(valid_upload_id("0123456789abcdef"));
        assert!(!valid_upload_id(""));
        assert!(!valid_upload_id("a/b"));
        assert!(!valid_upload_id("a\0b"));
        assert!(!valid_upload_id(&"x".repeat(65)));
        assert!(valid_upload_id(&"x".repeat(64)));
    }

    /// Initiate-XML: Wurzel + Bucket/Key/UploadId + Escape.
    #[test]
    fn initiate_xml_form() {
        let xml = initiate_multipart_xml("b<c", "dir/&x.bin", "0123456789abcdef");
        assert!(xml.contains("<InitiateMultipartUploadResult>"), "{xml}");
        assert!(xml.contains("<Bucket>b&lt;c</Bucket>"), "{xml}");
        assert!(xml.contains("<Key>dir/&amp;x.bin</Key>"), "{xml}");
        assert!(
            xml.contains("<UploadId>0123456789abcdef</UploadId>"),
            "{xml}"
        );
    }

    /// ListParts-XML: Wurzel + Pagination-Felder + Parts (Nummer/
    /// LastModified/quoted ETag/Groesse); leere Liste -> keine Part-Bloecke.
    #[test]
    fn list_parts_xml_form() {
        let list = PartsList {
            created_at_ms: 1_796_428_800_000,
            parts: vec![
                PartInfo {
                    part_number: 1,
                    size: 42,
                    etag: "a".repeat(32),
                },
                PartInfo {
                    part_number: 3,
                    size: 7,
                    etag: "b".repeat(32),
                },
            ],
        };
        let xml = list_parts_xml("medien", "x.bin", "0123456789abcdef", &list);
        assert!(xml.contains("<ListPartsResult>"), "{xml}");
        assert!(
            xml.contains("<NextPartNumberMarker>3</NextPartNumberMarker>"),
            "{xml}"
        );
        assert!(xml.contains("<IsTruncated>false</IsTruncated>"), "{xml}");
        assert!(xml.contains("<PartNumber>1</PartNumber>"), "{xml}");
        assert!(
            xml.contains(&format!("<ETag>\"{}\"</ETag>", "a".repeat(32))),
            "{xml}"
        );
        assert!(xml.contains("<Size>42</Size>"), "{xml}");
        assert!(
            xml.contains("<LastModified>2026-12-05T00:00:00Z</LastModified>"),
            "{xml}"
        );
        let empty = list_parts_xml(
            "b",
            "k",
            "id",
            &PartsList {
                created_at_ms: 0,
                parts: vec![],
            },
        );
        assert!(!empty.contains("<Part>"), "{empty}");
        assert!(
            empty.contains("<NextPartNumberMarker>0</NextPartNumberMarker>"),
            "{empty}"
        );
    }

    /// Complete-XML: Wurzel + Location/Bucket/Key + quoted ETag.
    #[test]
    fn complete_xml_form() {
        let xml = complete_multipart_xml("medien", "x.bin", "abc123-2");
        assert!(xml.contains("<CompleteMultipartUploadResult>"), "{xml}");
        assert!(xml.contains("<Location>/medien/x.bin</Location>"), "{xml}");
        assert!(xml.contains("<ETag>\"abc123-2\"</ETag>"), "{xml}");
    }

    /// Complete-Body-Parse: gueltige Parts (Quotes weg), Muell-Formen ->
    /// Err (leere Liste, fehlende Wurzel, offener Part, Muell-Nummer).
    #[test]
    fn complete_body_parse() {
        let ok = b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"aa\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>bb</ETag></Part></CompleteMultipartUpload>".to_vec();
        let parts = parse_complete_body(&ok).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(
            parts[0],
            CompletePart {
                part_number: 1,
                etag: "aa".into()
            }
        );
        assert_eq!(
            parts[1],
            CompletePart {
                part_number: 2,
                etag: "bb".into()
            }
        );

        // Whitespace/Rundum-Parse: Numbers + ETags mit Leerzeichen.
        let spaced = b"<CompleteMultipartUpload>\n  <Part>\n    <PartNumber> 7 </PartNumber>\n    <ETag> \"cc\" </ETag>\n  </Part>\n</CompleteMultipartUpload>".to_vec();
        let parts = parse_complete_body(&spaced).unwrap();
        assert_eq!(
            parts,
            vec![CompletePart {
                part_number: 7,
                etag: "cc".into()
            }]
        );

        // Fehlende/leere Parts.
        assert!(
            parse_complete_body(b"<CompleteMultipartUpload></CompleteMultipartUpload>").is_err()
        );
        // Fehlende Wurzel.
        assert!(
            parse_complete_body(b"<Part><PartNumber>1</PartNumber><ETag>x</ETag></Part>").is_err()
        );
        // Offener Part-Block.
        assert!(parse_complete_body(
            b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></CompleteMultipartUpload>"
        )
        .is_err());
        // Muell-Nummer / fehlender ETag.
        assert!(parse_complete_body(b"<CompleteMultipartUpload><Part><PartNumber>x</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>").is_err());
        assert!(parse_complete_body(b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>").is_err());
        // Leerer ETag.
        assert!(parse_complete_body(b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag></ETag></Part></CompleteMultipartUpload>").is_err());
        // Nicht-UTF8.
        assert!(parse_complete_body(&[0xff, 0xfe]).is_err());
    }

    /// Root-Tag mit xmlns-Attribut (botocore-Sendeverhalten, Task 13):
    /// parsed wie die kahle Form; ein fremdes Root-Tag geht nicht durch.
    #[test]
    fn complete_body_mit_namespace() {
        let ns = b"<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Part><PartNumber>1</PartNumber><ETag>\"aa\"</ETag></Part></CompleteMultipartUpload>".to_vec();
        let parts = parse_complete_body(&ns).unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0].part_number, 1);
        // Ein Root, der nur wie der richtige beginnt, zaehlt nicht.
        assert!(parse_complete_body(
            b"<CompleteMultipartUploadResult><Part/></CompleteMultipartUploadResult>"
        )
        .is_err());
    }

    /// root_body: Attribute am Root-Tag tolerated; Schliess-Tag ohne
    /// Attribute; ein Root, der nur wie der richtige beginnt, zaehlt nicht.
    #[test]
    fn root_body_attribute_tolerant() {
        assert_eq!(root_body("<A x=\"1\">inhalt</A>", "A"), Some("inhalt"));
        assert_eq!(root_body("<A>inhalt</A>", "A"), Some("inhalt"));
        assert_eq!(root_body("<AB>inhalt</AB>", "A"), None);
        assert_eq!(root_body("<A", "A"), None);
        assert_eq!(root_body("<A>ohne Ende", "A"), None);
    }
}
