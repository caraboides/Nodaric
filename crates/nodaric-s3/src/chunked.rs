//! aws-chunked-Dekodierung (Plan 3, Task 13): Clients wie aws-cli (botocore)
//! senden PutObject/UploadPart-Koerper als `Content-Encoding: aws-chunked` —
//! Hex-Chunk-Groessen-Framing (`<size-hex>;chunk-signature=<hex>\r\n<data>\r\n`
//! bis `0;...`) plus optionale Trailer. Die Dekodierung hier reicht der
//! Pipeline die reinen Objekt-Bytes; das Framing landet nie als Inhalt.
//!
//! Vertrauens-Regel (Task-8-Entscheidung): die `chunk-signature`-Werte werden
//! NICHT verifiziert — die Request-Signatur steht ueber dem Whole-Request
//! (x-amz-content-sha256 traegt den STREAMING-Wert als angemeldeten Hash),
//! inhaltliche Integritaet kommt aus BLAKE3/Manifest. Trailer-Checksummen
//! (x-amz-checksum-*) werden verworfen wie ueberall sonst.
//!
//! Formfehler (unvollstaendige Chunk-Zeile, abgebrochener Daten-Chunk,
//! Chunk-Groesse ueber [`MAX_CHUNK`]) sind Stream-Fehler — die Pipeline mappt
//! sie auf 500; erreicht werden sie nur durch signierte Requests, deren
//! Framing selbst defekt ist (dokumentierter Shortcut im task-13-report).

use axum::body::{Body, Bytes};
use axum::Error;

/// Ein Chunk darf nicht groesser sein als das groesste Fragment der Pipeline
/// (16 MiB) — ein defensives Limit gegen Riesen-Allokationen durch ein
/// single Framing-Header.
const MAX_CHUNK: usize = 16 * 1024 * 1024;

/// Chunk-Groessen-Zeile darf laenger sein als `<hex>;chunk-signature=<64>` —
/// 256 Bytes reichen allem, was Clients senden; laenger ist Frame-Muell.
const MAX_HEADER_LINE: usize = 256;

/// Dekodiert einen aws-chunked-Koerper: ersetzt den Body durch einen Strom,
/// der nur die decodierten Objekt-Bytes liefert (Trailer verworfen).
pub(crate) fn decode_aws_chunked(body: Body) -> Body {
    Body::from_stream(ChunkedDecoder::new(body.into_data_stream()))
}

/// `Content-Encoding: aws-chunked`? (Gross-/Kleinschreibung egal — HTTP-Form.)
pub(crate) fn is_aws_chunked(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("aws-chunked"))
}

/// Prefix der Streaming-Signatur-Algorithmen (AWS-Spec; Werte von
/// `x-amz-content-sha256`).
const STREAMING_PAYLOAD_PREFIX: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

/// Streaming-Signatur-Form ohne Header (Plan 5, Task 1 — restic-Akzeptanz):
/// minio-go (restic 0.18.1) sendet PutObject/UploadPart-Koerper als
/// aws-chunked, meldet das aber NUR ueber `x-amz-content-sha256:
/// STREAMING-AWS4-HMAC-SHA256-PAYLOAD` (bzw. `...-PAYLOAD-TRAILER`) — ein
/// `Content-Encoding`-Header geht nicht ueber die Wire (Go
/// `TransferEncoding`-Feld wird nicht serialisiert). Wer nur den Header
/// prüft, haelt die Framing-Bytes fuer Objektdaten und committet Muell.
/// Die chunk-signature-Werte bleiben unverifiziert (Task-8-Regel: die
/// Request-Signatur steht ueber dem Whole-Request, Integritaet aus
/// BLAKE3/Manifest).
pub(crate) fn is_streaming_payload(headers: &axum::http::HeaderMap) -> bool {
    let Some(v) = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let v = v.trim();
    // .get(..) statt Fest-Index-Slice (Haus-Muster sigv4.rs: .get(..8)):
    // ein Wert mit Multi-Byte-Zeichen ueber Index 34 panickte den Slice.
    // Der to_str-Guard oben filtert Nicht-ASCII aktuell schon heraus
    // (http 1.6), der Fix haelt die Funktion aber bedingungslos
    // panikfrei — egal wie sich das crates-Verhalten aendert.
    v.get(..STREAMING_PAYLOAD_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(STREAMING_PAYLOAD_PREFIX))
}

// ---------------------------------------------------------------------------
// Decoder-Stream
// ---------------------------------------------------------------------------

/// Wo im Framing stehen wir gerade?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Chunk-Groessen-Zeile lesen (bis CRLF).
    Header,
    /// Daten-Bytes der aktuellen Chunk-Groesse liefern.
    Data,
    /// Die zwei CRLF-Bytes nach den Chunk-Daten absichern.
    DataCrlf,
    /// Trailer-Zeilen nach dem Null-Chunk verwerfen (leere Zeile oder EOF
    /// beendet den Strom).
    Trailers,
}

/// Stream-Adapter: aws-chunked-Framing -> reine Objekt-Bytes. Puffert nie
/// mehr als einen ankommenden Chuck plus die aktuelle Chunk-Groesse (die
/// Pipeline liest schliesslich ohnehin in 16-MiB-Fragmenten).
pub(crate) struct ChunkedDecoder {
    inner: axum::body::BodyDataStream,
    buf: Vec<u8>,
    state: State,
    /// Rest-Bytes der aktuellen Chunk-Groesse (State::Data).
    remaining: usize,
    done: bool,
}

impl ChunkedDecoder {
    fn new(inner: axum::body::BodyDataStream) -> Self {
        Self {
            inner,
            buf: Vec::new(),
            state: State::Header,
            remaining: 0,
            done: false,
        }
    }

    /// Ein Fehler mit Grund (Frame-Verletzung).
    fn err(why: &str) -> axum::Error {
        Error::new(std::io::Error::other(format!("aws-chunked: {why}")))
    }
}

impl futures::Stream for ChunkedDecoder {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        loop {
            if self.done {
                return Poll::Ready(None);
            }
            match self.state {
                State::Data => {
                    if self.remaining == 0 {
                        self.state = State::DataCrlf;
                        continue;
                    }
                    if !self.buf.is_empty() {
                        let take = std::cmp::min(self.buf.len(), self.remaining);
                        let out = Bytes::copy_from_slice(&self.buf[..take]);
                        self.buf.drain(..take);
                        self.remaining -= take;
                        return Poll::Ready(Some(Ok(out)));
                    }
                    // Daten-Bytes kommen noch — unten nachladen.
                }
                State::DataCrlf => {
                    if self.buf.len() >= 2 {
                        if &self.buf[..2] != b"\r\n" {
                            return Poll::Ready(Some(Err(Self::err("Chunk-Daten ohne CRLF"))));
                        }
                        self.buf.drain(..2);
                        self.state = State::Header;
                        continue;
                    }
                    // CRLF kommt noch — nachladen.
                }
                State::Header => {
                    if let Some(pos) = find_crlf(&self.buf) {
                        if pos > MAX_HEADER_LINE {
                            return Poll::Ready(Some(Err(Self::err("Chunk-Zeile zu lang"))));
                        }
                        let line = String::from_utf8_lossy(&self.buf[..pos]).into_owned();
                        self.buf.drain(..pos + 2);
                        match chunk_size(&line) {
                            Ok(0) => {
                                self.state = State::Trailers;
                                continue;
                            }
                            Ok(n) if n <= MAX_CHUNK => {
                                self.remaining = n;
                                self.state = State::Data;
                                continue;
                            }
                            Ok(_) => {
                                return Poll::Ready(Some(Err(Self::err(
                                    "Chunk-Groesse ueber Limit",
                                ))));
                            }
                            Err(_) => {
                                return Poll::Ready(Some(Err(Self::err(
                                    "Chunk-Zeile missgebildet",
                                ))));
                            }
                        }
                    } else if self.buf.len() > MAX_HEADER_LINE {
                        return Poll::Ready(Some(Err(Self::err("Chunk-Zeile ohne CRLF zu lang"))));
                    }
                }
                State::Trailers => {
                    if let Some(pos) = find_crlf(&self.buf) {
                        if pos == 0 {
                            // Leere Zeile: Trailer-Ende.
                            self.done = true;
                            continue;
                        }
                        // Trailer-Zeile verwerfen (Checksummen siehe Doku).
                        self.buf.drain(..pos + 2);
                        continue;
                    }
                    // Weitere Trailer oder EOF — nachladen.
                }
            }
            // Nachladen vom inneren Strom.
            match std::pin::Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(chunk))) => {
                    if !chunk.is_empty() {
                        self.buf.extend_from_slice(&chunk);
                    }
                }
                Poll::Ready(Some(Err(e))) => {
                    self.done = true;
                    return Poll::Ready(Some(Err(e)));
                }
                Poll::Ready(None) => {
                    // EOF nur am Ende erlaubt: nach dem Null-Chunk (Trailers)
                    // oder bei einem voellig leeren Koerper. Ein abgebrochener
                    // Chunk ist ein Fehler, nie stille Content-Korruption.
                    let sauber = self.state == State::Trailers
                        || (self.state == State::Header && self.buf.is_empty());
                    if !sauber {
                        return Poll::Ready(Some(Err(Self::err("Strom endet mitten im Framing"))));
                    }
                    self.done = true;
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Hilfsfunktionen (auch unit-testbar ohne Stream)
// ---------------------------------------------------------------------------

/// Position des naechsten CRLF in `buf` (der Decoder laedt bei Bedarf nach —
/// keine Suche ueber Puffer-Grenzen hinaus noetig).
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

/// Chunk-Groesse einer Framing-Zeile: Hex vor dem ersten ';' (oder die ganze
/// Zeile, wenn kein ';' dasteht).
fn chunk_size(line: &str) -> Result<usize, ()> {
    let head = line.split(';').next().unwrap_or_default().trim();
    if head.is_empty() {
        return Err(());
    }
    usize::from_str_radix(head, 16).map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Header-Map aus (Name, Wert)-Paaren bauen (Test-Helfer fuer die
    /// Streaming-Erkennung). `from_bytes` statt `from_str`: die Wire-Form
    /// darf auch opakte Oktette tragen (hyper baut HeaderValues aus
    /// httparse-Bytes ohne Validierung) — `from_str` wuerde sie abweisen.
    fn headers_from(pairs: &[(&'static str, &'static str)]) -> axum::http::HeaderMap {
        let mut h = axum::http::HeaderMap::new();
        for (k, v) in pairs {
            h.insert(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                axum::http::HeaderValue::from_bytes(v.as_bytes()).unwrap(),
            );
        }
        h
    }

    /// Streaming-Erkennung ueber x-amz-content-sha256 (Plan 5, Task 1):
    /// PAYLOAD- und PAYLOAD-TRAILER-Form (auch klein geschrieben) sind
    /// aws-chunked; echte Hashes, Leerwerte und fremde Werte sind es nicht.
    #[test]
    fn streaming_payload_erkennung() {
        let yes =
            |pairs: &[(&'static str, &'static str)]| is_streaming_payload(&headers_from(pairs));
        let no =
            |pairs: &[(&'static str, &'static str)]| !is_streaming_payload(&headers_from(pairs));
        assert!(yes(&[(
            "x-amz-content-sha256",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
        )]));
        assert!(yes(&[(
            "x-amz-content-sha256",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
        )]));
        // Gross-/Kleinschreibung egal (HTTP-Form) + Whitespace um den Wert.
        assert!(yes(&[(
            "x-amz-content-sha256",
            "  streaming-aws4-hmac-sha256-payload  "
        )]));
        // Kein Streaming: echter Payload-Hash, UNSIGNED-PAYLOAD, leer, fehlt.
        assert!(no(&[("x-amz-content-sha256", "e3b0c44298fc1c14")]));
        assert!(no(&[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")]));
        assert!(no(&[("x-amz-content-sha256", "")]));
        assert!(no(&[("x-amz-content-sha256", "STREAMING")]));
        assert!(no(&[]));
        // Regression (Review): Wire-Form mit Multi-Byte-Zeichen ueber Byte-
        // Index 34 darf die Erkennung weder panicken noch fuer Streaming
        // halten (Slice-Grenze mitten im Zeichen; to_str filtert den Wert).
        assert!(no(&[(
            "x-amz-content-sha256",
            "STREAMING-AWS4-HMAC-SHA256-PAYLO\u{20AC}"
        )]));
        // Ein anderer Header heisst nicht Streaming (Namen case-insensitiv).
        assert!(no(&[(
            "x-amz-decoded-content-length",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
        )]));
    }

    /// chunk_size: Hex vor ';' und die Form ohne ';'.
    #[test]
    fn chunk_groesse_parse() {
        assert_eq!(chunk_size("a;chunk-signature=abc").unwrap(), 10);
        assert_eq!(chunk_size("0;chunk-signature=abc").unwrap(), 0);
        assert_eq!(chunk_size("FF").unwrap(), 255);
        assert!(chunk_size("").is_err());
        assert!(chunk_size("xyz;chunk-signature=a").is_err());
        assert!(chunk_size(";chunk-signature=a").is_err());
    }

    /// find_crlf: erste CRLF-Position, sonst keine.
    #[test]
    fn crlf_findung() {
        assert_eq!(find_crlf(b"ab\r\ncd"), Some(2));
        assert_eq!(find_crlf(b"\r\nx"), Some(0));
        assert_eq!(find_crlf(b"abc"), None);
    }

    /// Test-Helfer: `BodyDataStream` aus einem simplen Strom (der Decoder
    /// nimmt genau diesen Typ an).
    fn test_stream<S>(stream: S) -> axum::body::BodyDataStream
    where
        S: futures::Stream<Item = Result<Bytes, Error>> + Send + 'static,
    {
        axum::body::Body::from_stream(stream).into_data_stream()
    }

    /// Strom zu decodierten Bytes sammeln (Test-Kern).
    async fn decode_all(stream: axum::body::BodyDataStream) -> Result<Vec<u8>, axum::Error> {
        use futures::TryStreamExt;
        let chunks: Vec<Bytes> = ChunkedDecoder::new(stream).try_collect().await?;
        Ok(chunks.into_iter().flat_map(|b| b.to_vec()).collect())
    }

    /// Der Dekodierer ueber einen Strom: Framing -> reine Bytes.
    #[test]
    fn decoder_reicht_objekt_bytes() {
        let framed =
            b"4;chunk-signature=aa\r\nabcd\r\n5;chunk-signature=bb\r\nefghi\r\n0;chunk-signature=cc\r\n";
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(framed))]);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"abcdefghi");
    }

    /// Trailer-Variante (botocore TRAILER): Null-Chunk + Trailer-Zeilen +
    /// leere Zeile -> nur Objekt-Bytes.
    #[test]
    fn decoder_verwirft_trailer() {
        let framed = b"3;chunk-signature=aa\r\nabc\r\n0;chunk-signature=bb\r\nx-amz-checksum-crc32:xyz\r\n\r\n";
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(framed))]);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"abc");
    }

    /// Chunk ueber Chuck-Grenzen hinweg (zwei incoming chunks): der Decoder
    /// zaehlt ueber die Grenzen.
    #[test]
    fn decoder_ueber_chunk_grenzen() {
        let parts = vec![
            Ok::<_, Error>(Bytes::from_static(b"4;chunk-signature=aa\r\nab")),
            Ok(Bytes::from_static(b"cd\r\n0;chunk-signature=bb\r\n")),
        ];
        let stream = futures::stream::iter(parts);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"abcd");
    }

    /// Leerer Koerper (nur der Null-Chunk) -> leere Objekt-Bytes.
    #[test]
    fn decoder_null_chunk_allein() {
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(
            b"0;chunk-signature=aa\r\n",
        ))]);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"");
    }

    /// Formfehler: Daten-Chunk abbricht -> Stream-Fehler (nie stille
    /// Content-Korruption).
    #[test]
    fn decoder_abbruch_ist_fehler() {
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(
            b"9;chunk-signature=aa\r\nab",
        ))]);
        assert!(futures::executor::block_on(decode_all(test_stream(stream))).is_err());
    }

    /// Missgebildete Chunk-Zeile (kein Hex) -> Fehler.
    #[test]
    fn decoder_missgebildete_zeile() {
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(
            b"muell;chunk-signature=aa\r\n",
        ))]);
        assert!(futures::executor::block_on(decode_all(test_stream(stream))).is_err());
    }
}
