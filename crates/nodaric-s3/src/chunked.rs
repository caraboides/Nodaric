//! aws-chunked decoding (Plan 3, Task 13): clients like aws-cli (botocore)
//! send PutObject/UploadPart bodies as `Content-Encoding: aws-chunked` —
//! hex chunk-size framing (`<size-hex>;chunk-signature=<hex>\r\n<data>\r\n`
//! up to `0;...`) plus optional trailers. The decoding here hands the
//! pipeline the pure object bytes; the framing never lands as content.
//!
//! Trust rule (Task-8 decision): the `chunk-signature` values are
//! NOT verified — the request signature stands over the whole request
//! (x-amz-content-sha256 carries the STREAMING value as the declared
//! hash), content integrity comes from BLAKE3/manifest. Trailer checksums
//! (x-amz-checksum-*) are discarded like everywhere else.
//!
//! Form errors (incomplete chunk line, aborted data chunk,
//! chunk size over [`MAX_CHUNK`]) are stream errors — the pipeline maps
//! them to 500; they are only reached through signed requests whose
//! framing itself is defective (documented shortcut in the task-13 report).

use axum::body::{Body, Bytes};
use axum::Error;

/// A chunk must not be larger than the largest fragment of the pipeline
/// (16 MiB) — a defensive limit against giant allocations through a
/// single framing header.
const MAX_CHUNK: usize = 16 * 1024 * 1024;

/// Chunk-size line may be longer than `<hex>;chunk-signature=<64>` —
/// 256 bytes cover everything clients send; longer is frame junk.
const MAX_HEADER_LINE: usize = 256;

/// Decodes an aws-chunked body: replaces the body with a stream
/// that only yields the decoded object bytes (trailers discarded).
pub(crate) fn decode_aws_chunked(body: Body) -> Body {
    Body::from_stream(ChunkedDecoder::new(body.into_data_stream()))
}

/// `Content-Encoding: aws-chunked`? (upper/lower case irrelevant — HTTP
/// form.)
pub(crate) fn is_aws_chunked(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get(axum::http::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("aws-chunked"))
}

/// Prefix of the streaming signature algorithms (AWS spec; values from
/// `x-amz-content-sha256`).
const STREAMING_PAYLOAD_PREFIX: &str = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";

/// Streaming signature form without header (Plan 5, Task 1 — restic
/// acceptance): minio-go (restic 0.18.1) sends PutObject/UploadPart
/// bodies as aws-chunked, but reports it ONLY via `x-amz-content-sha256:
/// STREAMING-AWS4-HMAC-SHA256-PAYLOAD` (or `...-PAYLOAD-TRAILER`) — a
/// `Content-Encoding` header does not go over the wire (Go
/// `TransferEncoding` field is not serialized). Whoever only checks the
/// header takes the framing bytes for object data and commits junk.
/// The chunk-signature values stay unverified (Task-8 rule: the
/// request signature stands over the whole request, integrity from
/// BLAKE3/manifest).
pub(crate) fn is_streaming_payload(headers: &axum::http::HeaderMap) -> bool {
    let Some(v) = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let v = v.trim();
    // .get(..) instead of fixed index slice (house pattern sigv4.rs:
    // .get(..8)): a value with multi-byte chars over index 34 panicked
    // the slice. The to_str guard above already filters non-ASCII for
    // now (http 1.6), but the fix keeps the function unconditionally
    // panic-free — however the crates behavior changes.
    v.get(..STREAMING_PAYLOAD_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(STREAMING_PAYLOAD_PREFIX))
}

// ---------------------------------------------------------------------------
// Decoder stream
// ---------------------------------------------------------------------------

/// Where in the framing are we right now?
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Read chunk-size line (until CRLF).
    Header,
    /// Yield data bytes of the current chunk size.
    Data,
    /// Secure the two CRLF bytes after the chunk data.
    DataCrlf,
    /// Discard trailer lines after the null chunk (empty line or EOF
    /// ends the stream).
    Trailers,
}

/// Stream adapter: aws-chunked framing -> pure object bytes. Buffers never
/// more than one incoming chunk plus the current chunk size (the
/// pipeline reads in 16-MiB fragments anyway).
pub(crate) struct ChunkedDecoder {
    inner: axum::body::BodyDataStream,
    buf: Vec<u8>,
    state: State,
    /// Remaining bytes of the current chunk size (State::Data).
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

    /// One error with reason (frame violation).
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
                    // Data bytes not here yet — refill below.
                }
                State::DataCrlf => {
                    if self.buf.len() >= 2 {
                        if &self.buf[..2] != b"\r\n" {
                            return Poll::Ready(Some(Err(Self::err("chunk data without CRLF"))));
                        }
                        self.buf.drain(..2);
                        self.state = State::Header;
                        continue;
                    }
                    // CRLF not here yet — refill.
                }
                State::Header => {
                    if let Some(pos) = find_crlf(&self.buf) {
                        if pos > MAX_HEADER_LINE {
                            return Poll::Ready(Some(Err(Self::err("chunk line too long"))));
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
                                return Poll::Ready(Some(Err(Self::err("chunk size over limit"))));
                            }
                            Err(_) => {
                                return Poll::Ready(Some(Err(Self::err("chunk line malformed"))));
                            }
                        }
                    } else if self.buf.len() > MAX_HEADER_LINE {
                        return Poll::Ready(Some(Err(Self::err(
                            "chunk line without CRLF too long",
                        ))));
                    }
                }
                State::Trailers => {
                    if let Some(pos) = find_crlf(&self.buf) {
                        if pos == 0 {
                            // Empty line: trailer end.
                            self.done = true;
                            continue;
                        }
                        // Discard trailer line (checksums see docs).
                        self.buf.drain(..pos + 2);
                        continue;
                    }
                    // More trailers or EOF — refill.
                }
            }
            // Refill from the inner stream.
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
                    // EOF only allowed at the end: after the null chunk
                    // (trailers) or with a completely empty body. An
                    // aborted chunk is an error, never silent content
                    // corruption.
                    let clean = self.state == State::Trailers
                        || (self.state == State::Header && self.buf.is_empty());
                    if !clean {
                        return Poll::Ready(Some(Err(Self::err("stream ends mid-framing"))));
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
// Helper functions (also unit-testable without stream)
// ---------------------------------------------------------------------------

/// Position of the next CRLF in `buf` (the decoder refills on demand —
/// no search beyond buffer boundaries needed).
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

/// Chunk size of a framing line: hex before the first ';' (or the whole
/// line, if no ';' is present).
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

    /// Build a header map from (name, value) pairs (test helper for the
    /// streaming detection). `from_bytes` instead of `from_str`: the
    /// wire form may carry opaque octets too (hyper builds HeaderValues
    /// from httparse bytes without validation) — `from_str` would
    /// reject them.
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

    /// Streaming detection via x-amz-content-sha256 (Plan 5, Task 1):
    /// PAYLOAD and PAYLOAD-TRAILER forms (also lowercase) are
    /// aws-chunked; real hashes, empty values and foreign values are
    /// not.
    #[test]
    fn streaming_payload_detection() {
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
        // Upper/lower case irrelevant (HTTP form) + whitespace around
        // the value.
        assert!(yes(&[(
            "x-amz-content-sha256",
            "  streaming-aws4-hmac-sha256-payload  "
        )]));
        // No streaming: real payload hash, UNSIGNED-PAYLOAD, empty,
        // missing.
        assert!(no(&[("x-amz-content-sha256", "e3b0c44298fc1c14")]));
        assert!(no(&[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")]));
        assert!(no(&[("x-amz-content-sha256", "")]));
        assert!(no(&[("x-amz-content-sha256", "STREAMING")]));
        assert!(no(&[]));
        // Regression (review): wire form with multi-byte chars over byte
        // index 34 must neither panic the detection nor treat it as
        // streaming (slice boundary mid-char; to_str filters the value).
        assert!(no(&[(
            "x-amz-content-sha256",
            "STREAMING-AWS4-HMAC-SHA256-PAYLO\u{20AC}"
        )]));
        // A different header does not mean streaming (names
        // case-insensitive).
        assert!(no(&[(
            "x-amz-decoded-content-length",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
        )]));
    }

    /// chunk_size: hex before ';' and the form without ';'.
    #[test]
    fn chunk_size_parse() {
        assert_eq!(chunk_size("a;chunk-signature=abc").unwrap(), 10);
        assert_eq!(chunk_size("0;chunk-signature=abc").unwrap(), 0);
        assert_eq!(chunk_size("FF").unwrap(), 255);
        assert!(chunk_size("").is_err());
        assert!(chunk_size("xyz;chunk-signature=a").is_err());
        assert!(chunk_size(";chunk-signature=a").is_err());
    }

    /// find_crlf: first CRLF position, otherwise none.
    #[test]
    fn crlf_finding() {
        assert_eq!(find_crlf(b"ab\r\ncd"), Some(2));
        assert_eq!(find_crlf(b"\r\nx"), Some(0));
        assert_eq!(find_crlf(b"abc"), None);
    }

    /// Test helper: `BodyDataStream` from a simple stream (the decoder
    /// takes exactly this type).
    fn test_stream<S>(stream: S) -> axum::body::BodyDataStream
    where
        S: futures::Stream<Item = Result<Bytes, Error>> + Send + 'static,
    {
        axum::body::Body::from_stream(stream).into_data_stream()
    }

    /// Collect stream into decoded bytes (test core).
    async fn decode_all(stream: axum::body::BodyDataStream) -> Result<Vec<u8>, axum::Error> {
        use futures::TryStreamExt;
        let chunks: Vec<Bytes> = ChunkedDecoder::new(stream).try_collect().await?;
        Ok(chunks.into_iter().flat_map(|b| b.to_vec()).collect())
    }

    /// The decoder over a stream: framing -> pure bytes.
    #[test]
    fn decoder_yields_object_bytes() {
        let framed =
            b"4;chunk-signature=aa\r\nabcd\r\n5;chunk-signature=bb\r\nefghi\r\n0;chunk-signature=cc\r\n";
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(framed))]);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"abcdefghi");
    }

    /// Trailer variant (botocore TRAILER): null chunk + trailer lines +
    /// empty line -> only object bytes.
    #[test]
    fn decoder_discards_trailers() {
        let framed = b"3;chunk-signature=aa\r\nabc\r\n0;chunk-signature=bb\r\nx-amz-checksum-crc32:xyz\r\n\r\n";
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(framed))]);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"abc");
    }

    /// Chunk across chunk boundaries (two incoming chunks): the decoder
    /// counts over the boundaries.
    #[test]
    fn decoder_over_chunk_limits() {
        let parts = vec![
            Ok::<_, Error>(Bytes::from_static(b"4;chunk-signature=aa\r\nab")),
            Ok(Bytes::from_static(b"cd\r\n0;chunk-signature=bb\r\n")),
        ];
        let stream = futures::stream::iter(parts);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"abcd");
    }

    /// Empty body (only the null chunk) -> empty object bytes.
    #[test]
    fn decoder_null_chunk_alone() {
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(
            b"0;chunk-signature=aa\r\n",
        ))]);
        let decoded = futures::executor::block_on(decode_all(test_stream(stream))).unwrap();
        assert_eq!(decoded, b"");
    }

    /// Form error: data chunk aborts -> stream error (never silent
    /// content corruption).
    #[test]
    fn decoder_abort_is_error() {
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(
            b"9;chunk-signature=aa\r\nab",
        ))]);
        assert!(futures::executor::block_on(decode_all(test_stream(stream))).is_err());
    }

    /// Malformed chunk line (no hex) -> error.
    #[test]
    fn decoder_malformed_line() {
        let stream = futures::stream::iter(vec![Ok::<_, Error>(Bytes::from_static(
            b"junk;chunk-signature=aa\r\n",
        ))]);
        assert!(futures::executor::block_on(decode_all(test_stream(stream))).is_err());
    }
}
