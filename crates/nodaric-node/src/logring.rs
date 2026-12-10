//! Node log ring buffer + tracing capture layer (design 2026-12-09,
//! package C). RAM only: capacity 500 entries, oldest evicted; resets on
//! restart (the UI empty state documents this). The capture layer formats
//! tracing fields as space-joined `key=value` strings — several call sites
//! carry operationally important values in fields (cli.rs "started" with
//! node/rpc/ui, ui/auth.rs lockout with ip); message-only capture would
//! render those rows useless.
//!
//! Leak audit (2026-12-09, before this layer shipped): every `tracing::`
//! call site in the workspace was reviewed — only addresses, node/group
//! ids, error enums/strings and rate-limit IPs are logged; no admin
//! tokens, no plaintext secrets, no SigV4 secrets. The nodaric-s3 crate
//! logs nothing at all.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tracing::{field, Event};
use tracing_subscriber::layer::{Context, Layer};

/// Ring capacity — over it, the oldest entries are evicted.
pub const LOG_CAP: usize = 500;

/// One captured log entry. `fields` is the captured tracing fields as a
/// space-joined `key=value` string (empty when the event has none).
#[derive(Debug, Clone, Serialize)]
pub struct LogEntry {
    pub ts_ms: u64,
    pub level: String,
    pub target: String,
    pub message: String,
    pub fields: String,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// RAM ring: newest pushed last, oldest evicted over [`LOG_CAP`].
pub struct LogRing {
    entries: Mutex<VecDeque<LogEntry>>,
}

impl LogRing {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(VecDeque::new()),
        }
    }

    pub fn push(&self, entry: LogEntry) {
        let mut g = self.entries.lock().unwrap();
        g.push_back(entry);
        while g.len() > LOG_CAP {
            g.pop_front();
        }
    }

    /// Snapshot, NEWEST first. `level`: case-insensitive exact match on
    /// the level string ("info"/"warn"/"error"). `contains`:
    /// case-insensitive substring over message + target + fields.
    /// `limit`: clamped to [`LOG_CAP`].
    pub fn snapshot(
        &self,
        level: Option<&str>,
        contains: Option<&str>,
        limit: usize,
    ) -> Vec<LogEntry> {
        let g = self.entries.lock().unwrap();
        let limit = limit.min(LOG_CAP);
        let level_filter = level.map(str::to_lowercase);
        let needle = contains.map(str::to_lowercase);
        g.iter()
            .rev()
            .filter(|e| {
                if let Some(ref lv) = level_filter {
                    if e.level.to_lowercase() != *lv {
                        return false;
                    }
                }
                if let Some(ref n) = needle {
                    let hay = format!("{} {} {}", e.message, e.target, e.fields).to_lowercase();
                    if !hay.contains(n) {
                        return false;
                    }
                }
                true
            })
            .take(limit)
            .cloned()
            .collect()
    }
}

impl Default for LogRing {
    fn default() -> Self {
        Self::new()
    }
}

/// tracing_subscriber layer: pushes every event into the ring. The fmt
/// layer still writes to stderr — this layer never writes to `out`.
#[derive(Clone)]
pub struct LogCaptureLayer {
    ring: Arc<LogRing>,
}

impl LogCaptureLayer {
    pub fn new(ring: Arc<LogRing>) -> Self {
        Self { ring }
    }
}

impl<S> Layer<S> for LogCaptureLayer
where
    S: tracing::Subscriber,
{
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let mut visitor = CaptureVisitor::default();
        event.record(&mut visitor);
        self.ring.push(LogEntry {
            ts_ms: now_ms(),
            level: meta.level().as_str().to_string(),
            target: meta.target().to_string(),
            message: visitor.message,
            fields: visitor.fields.join(" "),
        });
    }
}

/// Collects the event's message + fields. The `message` field (the format
/// string, already interpolated at the call site) becomes `message`; every
/// other field becomes `name=value` in recording order. Display (`%`) and
/// Debug values both arrive via record_debug — numbers and Display-wrapped
/// values format without quotes; plain strings arrive via record_str and
/// stay raw.
#[derive(Default)]
struct CaptureVisitor {
    message: String,
    fields: Vec<String>,
}

impl field::Visit for CaptureVisitor {
    fn record_str(&mut self, field: &field::Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            self.fields.push(format!("{}={}", field.name(), value));
        }
    }

    fn record_debug(&mut self, field: &field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{:?}", value);
        } else {
            self.fields.push(format!("{}={:?}", field.name(), value));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt;

    fn entry(msg: &str) -> LogEntry {
        LogEntry {
            ts_ms: 0,
            level: "INFO".to_string(),
            target: "test".to_string(),
            message: msg.to_string(),
            fields: String::new(),
        }
    }

    #[test]
    fn ring_evicts_oldest_over_capacity() {
        let ring = LogRing::new();
        for i in 0..600 {
            ring.push(entry(&format!("e{i}")));
        }
        let snap = ring.snapshot(None, None, 1000);
        assert_eq!(snap.len(), 500);
        assert_eq!(snap[0].message, "e599"); // newest first
        assert_eq!(snap[499].message, "e100"); // oldest kept
    }

    #[test]
    fn snapshot_filters_level_and_substring_and_limit() {
        let ring = LogRing::new();
        let mut e = entry("started");
        e.level = "INFO".to_string();
        ring.push(e);
        let mut e = entry("UI login: rate-limit lockout active (429)");
        e.level = "WARN".to_string();
        ring.push(e);
        let mut e = entry("boom");
        e.level = "ERROR".to_string();
        ring.push(e);

        // newest first
        assert_eq!(ring.snapshot(None, None, 10)[0].message, "boom");
        // level filter (case-insensitive)
        let warns = ring.snapshot(Some("warn"), None, 10);
        assert_eq!(warns.len(), 1);
        assert_eq!(warns[0].message, "UI login: rate-limit lockout active (429)");
        // contains (case-insensitive, over message+target+fields)
        assert_eq!(ring.snapshot(None, Some("LOCKOUT"), 10).len(), 1);
        // limit
        assert_eq!(ring.snapshot(None, None, 2).len(), 2);
    }

    #[test]
    fn layer_captures_message_and_fields() {
        let ring = Arc::new(LogRing::new());
        let subscriber = tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer())
            .with(LogCaptureLayer::new(ring.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(node = "n1", rpc = "127.0.0.1:7000", "started");
            tracing::warn!(ip = "1.2.3.4", "lockout");
            tracing::info!("no fields here");
        });
        let snap = ring.snapshot(None, None, 10);
        assert_eq!(snap.len(), 3);
        // newest first
        assert_eq!(snap[0].message, "no fields here");
        assert_eq!(snap[0].fields, "");
        assert_eq!(snap[0].level, "INFO");
        assert_eq!(snap[1].message, "lockout");
        assert_eq!(snap[1].level, "WARN");
        assert_eq!(snap[1].fields, "ip=1.2.3.4");
        assert_eq!(snap[2].message, "started");
        assert_eq!(snap[2].fields, "node=n1 rpc=127.0.0.1:7000");
        assert!(!snap[0].target.is_empty());
    }
}