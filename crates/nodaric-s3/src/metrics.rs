//! Request metrics for the S3 surface (design 2026-12-09, package B).
//! RAM only: the counters reset on a node restart (the UI empty state
//! documents this). The registry is shared between the metrics_record
//! middleware (writer, routes.rs) and the `/v1/ui/metrics` endpoint
//! (reader, nodaric-node ui/metrics.rs) — same process, no fan-out.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

/// One S3 operation class — one per operation the route table exposes.
/// Serde snake_case on the wire (UI contract).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OpClass {
    ListBuckets,
    CreateBucket,
    DeleteBucket,
    HeadBucket,
    ListObjects,
    GetObject,
    HeadObject,
    PutObject,
    DeleteObject,
    DeleteObjects,
    Multipart,
    Other,
}

/// Response class of a counted request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusClass {
    Ok,
    ClientErr,
    ServerErr,
}

impl From<u16> for StatusClass {
    fn from(status: u16) -> Self {
        match status {
            200..=399 => StatusClass::Ok,
            400..=499 => StatusClass::ClientErr,
            _ => StatusClass::ServerErr,
        }
    }
}

#[derive(Debug, Default, Serialize)]
pub struct OpCounts {
    pub ok: u64,
    pub client_err: u64,
    pub server_err: u64,
}

#[derive(Debug, Serialize)]
pub struct BucketMetrics {
    pub bucket: String,
    pub total: u64,
    pub by_op: BTreeMap<OpClass, OpCounts>,
}

#[derive(Debug, Serialize)]
pub struct MetricsSnapshot {
    /// Epoch ms at registry creation — the UI labels counters "since …".
    pub since_ms: u64,
    pub buckets: Vec<BucketMetrics>,
}

/// RAM counter store: (bucket, op, status class) -> count.
pub struct MetricsRegistry {
    since_ms: u64,
    counters: Mutex<HashMap<(String, OpClass, StatusClass), u64>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        let since_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            since_ms,
            counters: Mutex::new(HashMap::new()),
        }
    }

    pub fn record(&self, bucket: &str, op: OpClass, status: u16) {
        let key = (bucket.to_string(), op, StatusClass::from(status));
        *self.counters.lock().unwrap().entry(key).or_insert(0) += 1;
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let guards = self.counters.lock().unwrap();
        let mut buckets: BTreeMap<String, (u64, BTreeMap<OpClass, OpCounts>)> = BTreeMap::new();
        for ((bucket, op, status), count) in guards.iter() {
            let entry = buckets.entry(bucket.clone()).or_default();
            entry.0 += count;
            let counts = entry.1.entry(*op).or_default();
            match status {
                StatusClass::Ok => counts.ok += count,
                StatusClass::ClientErr => counts.client_err += count,
                StatusClass::ServerErr => counts.server_err += count,
            }
        }
        MetricsSnapshot {
            since_ms: self.since_ms,
            buckets: buckets
                .into_iter()
                .map(|(bucket, (total, by_op))| BucketMetrics { bucket, total, by_op })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_and_snapshots_per_bucket_and_op() {
        let reg = MetricsRegistry::new();
        reg.record("media", OpClass::PutObject, 200);
        reg.record("media", OpClass::PutObject, 200);
        reg.record("media", OpClass::GetObject, 404);
        reg.record("logs", OpClass::ListBuckets, 500);

        let snap = reg.snapshot();
        assert_eq!(snap.buckets.len(), 2);
        // Sorted by bucket name.
        assert_eq!(snap.buckets[0].bucket, "logs");
        assert_eq!(snap.buckets[0].total, 1);
        assert_eq!(snap.buckets[1].bucket, "media");
        assert_eq!(snap.buckets[1].total, 3);
        let puts = &snap.buckets[1].by_op[&OpClass::PutObject];
        assert_eq!((puts.ok, puts.client_err, puts.server_err), (2, 0, 0));
        let gets = &snap.buckets[1].by_op[&OpClass::GetObject];
        assert_eq!((gets.ok, gets.client_err, gets.server_err), (0, 1, 0));
        let lists = &snap.buckets[0].by_op[&OpClass::ListBuckets];
        assert_eq!(lists.server_err, 1);
    }

    #[test]
    fn status_class_maps_ranges() {
        assert_eq!(StatusClass::from(200), StatusClass::Ok);
        assert_eq!(StatusClass::from(304), StatusClass::Ok);
        assert_eq!(StatusClass::from(403), StatusClass::ClientErr);
        assert_eq!(StatusClass::from(404), StatusClass::ClientErr);
        assert_eq!(StatusClass::from(500), StatusClass::ServerErr);
        assert_eq!(StatusClass::from(503), StatusClass::ServerErr);
    }

    #[test]
    fn empty_registry_snapshots_empty() {
        let snap = MetricsRegistry::new().snapshot();
        assert!(snap.buckets.is_empty());
        assert!(snap.since_ms > 0);
    }
}