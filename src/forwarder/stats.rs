use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// The stats of each forwarder, by the name of its table.
pub type StatsByForwarder = BTreeMap<String, ForwarderStats>;

/// How a forwarder does. The forwarder tells it, and its clones, which share
/// it, give what it was told. Neither side ever waits for the other.
#[derive(Debug, Clone, Default)]
pub struct ForwarderStats(Arc<Counts>);

#[derive(Debug, Default)]
struct Counts {
    buffered_metrics: AtomicU64,
    dropped_metrics: AtomicU64,
    failed_requests: AtomicU64,
}

#[cfg_attr(not(feature = "forwarder-otlphttp"), allow(dead_code))]
impl ForwarderStats {
    /// Sets how many metrics wait to be sent, with those of a request in
    /// flight.
    pub fn set_buffered_metrics(&self, count: usize) {
        self.0
            .buffered_metrics
            .store(count as u64, Ordering::Relaxed);
    }

    /// Counts `count` metrics that are lost.
    pub fn add_dropped_metrics(&self, count: usize) {
        self.0
            .dropped_metrics
            .fetch_add(count as u64, Ordering::Relaxed);
    }

    /// Counts a request that failed.
    pub fn add_failed_request(&self) {
        self.0.failed_requests.fetch_add(1, Ordering::Relaxed);
    }
}

impl ForwarderStats {
    /// How many metrics wait to be sent, with those of a request in flight.
    pub fn buffered_metrics(&self) -> u64 {
        self.0.buffered_metrics.load(Ordering::Relaxed)
    }

    /// How many metrics were lost since the start.
    pub fn dropped_metrics(&self) -> u64 {
        self.0.dropped_metrics.load(Ordering::Relaxed)
    }

    /// How many requests failed since the start.
    pub fn failed_requests(&self) -> u64 {
        self.0.failed_requests.load(Ordering::Relaxed)
    }
}
