use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The lag of each log shipper that runs, by the name of its table.
pub type ShipperLags = BTreeMap<String, Lag>;

/// How far behind a log shipper is. The shipper tells it which entry is the
/// oldest that it still has to deliver, and its clones, which share it, give
/// the age of that entry. Neither side ever waits for the other.
#[derive(Debug, Clone)]
pub struct Lag(Arc<AtomicU64>);

/// The time of a shipper that has nothing to deliver. The other times are
/// nanoseconds since the Unix epoch.
const NONE: u64 = u64::MAX;

impl Default for Lag {
    /// The lag of a shipper that has nothing to deliver.
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(NONE)))
    }
}

#[cfg_attr(
    not(all(feature = "log-source-journald-systemd", feature = "log-sink-loki")),
    allow(dead_code)
)]
impl Lag {
    /// Sets the time of the oldest entry that the shipper has to deliver.
    pub fn set_oldest(&self, timestamp: SystemTime) {
        let since_epoch = timestamp.duration_since(UNIX_EPOCH).unwrap_or_default();
        self.0
            .store(since_epoch.as_nanos() as u64, Ordering::Relaxed);
    }

    /// Says that the shipper has nothing to deliver.
    pub fn clear(&self) {
        self.0.store(NONE, Ordering::Relaxed);
    }
}

impl Lag {
    /// The age of the oldest entry that the shipper has to deliver, and zero
    /// if it has none or the entry is of a time to come.
    pub fn age(&self) -> Duration {
        match self.0.load(Ordering::Relaxed) {
            NONE => Duration::ZERO,
            oldest => (UNIX_EPOCH + Duration::from_nanos(oldest))
                .elapsed()
                .unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gives_the_age_of_the_oldest_entry_and_zero_without_one() {
        let lag = Lag::default();
        let reader = lag.clone();
        assert_eq!(reader.age(), Duration::ZERO);

        let hour = Duration::from_secs(3600);
        lag.set_oldest(SystemTime::now() - hour);
        assert!((hour..hour * 2).contains(&reader.age()));

        lag.set_oldest(SystemTime::now() + hour);
        assert_eq!(reader.age(), Duration::ZERO);

        lag.set_oldest(UNIX_EPOCH);
        assert!(reader.age() > hour);
        lag.clear();
        assert_eq!(reader.age(), Duration::ZERO);
    }
}
