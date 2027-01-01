use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::{LazyLock, Mutex};
use std::time::SystemTime;

pub type Labels = BTreeMap<String, String>;

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    not(any(feature = "collector-unix", feature = "collector-prometheus")),
    allow(dead_code)
)]
pub enum MetricType {
    Gauge,
    Counter,
}

#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "forwarder-otlphttp"), allow(dead_code))]
pub struct Metric {
    pub name: Arc<str>,
    pub labels: Arc<Labels>,
    pub value: f64,
    pub timestamp: SystemTime,
    pub metric_type: MetricType,
}

/// Shares the names of metrics. Most workloads have a small fixed vocabulary
/// (a few hundred names across all collectors), so one allocation per unique
/// name amortizes to zero per-metric cost. Lookups by &str work via Arc's
/// Borrow<str> impl.
struct NameCache {
    names: HashSet<Arc<str>>,
    /// How many names there are when those that no metric has are dropped.
    full: usize,
}

/// How many names a cache has at least before it drops any.
const NAMES_KEPT: usize = 1000;

impl NameCache {
    fn new() -> Self {
        Self {
            names: HashSet::new(),
            full: NAMES_KEPT,
        }
    }

    fn intern(&mut self, name: &str) -> Arc<str> {
        if let Some(existing) = self.names.get(name) {
            return existing.clone();
        }
        if self.names.len() >= self.full {
            self.names.retain(|name| Arc::strong_count(name) > 1);
            self.full = NAMES_KEPT.max(self.names.len() * 2);
        }
        let arc: Arc<str> = Arc::from(name);
        self.names.insert(arc.clone());
        arc
    }
}

static NAMES: LazyLock<Mutex<NameCache>> = LazyLock::new(|| Mutex::new(NameCache::new()));

/// `name`, shared with the other metrics of the process that have it.
pub fn intern_name(name: &str) -> Arc<str> {
    NAMES.lock().expect("name cache poisoned").intern(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drops_the_names_that_no_metric_has() {
        let mut cache = NameCache::new();
        let kept = cache.intern("demo_up");
        for n in 0..10 * NAMES_KEPT {
            cache.intern(&format!("demo_{n}"));
            assert!(
                cache.names.len() <= NAMES_KEPT,
                "{} names",
                cache.names.len()
            );
        }
        assert!(Arc::ptr_eq(&kept, &cache.intern("demo_up")));
    }

    #[test]
    fn keeps_every_name_that_a_metric_has() {
        let mut cache = NameCache::new();
        let names: Vec<String> = (0..3 * NAMES_KEPT).map(|n| format!("demo_{n}")).collect();
        let kept: Vec<Arc<str>> = names.iter().map(|name| cache.intern(name)).collect();
        for (name, kept) in names.iter().zip(&kept) {
            assert!(Arc::ptr_eq(kept, &cache.intern(name)), "{name}");
        }
    }
}
