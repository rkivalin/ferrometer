use std::collections::HashMap;
use std::sync::Arc;

use crate::signal::Labels;

/// How many collections in a row don't use a label set before the cache drops
/// it, so that a series that is missing for one or two of them keeps it.
const COLLECTIONS_UNUSED: u64 = 3;

/// Intern cache for label sets. Collectors build a raw `Labels` each tick;
/// `intern` folds in the base labels (typically instance + configured static
/// labels), deduplicates against previously seen sets, and returns a shared
/// `Arc<Labels>`. A collector calls `end_collection` after each collection,
/// which drops the sets of the series that are gone.
///
/// On conflict between caller-supplied labels and base labels, the base
/// wins — the intent is that base labels are authoritative identifiers
/// (instance, job) that should never be overridden by whatever was scraped.
pub struct LabelCache {
    base: Labels,
    cache: HashMap<Arc<Labels>, Entry>,
    collection: u64,
}

struct Entry {
    labels: Arc<Labels>,
    /// The last collection that used the labels.
    used: u64,
}

impl LabelCache {
    pub fn new(base: Labels) -> Self {
        Self {
            base,
            cache: HashMap::new(),
            collection: 0,
        }
    }

    pub fn intern(&mut self, mut labels: Labels) -> Arc<Labels> {
        for (k, v) in &self.base {
            labels.insert(k.clone(), v.clone());
        }
        if let Some(entry) = self.cache.get_mut(&labels) {
            entry.used = self.collection;
            return entry.labels.clone();
        }
        let labels = Arc::new(labels);
        let entry = Entry {
            labels: labels.clone(),
            used: self.collection,
        };
        self.cache.insert(labels.clone(), entry);
        labels
    }

    /// Ends a collection and drops the label sets that none of the last
    /// `COLLECTIONS_UNUSED` used.
    #[cfg_attr(
        not(any(feature = "collector-unix", feature = "collector-prometheus")),
        allow(dead_code)
    )]
    pub fn end_collection(&mut self) {
        self.collection += 1;
        let collection = self.collection;
        self.cache
            .retain(|_, entry| collection - entry.used <= COLLECTIONS_UNUSED);
    }

    /// How many label sets the cache holds.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.cache.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(path: &str) -> Labels {
        [("path".to_string(), path.to_string())].into()
    }

    #[test]
    fn shares_the_labels_of_a_series_that_stays_or_comes_back_soon() {
        let mut cache = LabelCache::new([("job".to_string(), "web".to_string())].into());
        let first = cache.intern(labels("/"));
        assert_eq!(first["job"], "web");
        for _ in 0..10 {
            cache.end_collection();
            assert!(Arc::ptr_eq(&first, &cache.intern(labels("/"))));
        }

        // Without it in two collections.
        for _ in 0..3 {
            cache.end_collection();
        }
        assert!(Arc::ptr_eq(&first, &cache.intern(labels("/"))));
    }

    #[test]
    fn drops_the_labels_of_the_series_that_are_gone() {
        let mut cache = LabelCache::new(Labels::new());
        for collection in 0..100 {
            cache.intern(labels("/"));
            for n in 0..10 {
                cache.intern(labels(&format!("/{collection}/{n}")));
            }
            cache.end_collection();
            assert!(cache.len() <= 1 + 10 * 3, "{} label sets", cache.len());
        }
        for _ in 0..3 {
            cache.end_collection();
        }
        assert_eq!(cache.len(), 0);
    }
}
