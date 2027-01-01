use std::sync::Arc;

use async_trait::async_trait;

use crate::collector::Collector;
use crate::collector::families::{
    FERROMETER_FORWARDER_BUFFERED_METRICS, FERROMETER_FORWARDER_DROPPED_METRICS_TOTAL,
    FERROMETER_FORWARDER_FAILED_REQUESTS_TOTAL, FERROMETER_LOG_SHIPPER_LAG_SECONDS,
};
use crate::collector::label_cache::LabelCache;
use crate::config::InternalCollectorConfig;
use crate::error::Result;
use crate::forwarder::stats::{ForwarderStats, StatsByForwarder};
use crate::lag::{Lag, ShipperLags};
use crate::signal::{Labels, Metric};

/// Reports ferrometer itself, from what its other tasks publish.
pub struct InternalCollector {
    name: String,
    /// The lag of each log shipper, with the labels of its series.
    shippers: Vec<(Arc<Labels>, Lag)>,
    /// The stats of each forwarder, with the labels of its series.
    forwarders: Vec<(Arc<Labels>, ForwarderStats)>,
}

impl InternalCollector {
    pub fn new(
        name: &str,
        config: &InternalCollectorConfig,
        lags: &ShipperLags,
        stats: &StatsByForwarder,
    ) -> Self {
        let base: Labels = config
            .static_labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut cache = LabelCache::new(base);
        let shippers = lags
            .iter()
            .map(|(shipper, lag)| {
                let labels = [("shipper".to_string(), shipper.clone())].into();
                (cache.intern(labels), lag.clone())
            })
            .collect();
        let forwarders = stats
            .iter()
            .map(|(forwarder, stats)| {
                let labels = [("forwarder".to_string(), forwarder.clone())].into();
                (cache.intern(labels), stats.clone())
            })
            .collect();
        Self {
            name: name.to_string(),
            shippers,
            forwarders,
        }
    }
}

#[async_trait]
impl Collector for InternalCollector {
    async fn collect(&mut self) -> Result<Vec<Metric>> {
        let lags = self.shippers.iter().map(|(labels, lag)| {
            FERROMETER_LOG_SHIPPER_LAG_SECONDS.sample(lag.age().as_secs_f64(), labels.clone())
        });
        let stats = self.forwarders.iter().flat_map(|(labels, stats)| {
            [
                (
                    FERROMETER_FORWARDER_BUFFERED_METRICS,
                    stats.buffered_metrics(),
                ),
                (
                    FERROMETER_FORWARDER_DROPPED_METRICS_TOTAL,
                    stats.dropped_metrics(),
                ),
                (
                    FERROMETER_FORWARDER_FAILED_REQUESTS_TOTAL,
                    stats.failed_requests(),
                ),
            ]
            .map(|(family, value)| family.sample(value as f64, labels.clone()))
        });
        Ok(lags.chain(stats).collect())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use super::*;
    use crate::collector::families;

    #[tokio::test]
    async fn reports_the_lag_of_each_shipper_with_the_static_labels() {
        let config: InternalCollectorConfig =
            toml::from_str("static-labels = { role = \"edge\" }").unwrap();
        let lags: ShipperLags = ["copy", "journal"]
            .map(|name| (name.to_string(), Lag::default()))
            .into();
        let mut collector =
            InternalCollector::new("self", &config, &lags, &StatsByForwarder::new());

        let metrics = collector.collect().await.unwrap();
        let labels: Vec<Labels> = metrics.iter().map(|m| (*m.labels).clone()).collect();
        let expected = ["copy", "journal"].map(|name| {
            Labels::from([("role", "edge"), ("shipper", name)].map(|(k, v)| (k.into(), v.into())))
        });
        assert_eq!(labels, expected);
        assert!(metrics.iter().all(|metric| metric.value == 0.0));

        lags["journal"].set_oldest(SystemTime::now() - Duration::from_secs(60));
        let metrics = collector.collect().await.unwrap();
        assert_eq!(metrics[0].value, 0.0);
        assert!((60.0..120.0).contains(&metrics[1].value));
    }

    #[tokio::test]
    async fn reports_the_stats_of_each_forwarder_with_the_static_labels() {
        let config: InternalCollectorConfig =
            toml::from_str("static-labels = { role = \"edge\" }").unwrap();
        let stats: StatsByForwarder = ["copy", "main"]
            .map(|name| (name.to_string(), ForwarderStats::default()))
            .into();
        let mut collector = InternalCollector::new("self", &config, &ShipperLags::new(), &stats);
        let mut collected = async || -> Vec<(String, String, f64)> {
            let metrics = collector.collect().await.unwrap();
            metrics
                .iter()
                .map(|metric| {
                    assert_eq!(metric.labels["role"], "edge");
                    let forwarder = metric.labels["forwarder"].clone();
                    (forwarder, metric.name.to_string(), metric.value)
                })
                .collect()
        };
        let series = |forwarder: &str, values: [f64; 3]| {
            [
                "ferrometer_forwarder_buffered_metrics",
                "ferrometer_forwarder_dropped_metrics_total",
                "ferrometer_forwarder_failed_requests_total",
            ]
            .into_iter()
            .zip(values)
            .map(|(name, value)| (forwarder.to_string(), name.to_string(), value))
            .collect::<Vec<_>>()
        };
        let untouched = series("copy", [0.0; 3]);
        let first = [untouched.clone(), series("main", [0.0; 3])].concat();
        assert_eq!(collected().await, first);

        stats["main"].set_buffered_metrics(7);
        stats["main"].add_dropped_metrics(3);
        stats["main"].add_dropped_metrics(2);
        stats["main"].add_failed_request();
        let second = [untouched, series("main", [7.0, 5.0, 1.0])].concat();
        assert_eq!(collected().await, second);
    }

    #[tokio::test]
    async fn reports_the_families_of_ferrometer_itself() {
        let config: InternalCollectorConfig = toml::from_str("").unwrap();
        let lags = ShipperLags::from([("journal".to_string(), Lag::default())]);
        let stats = StatsByForwarder::from([("main".to_string(), ForwarderStats::default())]);
        let mut collector = InternalCollector::new("self", &config, &lags, &stats);
        let metrics = collector.collect().await.unwrap();

        let groups = families::groups();
        let (_, internal) = groups
            .iter()
            .find(|(group, _)| *group == "internal")
            .unwrap();
        families::assert_of_families(&metrics, internal);
        families::assert_each_family(&metrics, internal);

        let mut collector = InternalCollector::new(
            "self",
            &config,
            &ShipperLags::new(),
            &StatsByForwarder::new(),
        );
        assert!(collector.collect().await.unwrap().is_empty());
    }
}
