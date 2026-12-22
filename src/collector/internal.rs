use std::sync::Arc;

use async_trait::async_trait;

use crate::collector::Collector;
use crate::collector::families::FERROMETER_LOG_SHIPPER_LAG_SECONDS;
use crate::collector::label_cache::LabelCache;
use crate::config::InternalCollectorConfig;
use crate::error::Result;
use crate::lag::{Lag, ShipperLags};
use crate::signal::{Labels, Metric};

/// Reports ferrometer itself, from what its other tasks publish.
pub struct InternalCollector {
    name: String,
    /// The lag of each log shipper, with the labels of its series.
    shippers: Vec<(Arc<Labels>, Lag)>,
}

impl InternalCollector {
    pub fn new(name: &str, config: &InternalCollectorConfig, lags: &ShipperLags) -> Self {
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
        Self {
            name: name.to_string(),
            shippers,
        }
    }
}

#[async_trait]
impl Collector for InternalCollector {
    async fn collect(&mut self) -> Result<Vec<Metric>> {
        Ok(self
            .shippers
            .iter()
            .map(|(labels, lag)| {
                FERROMETER_LOG_SHIPPER_LAG_SECONDS.sample(lag.age().as_secs_f64(), labels.clone())
            })
            .collect())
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
        let mut collector = InternalCollector::new("self", &config, &lags);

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
    async fn reports_the_families_of_ferrometer_itself() {
        let config: InternalCollectorConfig = toml::from_str("").unwrap();
        let lags = ShipperLags::from([("journal".to_string(), Lag::default())]);
        let mut collector = InternalCollector::new("self", &config, &lags);
        let metrics = collector.collect().await.unwrap();

        let groups = families::groups();
        let (_, internal) = groups
            .iter()
            .find(|(group, _)| *group == "internal")
            .unwrap();
        families::assert_of_families(&metrics, internal);
        families::assert_each_family(&metrics, internal);

        let mut collector = InternalCollector::new("self", &config, &ShipperLags::new());
        assert!(collector.collect().await.unwrap().is_empty());
    }
}
