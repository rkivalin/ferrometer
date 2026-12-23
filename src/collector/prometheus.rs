use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use prometheus_parse::{Sample, Scrape, Value};

use crate::auth;
use crate::collector::Collector;
use crate::collector::families::{SCRAPE_DURATION_SECONDS, SCRAPE_SAMPLES_SCRAPED, UP};
use crate::collector::label_cache::LabelCache;
use crate::config::PrometheusCollectorConfig;
use crate::error::{Error, Result};
use crate::signal::{Labels, Metric, MetricType};
use crate::tls;

pub struct PrometheusScraper {
    name: String,
    client: reqwest::Client,
    url: String,
    auth_header: Option<String>,
    cache: LabelCache,
    /// Label set for the synthetic scrape-health metrics (`up`, …): the
    /// base labels plus `scraper=<name>`.
    health_labels: Arc<Labels>,
    /// Outcome of the previous tick, for transition-based logging. `None`
    /// before the first scrape.
    last_up: Option<bool>,
    /// Consecutive failed ticks so far; reported on recovery.
    failed_ticks: u64,
}

impl PrometheusScraper {
    pub async fn new(name: &str, config: &PrometheusCollectorConfig) -> Result<Self> {
        let auth_header = auth::resolve_header(&config.auth).await?;

        let builder = tls::configure(reqwest::Client::builder(), &config.tls).await?;
        let client = builder
            .timeout(*config.scrape_timeout)
            .build()
            .map_err(|e| Error::Collector(format!("failed to create HTTP client: {e}")))?;

        // Base labels come purely from user config. Nothing is auto-injected
        // — instance/host identity lives in the forwarder's resource
        // attributes per OTel semantic convention.
        let base: Labels = config
            .static_labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        let mut cache = LabelCache::new(base);
        let health_labels = cache.intern(
            [("scraper".to_string(), name.to_string())]
                .into_iter()
                .collect(),
        );

        Ok(Self {
            name: name.to_string(),
            client,
            url: config.url.clone(),
            auth_header,
            cache,
            health_labels,
            last_up: None,
            failed_ticks: 0,
        })
    }

    async fn scrape(&self) -> Result<String> {
        let mut req = self.client.get(&self.url);
        if let Some(auth) = &self.auth_header {
            req = req.header("Authorization", auth);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| Error::Collector(format!("scrape {}: {e}", self.url)))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::Collector(format!(
                "scrape {}: HTTP {status}",
                self.url
            )));
        }
        resp.text()
            .await
            .map_err(|e| Error::Collector(format!("scrape {}: body read: {e}", self.url)))
    }
}

#[async_trait]
impl Collector for PrometheusScraper {
    /// Scrape and parse the target. Always returns the synthetic scrape
    /// health series — `up` (1/0), `scrape_duration_seconds`,
    /// `scrape_samples_scraped` — as Prometheus itself would, so a down
    /// target is visible as `up == 0` rather than as a silently missing
    /// series. On failure no target samples are emitted for the tick (no
    /// stale last-seen values).
    ///
    /// Failures are logged on state transitions only: `warn` when the
    /// target goes down, `info` when it recovers (with the number of ticks
    /// it was down), `debug` for each repeat while down.
    async fn collect(&mut self) -> Result<Vec<Metric>> {
        let started = Instant::now();
        let outcome = self.scrape_and_parse().await;
        let duration = started.elapsed();

        let (mut metrics, samples) = match outcome {
            Ok((m, samples)) => {
                if self.last_up == Some(false) {
                    tracing::info!(
                        scraper = self.name,
                        url = self.url,
                        failed_ticks = self.failed_ticks,
                        "scrape target recovered"
                    );
                }
                self.last_up = Some(true);
                self.failed_ticks = 0;
                (m, samples)
            }
            Err(e) => {
                self.failed_ticks += 1;
                if self.last_up == Some(false) {
                    tracing::debug!(
                        scraper = self.name,
                        url = self.url,
                        error = %e,
                        failed_ticks = self.failed_ticks,
                        "scrape still failing"
                    );
                } else {
                    tracing::warn!(
                        scraper = self.name,
                        url = self.url,
                        error = %e,
                        "scrape target down"
                    );
                }
                self.last_up = Some(false);
                (Vec::new(), 0)
            }
        };

        let up = self.last_up == Some(true);
        let labels = &self.health_labels;
        metrics.push(UP.sample(if up { 1.0 } else { 0.0 }, labels.clone()));
        metrics.push(SCRAPE_DURATION_SECONDS.sample(duration.as_secs_f64(), labels.clone()));
        metrics.push(SCRAPE_SAMPLES_SCRAPED.sample(samples as f64, labels.clone()));
        Ok(metrics)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl PrometheusScraper {
    async fn scrape_and_parse(&mut self) -> Result<(Vec<Metric>, usize)> {
        let body = self.scrape().await?;
        self.parse(&body)
    }

    /// The metrics of `body`, a scrape in the Prometheus text format, and
    /// the number of its samples, for `scrape_samples_scraped`, which counts
    /// a histogram or a summary as one. A sample whose name isn't plain, as
    /// `is_plain_name` says, is in neither.
    fn parse(&mut self, body: &str) -> Result<(Vec<Metric>, usize)> {
        let lines = body.lines().map(|l| Ok(l.to_string()));
        let mut scrape = Scrape::parse(lines)
            .map_err(|e| Error::Collector(format!("parse scrape {}: {e}", self.url)))?;

        scrape
            .samples
            .retain(|sample| is_plain_name(&sample.metric));

        let samples = scrape.samples.len();
        let mut metrics = Vec::with_capacity(samples + 3);
        for sample in scrape.samples {
            if let Some(m) = self.sample_to_metric(sample) {
                metrics.push(m);
            }
        }
        Ok((metrics, samples))
    }

    fn sample_to_metric(&mut self, sample: Sample) -> Option<Metric> {
        let (value, metric_type) = match sample.value {
            Value::Counter(v) => (v, MetricType::Counter),
            Value::Gauge(v) => (v, MetricType::Gauge),
            Value::Untyped(v) => (v, MetricType::Counter),
            // The buckets of a histogram and the quantiles of a summary
            // don't fit ferrometer's Gauge/Counter model cleanly. Each such
            // sample is dropped with a debug log at every scrape. The parser
            // gives their `_sum` and `_count` as untyped samples.
            Value::Histogram(_) | Value::Summary(_) => {
                tracing::debug!(
                    scraper = self.name,
                    metric = sample.metric,
                    "dropping unsupported histogram/summary sample"
                );
                return None;
            }
        };

        let mut labels = Labels::new();
        for (k, v) in sample.labels.iter() {
            labels.insert(k.to_string(), v.to_string());
        }
        let interned = self.cache.intern(labels);

        let timestamp = i64::try_from(sample.timestamp.as_nanosecond())
            .map(|ns| std::time::UNIX_EPOCH + Duration::from_nanos(ns.max(0) as u64))
            .unwrap_or_else(|_| std::time::SystemTime::now());

        Some(Metric {
            name: crate::signal::intern_name(&sample.metric),
            labels: interned,
            value,
            timestamp,
            metric_type,
        })
    }
}

/// Whether `name` consists of ASCII letters, digits and underscores and
/// doesn't start with a digit. A name with a colon, a name that the text
/// format allows only in quotes and the empty name are not plain.
fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::collector::families;

    async fn scraper(url: &str) -> PrometheusScraper {
        let config: PrometheusCollectorConfig =
            toml::from_str(&format!("url = \"{url}\"")).unwrap();
        let _ = rustls::crypto::ring::default_provider().install_default();
        PrometheusScraper::new("demo", &config).await.unwrap()
    }

    /// The metrics of `body`, and the number of its samples.
    async fn parse(body: &str) -> (Vec<Metric>, usize) {
        let mut scraper = scraper("http://127.0.0.1/metrics").await;
        scraper.parse(body).unwrap()
    }

    /// The name, the labels, the type and the value of each metric, sorted.
    fn series(metrics: &[Metric]) -> Vec<String> {
        let mut series: Vec<String> = metrics
            .iter()
            .map(|m| format!("{}{:?} {:?} {}", m.name, m.labels, m.metric_type, m.value))
            .collect();
        series.sort();
        series
    }

    /// A scrape of a port that nothing listens on fails, and gives the
    /// series of the scrape's health alone.
    #[tokio::test]
    async fn reports_the_families_of_a_scrape() {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut scraper = scraper(&format!("http://127.0.0.1:{port}/metrics")).await;
        let metrics = scraper.collect().await.unwrap();

        let scrape = families::groups()
            .into_iter()
            .find(|(group, _)| *group == "prometheus");
        let (_, scrape) = scrape.unwrap();
        families::assert_of_families(&metrics, &scrape);
        families::assert_each_family(&metrics, &scrape);
    }

    #[tokio::test]
    async fn keeps_the_label_values_of_the_endpoint() {
        for (written, meant) in [
            (r"/items/{id}", "/items/{id}"),
            (r"a,b", "a,b"),
            (r"k=v", "k=v"),
            (r#"say \"hi\""#, r#"say "hi""#),
            (r"C:\\tmp", r"C:\tmp"),
            (r"one\ntwo", "one\ntwo"),
        ] {
            let body = format!("demo{{first=\"1\",value=\"{written}\",last=\"2\"}} 3\n");
            let (metrics, samples) = parse(&body).await;
            assert_eq!(samples, 1, "samples of {body}");
            let labels = [("first", "1"), ("last", "2"), ("value", meant)]
                .map(|(name, value)| (name.to_string(), value.to_string()));
            assert_eq!(*metrics[0].labels, Labels::from(labels), "labels of {body}");
        }
    }

    #[tokio::test]
    async fn leaves_out_a_sample_without_a_plain_name() {
        for sample in [
            "job:demo:rate5m 1",
            r#"{"demo.requests",path="/"} 1"#,
            r#"{"5xx"} 1"#,
            r#"{""} 1"#,
        ] {
            let (metrics, samples) = parse(&format!("{sample}\n_demo_2xx 2\n")).await;
            assert_eq!(
                series(&metrics),
                ["_demo_2xx{} Counter 2"],
                "beside {sample}"
            );
            assert_eq!(samples, 1, "samples beside {sample}");
        }
    }

    #[tokio::test]
    async fn gives_a_sample_the_type_of_its_metric() {
        let (metrics, samples) = parse(
            "# TYPE demo_requests_total counter\n\
             demo_requests_total 1\n\
             # TYPE demo_connections gauge\n\
             demo_connections 2\n\
             # TYPE demo_untyped untyped\n\
             demo_untyped 3\n\
             demo_without_type 4\n",
        )
        .await;
        assert_eq!(
            series(&metrics),
            [
                "demo_connections{} Gauge 2",
                "demo_requests_total{} Counter 1",
                "demo_untyped{} Counter 3",
                "demo_without_type{} Counter 4",
            ]
        );
        assert_eq!(samples, 4);
    }

    #[tokio::test]
    async fn keeps_the_time_of_a_sample_or_gives_it_that_of_the_scrape() {
        let before = SystemTime::now();
        let (metrics, _) = parse("demo_timed 1 1700000000123\ndemo 2\n").await;
        let after = SystemTime::now();
        let time = |name: &str| {
            let metric = metrics.iter().find(|m| &*m.name == name);
            metric.unwrap().timestamp
        };
        assert_eq!(
            time("demo_timed"),
            UNIX_EPOCH + Duration::from_millis(1_700_000_000_123)
        );
        assert!((before..=after).contains(&time("demo")));
    }
}
