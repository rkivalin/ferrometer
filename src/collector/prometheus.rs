use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use prometheus_parse::{Sample, Scrape, Value};

use crate::auth;
use crate::collector::Collector;
use crate::collector::families::{SCRAPE_DURATION_SECONDS, SCRAPE_SAMPLES_SCRAPED, UP};
use crate::collector::label_cache::LabelCache;
use crate::config::PrometheusCollectorConfig;
use crate::error::{Error, Result, with_sources};
use crate::http;
use crate::signal::{Labels, Metric, MetricType};
use crate::tls;

pub struct PrometheusScraper {
    name: String,
    client: reqwest::Client,
    url: String,
    /// `url` as the log and the errors have it.
    log_url: String,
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
        let auth_header = auth::resolve_header(&format!("collector {name}"), &config.auth).await?;

        let builder = tls::configure(http::client_builder(), &config.tls).await?;
        let client = builder
            .timeout(*config.scrape_timeout)
            .build()
            .map_err(|e| {
                let e = with_sources(&e);
                Error::Collector(format!("failed to create HTTP client: {e}"))
            })?;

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
            log_url: http::url_for_log(&config.url),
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
        let resp = req.send().await.map_err(|e| {
            Error::Collector(format!(
                "scrape {}: {}",
                self.log_url,
                with_sources(&e.without_url())
            ))
        })?;
        let status = resp.status();
        if !status.is_success() {
            return Err(Error::Collector(format!(
                "scrape {}: HTTP {status}",
                self.log_url
            )));
        }
        resp.text().await.map_err(|e| {
            Error::Collector(format!(
                "scrape {}: body read: {}",
                self.log_url,
                with_sources(&e.without_url())
            ))
        })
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

        let mut metrics = match outcome {
            Ok(m) => {
                if self.last_up == Some(false) {
                    tracing::info!(
                        scraper = self.name,
                        url = self.log_url,
                        failed_ticks = self.failed_ticks,
                        "scrape target recovered"
                    );
                }
                self.last_up = Some(true);
                self.failed_ticks = 0;
                m
            }
            Err(e) => {
                self.failed_ticks += 1;
                if self.last_up == Some(false) {
                    tracing::debug!(
                        scraper = self.name,
                        url = self.log_url,
                        error = %e,
                        failed_ticks = self.failed_ticks,
                        "scrape still failing"
                    );
                } else {
                    tracing::warn!(
                        scraper = self.name,
                        url = self.log_url,
                        error = %e,
                        "scrape target down"
                    );
                }
                self.last_up = Some(false);
                Vec::new()
            }
        };
        let samples = metrics.len();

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
    async fn scrape_and_parse(&mut self) -> Result<Vec<Metric>> {
        let body = self.scrape().await?;
        let metrics = self.parse(&body)?;
        self.cache.end_collection();
        Ok(metrics)
    }

    /// The metrics of `body`, a scrape in the Prometheus text format: one for
    /// each sample, each bucket of a histogram and each quantile of a summary
    /// among them, but none for a sample whose name isn't plain, as
    /// `is_plain_name` says. A body with text that holds no metrics at all, as
    /// `holds_no_metrics` says, is an error.
    fn parse(&mut self, body: &str) -> Result<Vec<Metric>> {
        let lines = body.lines().map(|l| Ok(l.to_string()));
        let scrape = Scrape::parse(lines)
            .map_err(|e| Error::Collector(format!("parse scrape {}: {e}", self.log_url)))?;
        if scrape.samples.is_empty() && holds_no_metrics(body) {
            return Err(Error::Collector(format!(
                "scrape {}: the answer holds no metrics in the Prometheus text format",
                self.log_url
            )));
        }

        let mut metrics = Vec::with_capacity(scrape.samples.len() + 3);
        for sample in scrape.samples {
            if is_plain_name(&sample.metric) {
                self.push_metrics(sample, &mut metrics);
            }
        }
        Ok(metrics)
    }

    /// Adds the metrics of `sample` to `metrics`: a counter `<name>_bucket`
    /// with the label `le` for each bucket of a histogram, a gauge with the
    /// label `quantile` for each quantile of a summary, and one metric for
    /// any other sample.
    fn push_metrics(&mut self, sample: Sample, metrics: &mut Vec<Metric>) {
        let timestamp = i64::try_from(sample.timestamp.as_nanosecond())
            .map(|ns| std::time::UNIX_EPOCH + Duration::from_nanos(ns.max(0) as u64))
            .unwrap_or_else(|_| std::time::SystemTime::now());

        let name = sample.metric;
        let labels: Labels = sample
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let with = |label: &str, bound: f64| {
            let mut labels = labels.clone();
            labels.insert(label.to_string(), bound_text(bound));
            labels
        };

        let mut push = |name: &str, labels: Labels, value: f64, metric_type: MetricType| {
            metrics.push(Metric {
                name: crate::signal::intern_name(name),
                labels: self.cache.intern(labels),
                value,
                timestamp,
                metric_type,
            });
        };

        match sample.value {
            Value::Counter(v) | Value::Untyped(v) => push(&name, labels, v, MetricType::Counter),
            Value::Gauge(v) => push(&name, labels, v, MetricType::Gauge),
            Value::Histogram(buckets) => {
                let name = format!("{name}_bucket");
                for bucket in buckets {
                    let labels = with("le", bucket.less_than);
                    push(&name, labels, bucket.count, MetricType::Counter);
                }
            }
            Value::Summary(quantiles) => {
                for quantile in quantiles {
                    let labels = with("quantile", quantile.quantile);
                    push(&name, labels, quantile.count, MetricType::Gauge);
                }
            }
        }
    }
}

/// Whether `body`, in which the parser found no sample, has text other than
/// comments, and no line `# TYPE` or `# HELP` of a metric either.
fn holds_no_metrics(body: &str) -> bool {
    let mut has_text = false;
    for line in body.lines().map(str::trim) {
        if let Some(comment) = line.strip_prefix('#') {
            let mut words = comment.split_whitespace();
            if matches!(words.next(), Some("TYPE" | "HELP")) && words.next().is_some() {
                return false;
            }
        } else if !line.is_empty() {
            has_text = true;
        }
    }
    has_text
}

/// Whether `name` consists of ASCII letters, digits and underscores and
/// doesn't start with a digit. A name with a colon, a name that the text
/// format allows only in quotes and the empty name are not plain.
fn is_plain_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `bound` as the value of the label `le` or `quantile`: `+Inf`, `-Inf`,
/// `NaN`, or the shortest decimal that reads back as the same number, without
/// an exponent.
fn bound_text(bound: f64) -> String {
    if bound.is_infinite() {
        let text = if bound > 0.0 { "+Inf" } else { "-Inf" };
        return text.to_string();
    }
    bound.to_string()
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::collector::families;
    use crate::journal_log::logged_by;
    use crate::stand_in;

    async fn scraper(url: &str) -> PrometheusScraper {
        let config: PrometheusCollectorConfig =
            toml::from_str(&format!("url = \"{url}\"")).unwrap();
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        PrometheusScraper::new("demo", &config).await.unwrap()
    }

    async fn parse(body: &str) -> Vec<Metric> {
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
        let (endpoint, _held) = stand_in::refuse();
        let mut scraper = scraper(&format!("{endpoint}/metrics")).await;
        let metrics = scraper.collect().await.unwrap();

        let scrape = families::groups()
            .into_iter()
            .find(|(group, _)| *group == "prometheus");
        let (_, scrape) = scrape.unwrap();
        families::assert_of_families(&metrics, &scrape);
        families::assert_each_family(&metrics, &scrape);
    }

    /// The target gets the credentials of its URL, and is down for three
    /// scrapes, with no answer, with half of one and with an error, before
    /// it is up.
    #[test]
    fn logs_the_url_without_its_credentials() {
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            assert_eq!(
                request.header("authorization"),
                Some("Basic c2NyYXBlcjpodW50ZXIy")
            );
            requests += 1;
            match requests {
                1 => {}
                2 => request.write("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\ndemo_up 1\n"),
                3 => request.answer("503 Service Unavailable", "", ""),
                _ => request.answer("200 OK", "", "demo_up 1\n"),
            }
        });
        let url = endpoint.replace("http://", "http://scraper:hunter2@") + "/metrics?token=s3cr3t";
        let log = logged_by(async {
            let mut scraper = scraper(&url).await;
            for up in [0.0, 0.0, 0.0, 1.0] {
                let metrics = scraper.collect().await.unwrap();
                assert_eq!(metrics.iter().find(|m| &*m.name == "up").unwrap().value, up);
            }
        });

        let logged = format!("url=\"{endpoint}/metrics\"");
        for message in [
            "scrape target down",
            "scrape still failing",
            "scrape target recovered",
        ] {
            let line = log.lines().find(|line| line.contains(message));
            assert!(
                line.is_some_and(|line| line.contains(&logged)),
                "no `{message}` with {logged}:\n{log}"
            );
        }
        stand_in::assert_has_no_credentials(&log);
    }

    #[tokio::test]
    async fn follows_a_redirect() {
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            requests += 1;
            match requests {
                1 => request.answer("302 Found", "Location: /elsewhere\r\n", ""),
                _ => request.answer("200 OK", "", "demo_up 1\n"),
            }
        });
        let body = scraper(&endpoint).await.scrape().await;
        assert_eq!(body.map_err(|e| e.to_string()), Ok("demo_up 1\n".into()));
    }

    /// The series of each scrape are new, but for one.
    #[tokio::test]
    async fn keeps_no_more_labels_than_the_last_scrapes_have() {
        let mut scrapes = 0;
        let endpoint = stand_in::serve(move |mut request| {
            scrapes += 1;
            let series = (0..10).map(|n| format!("demo{{path=\"/{scrapes}/{n}\"}} 1\n"));
            request.answer(
                "200 OK",
                "",
                &("demo_up 1\n".to_string() + &series.collect::<String>()),
            );
        });
        let mut scraper = scraper(&endpoint).await;
        let mut labels: Vec<Arc<Labels>> = Vec::new();
        for _ in 0..20 {
            let metrics = scraper.collect().await.unwrap();
            let up = metrics.iter().find(|m| &*m.name == "demo_up");
            labels.push(up.unwrap().labels.clone());
        }
        let kept = scraper.cache.len();
        assert!(kept <= 11 * 3, "{kept} label sets");
        assert!(
            labels.iter().all(|each| Arc::ptr_eq(each, &labels[0])),
            "a series that stays doesn't share its labels"
        );
    }

    /// The endpoint closes the connection before its answer, and then in the
    /// middle of the body.
    #[tokio::test]
    async fn says_why_a_scrape_fails() {
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            requests += 1;
            if requests == 2 {
                request.write("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\ndemo_up 1\n");
            }
        });
        let scraper = scraper(&endpoint).await;
        for reason in [
            "connection closed before message completed",
            "end of file before message length reached",
        ] {
            let error = scraper.scrape().await.unwrap_err().to_string();
            assert!(error.contains(reason), "no `{reason}` in: {error}");
        }
    }

    /// A login page with status 200 is no metrics, and the log doesn't show
    /// what it says.
    #[test]
    fn fails_when_the_answer_holds_no_metrics() {
        let page = "<!DOCTYPE html>\n<html>\n<body>\nPlease sign in\n</body>\n</html>\n";
        let mut answers = [page, "demo_up 1\n"].into_iter();
        let endpoint = stand_in::serve(move |mut request| {
            request.answer("200 OK", "", answers.next().unwrap());
        });
        let log = logged_by(async {
            let mut scraper = scraper(&endpoint).await;
            for (up, samples) in [(0.0, 0.0), (1.0, 1.0)] {
                let metrics = scraper.collect().await.unwrap();
                let value = |name| metrics.iter().find(|m| &*m.name == name).unwrap().value;
                assert_eq!(value("up"), up);
                assert_eq!(value("scrape_samples_scraped"), samples);
            }
        });
        let reason = "the answer holds no metrics in the Prometheus text format";
        let down = log.lines().find(|line| line.contains("scrape target down"));
        assert!(
            down.is_some_and(|line| line.contains(reason)),
            "no `{reason}` in:\n{log}"
        );
        assert!(!log.contains("sign in"), "the page is in the log:\n{log}");
    }

    #[tokio::test]
    async fn takes_an_answer_without_samples_unless_it_is_something_else() {
        for (body, taken) in [
            ("", true),
            (" \n\t\n", true),
            ("# nothing here yet\n\n# EOF\n", true),
            ("# TYPE demo_requests_total counter\n", true),
            ("# HELP demo_requests_total Requests.\n", true),
            ("# TYPE demo_requests_total counter\nnot a sample\n", true),
            ("# HELP demo_requests_total Requests.\nnot a sample\n", true),
            ("job:demo:rate5m 1\n", true),
            ("# a comment\n<html></html>\n", false),
            ("{\"status\": \"ok\"}\n", false),
            ("Not Found", false),
        ] {
            let mut scraper = scraper("http://127.0.0.1/metrics").await;
            let metrics = scraper.parse(body);
            assert_eq!(metrics.is_ok(), taken, "{body:?} gives {metrics:?}");
            assert_eq!(metrics.unwrap_or_default().len(), 0, "metrics of {body:?}");
        }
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
            let metrics = parse(&body).await;
            assert_eq!(metrics.len(), 1, "samples of {body}");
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
            let metrics = parse(&format!("{sample}\n_demo_2xx 2\n")).await;
            assert_eq!(
                series(&metrics),
                ["_demo_2xx{} Counter 2"],
                "beside {sample}"
            );
        }
    }

    #[tokio::test]
    async fn gives_a_sample_the_type_of_its_metric() {
        let metrics = parse(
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
    }

    #[tokio::test]
    async fn keeps_the_time_of_a_sample_or_gives_it_that_of_the_scrape() {
        let before = SystemTime::now();
        let metrics = parse("demo_timed 1 1700000000123\ndemo 2\n").await;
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

    #[tokio::test]
    async fn gives_a_counter_for_each_bucket_of_a_histogram() {
        let metrics = parse(
            "# TYPE demo_seconds histogram\n\
             demo_seconds_bucket{path=\"/items/{id}\",le=\"0.5\"} 1\n\
             demo_seconds_bucket{path=\"/items/{id}\",le=\"+Inf\"} 2\n\
             demo_seconds_sum{path=\"/items/{id}\"} 3.5\n\
             demo_seconds_count{path=\"/items/{id}\"} 2\n\
             demo_seconds_bucket{path=\"/\",le=\"0.5\"} 4\n\
             demo_seconds_bucket{path=\"/\",le=\"+Inf\"} 5\n\
             demo_seconds_sum{path=\"/\"} 6.5\n\
             demo_seconds_count{path=\"/\"} 5\n",
        )
        .await;
        assert_eq!(
            series(&metrics),
            [
                r#"demo_seconds_bucket{"le": "+Inf", "path": "/"} Counter 5"#,
                r#"demo_seconds_bucket{"le": "+Inf", "path": "/items/{id}"} Counter 2"#,
                r#"demo_seconds_bucket{"le": "0.5", "path": "/"} Counter 4"#,
                r#"demo_seconds_bucket{"le": "0.5", "path": "/items/{id}"} Counter 1"#,
                r#"demo_seconds_count{"path": "/"} Counter 5"#,
                r#"demo_seconds_count{"path": "/items/{id}"} Counter 2"#,
                r#"demo_seconds_sum{"path": "/"} Counter 6.5"#,
                r#"demo_seconds_sum{"path": "/items/{id}"} Counter 3.5"#,
            ]
        );
    }

    #[tokio::test]
    async fn gives_a_gauge_for_each_quantile_of_a_summary() {
        let metrics = parse(
            "# TYPE demo_seconds summary\n\
             demo_seconds{method=\"get\",quantile=\"0.5\"} 0.1\n\
             demo_seconds{method=\"get\",quantile=\"0.99\"} 0.2\n\
             demo_seconds_sum{method=\"get\"} 3.5\n\
             demo_seconds_count{method=\"get\"} 7\n\
             demo_seconds{method=\"put\",quantile=\"0.5\"} 0.3\n",
        )
        .await;
        assert_eq!(
            series(&metrics),
            [
                r#"demo_seconds_count{"method": "get"} Counter 7"#,
                r#"demo_seconds_sum{"method": "get"} Counter 3.5"#,
                r#"demo_seconds{"method": "get", "quantile": "0.5"} Gauge 0.1"#,
                r#"demo_seconds{"method": "get", "quantile": "0.99"} Gauge 0.2"#,
                r#"demo_seconds{"method": "put", "quantile": "0.5"} Gauge 0.3"#,
            ]
        );
    }

    #[tokio::test]
    async fn gives_buckets_and_quantiles_the_time_of_their_sample() {
        let metrics = parse(
            "# TYPE demo_seconds histogram\n\
             demo_seconds_bucket{le=\"+Inf\"} 2 1700000000123\n\
             # TYPE demo_bytes summary\n\
             demo_bytes{quantile=\"0.5\"} 3 1700000000123\n",
        )
        .await;
        assert_eq!(metrics.len(), 2);
        for metric in metrics {
            assert_eq!(
                metric.timestamp,
                UNIX_EPOCH + Duration::from_millis(1_700_000_000_123),
                "time of {}",
                metric.name
            );
        }
    }

    #[tokio::test]
    async fn writes_a_bound_without_an_exponent() {
        for (written, text) in [
            ("0.005", "0.005"),
            ("1", "1"),
            ("1.0", "1"),
            ("2.5", "2.5"),
            ("1e+06", "1000000"),
            ("+Inf", "+Inf"),
            ("-Inf", "-Inf"),
            ("NaN", "NaN"),
        ] {
            for (kind, name, label) in [
                ("histogram", "demo_bucket", "le"),
                ("summary", "demo", "quantile"),
            ] {
                let body = format!("# TYPE demo {kind}\n{name}{{{label}=\"{written}\"}} 1\n");
                let metrics = parse(&body).await;
                assert_eq!(metrics.len(), 1, "samples of {body}");
                assert_eq!(metrics[0].labels[label], text, "{label} of {body}");
            }
        }
    }

    #[tokio::test]
    async fn keeps_the_bound_of_a_bucket_or_a_quantile_without_its_type() {
        let metrics = parse(
            "demo_seconds_bucket{le=\"1.0\"} 1\n\
             # TYPE demo_bytes_bucket untyped\n\
             demo_bytes_bucket{le=\"1e+06\"} 2\n\
             demo_seconds{quantile=\"0.50\"} 3\n",
        )
        .await;
        assert_eq!(
            series(&metrics),
            [
                r#"demo_bytes_bucket{"le": "1e+06"} Counter 2"#,
                r#"demo_seconds_bucket{"le": "1.0"} Counter 1"#,
                r#"demo_seconds{"quantile": "0.50"} Counter 3"#,
            ]
        );
    }

    #[tokio::test]
    async fn counts_each_bucket_and_quantile_of_a_scrape() {
        let body = "# TYPE demo_seconds histogram\n\
                    demo_seconds_bucket{le=\"0.5\"} 1\n\
                    demo_seconds_bucket{le=\"1\"} 2\n\
                    demo_seconds_bucket{le=\"+Inf\"} 2\n\
                    demo_seconds_sum 1.5\n\
                    demo_seconds_count 2\n\
                    # TYPE demo_bytes summary\n\
                    demo_bytes{quantile=\"0.5\"} 3\n\
                    demo_bytes{quantile=\"0.9\"} 4\n\
                    demo_bytes_sum 7\n\
                    demo_bytes_count 2\n\
                    demo_up 1\n\
                    job:demo:rate5m 1\n";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/metrics", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let request = BufReader::new(stream.try_clone().unwrap());
            request
                .lines()
                .find(|line| line.as_ref().unwrap().is_empty());
            let length = body.len();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
            )
            .unwrap();
        });
        let metrics = scraper(&url).await.collect().await.unwrap();

        let value = |name: &str| metrics.iter().find(|m| &*m.name == name).unwrap().value;
        assert_eq!(value("up"), 1.0);
        assert_eq!(value("scrape_samples_scraped"), 10.0);
    }
}
