use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_compression::tokio::bufread::GzipEncoder;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use prost::Message;
use reqwest::StatusCode;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::io::{ReaderStream, StreamReader};

use crate::auth;
use crate::config::{Compression, OtlphttpForwarderConfig};
use crate::error::{Error, Result, with_sources};
use crate::forwarder::Forwarder;
use crate::forwarder::stats::ForwarderStats;
use crate::http;
use crate::proto::opentelemetry::proto::{
    collector::metrics::v1::ExportMetricsServiceRequest,
    common::v1::{AnyValue, KeyValue, any_value},
    metrics::v1::{
        AggregationTemporality, Gauge, Metric as OtlpMetric, NumberDataPoint, ResourceMetrics,
        ScopeMetrics, Sum, metric, number_data_point,
    },
    resource::v1::Resource,
};
use crate::signal::{Metric, MetricType};
use crate::tls;

/// Metrics that were submitted together. The buffer shares a batch with the
/// body of the request that carries it, which can outlive the request.
type Batch = Arc<Vec<Metric>>;

struct BufferState {
    batches: VecDeque<Batch>,
    total_metrics: usize,
    /// The metrics of the request that is being sent, which are not in
    /// `batches`.
    in_flight: usize,
    /// The metrics that the full buffer has dropped since it was last known
    /// to have room.
    overflowed: usize,
}

impl BufferState {
    /// The metrics that wait to be sent, with those of a request in flight.
    fn unsent(&self) -> usize {
        self.total_metrics + self.in_flight
    }
}

pub struct OtlphttpForwarder {
    name: String,
    client: reqwest::Client,
    endpoint: String,
    /// `endpoint` as the log has it.
    log_endpoint: String,
    auth_header: Option<String>,
    compression: Compression,
    buffer_max_metrics: usize,
    request_max_metrics: usize,
    backoff_initial: Duration,
    backoff_max: Duration,
    /// OTLP Resource attributes attached to every ResourceMetrics message.
    /// Pre-resolved at construction (any ${instance.name} references are
    /// substituted once) and cloned into each send — proto KeyValue is
    /// a straight protobuf message so cloning is cheap.
    resource_attributes: Arc<Vec<KeyValue>>,
    state: Mutex<BufferState>,
    stats: ForwarderStats,
    notify: Notify,
    shutdown: AtomicBool,
}

impl OtlphttpForwarder {
    /// Builds the forwarder `name`, which tells `stats` how it does.
    pub async fn new(
        name: &str,
        config: &OtlphttpForwarderConfig,
        stats: ForwarderStats,
    ) -> Result<Arc<Self>> {
        let auth_header = auth::resolve_header(&format!("forwarder {name}"), &config.auth).await?;

        let endpoint = config.endpoint.trim_end_matches('/').to_string();
        let endpoint = if endpoint.ends_with("/v1/metrics") {
            endpoint
        } else {
            format!("{endpoint}/v1/metrics")
        };

        let builder = tls::configure(http::client_builder(), &config.tls).await?;
        let client = builder
            .timeout(*config.timeout)
            // A redirect can turn the request into a GET without its body.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                let e = with_sources(&e);
                Error::Forwarder(format!("failed to create HTTP client: {e}"))
            })?;

        // Values are already placeholder-expanded at config load time.
        let resource_attributes: Arc<Vec<KeyValue>> = Arc::new(
            config
                .resource_attributes
                .iter()
                .map(|(k, v)| kv(k, v))
                .collect(),
        );

        Ok(Arc::new(Self {
            name: name.to_string(),
            client,
            log_endpoint: http::url_for_log(&endpoint),
            endpoint,
            auth_header,
            compression: config.compression.clone(),
            buffer_max_metrics: config.buffer_max_metrics,
            request_max_metrics: config.request_max_metrics,
            backoff_initial: *config.backoff_initial,
            backoff_max: *config.backoff_max,
            resource_attributes,
            state: Mutex::new(BufferState {
                batches: VecDeque::new(),
                total_metrics: 0,
                in_flight: 0,
                overflowed: 0,
            }),
            stats,
            notify: Notify::new(),
            shutdown: AtomicBool::new(false),
        }))
    }

    /// Pop batches up to request_max_metrics. First batch is always taken even
    /// if it alone exceeds the cap, to avoid getting stuck. Returns the popped
    /// batches in FIFO order.
    fn pop_for_send(&self) -> Vec<Batch> {
        let mut state = self.state.lock().expect("buffer mutex poisoned");
        let mut popped = Vec::new();
        let mut taken = 0usize;
        while let Some(front) = state.batches.front() {
            let size = front.len();
            if taken > 0 && taken + size > self.request_max_metrics {
                break;
            }
            let batch = state.batches.pop_front().unwrap();
            state.total_metrics -= batch.len();
            taken += batch.len();
            popped.push(batch);
            if taken >= self.request_max_metrics {
                break;
            }
        }
        state.in_flight = taken;
        popped
    }

    /// Put popped batches back onto the front of the buffer after a failed
    /// send, which it counts, preserving their original order. Re-enforces the
    /// overall cap.
    fn requeue(&self, popped: Vec<Batch>) {
        self.stats.add_failed_request();
        let mut state = self.state.lock().expect("buffer mutex poisoned");
        state.in_flight = 0;
        for batch in popped.into_iter().rev() {
            state.total_metrics += batch.len();
            state.batches.push_front(batch);
        }
        self.drop_oldest(&mut state);
    }

    /// Drops the oldest batches while the buffer holds more than its limit,
    /// but never the newest one, and logs the first drop since the buffer
    /// had room. Call it after each change that adds metrics.
    fn drop_oldest(&self, state: &mut BufferState) {
        let mut dropped = 0;
        while state.total_metrics > self.buffer_max_metrics && state.batches.len() > 1 {
            let batch = state.batches.pop_front().unwrap();
            state.total_metrics -= batch.len();
            dropped += batch.len();
        }
        if dropped > 0 && state.overflowed == 0 {
            tracing::warn!(
                forwarder = self.name,
                buffer_max_metrics = self.buffer_max_metrics,
                "buffer is full, dropping the oldest metrics"
            );
        }
        state.overflowed += dropped;
        self.stats.add_dropped_metrics(dropped);
        self.stats.set_buffered_metrics(state.unsent());
    }

    /// Ends a request whose metrics don't go back into the buffer. The
    /// buffer has room again once it is half empty: with a receiver that is
    /// only too slow, each request makes some room for a moment.
    fn finish_request(&self) {
        let mut state = self.state.lock().expect("buffer mutex poisoned");
        state.in_flight = 0;
        self.stats.set_buffered_metrics(state.unsent());
        if state.total_metrics <= self.buffer_max_metrics / 2 {
            self.end_overflow(&mut state);
        }
    }

    /// Logs how many metrics the full buffer has dropped, if any.
    fn end_overflow(&self, state: &mut BufferState) {
        let dropped = std::mem::take(&mut state.overflowed);
        if dropped > 0 {
            tracing::warn!(
                forwarder = self.name,
                metrics = dropped,
                "buffer stopped dropping metrics"
            );
        }
    }

    /// Sends one request, and gives how many metrics the receiver took of it.
    /// That is none if it refuses the request for good, whose metrics are
    /// then dropped. An error is why the request failed, and its metrics are
    /// back in the buffer.
    async fn drain_and_send(&self) -> std::result::Result<usize, String> {
        let popped = self.pop_for_send();
        if popped.is_empty() {
            return Ok(0);
        }
        let total: usize = popped.iter().map(|b| b.len()).sum();

        // Each batch is one ExportMetricsServiceRequest with one
        // ResourceMetrics entry; protobuf wire format concatenates them, so
        // the receiver sees an N-entry list. A batch is encoded only when
        // reqwest's body sink is ready for more bytes, so a connection that
        // fails wastes no encoding work.
        let resource_attributes = self.resource_attributes.clone();
        let body_stream = stream::iter(popped.clone().into_iter().map(move |batch| {
            let request = build_slice_request(&batch, &resource_attributes);
            Ok::<Bytes, std::io::Error>(Bytes::from(request.encode_to_vec()))
        }));

        let is_gzip = matches!(self.compression, Compression::Gzip);

        let mut req = self
            .client
            .post(&self.endpoint)
            .header("Content-Type", "application/x-protobuf");
        if is_gzip {
            req = req.header("Content-Encoding", "gzip");
        }
        if let Some(auth) = &self.auth_header {
            req = req.header("Authorization", auth);
        }

        // Wrap the stream in a gzip adapter if compression is enabled. The
        // adapter chain is entirely lazy: StreamReader pulls from the body
        // stream on demand, GzipEncoder compresses incrementally with
        // dictionary state preserved across chunks, ReaderStream hands
        // compressed bytes back to reqwest as they're produced.
        let req = if is_gzip {
            let reader = StreamReader::new(body_stream);
            let gzipped = GzipEncoder::new(reader);
            req.body(reqwest::Body::wrap_stream(ReaderStream::new(gzipped)))
        } else {
            req.body(reqwest::Body::wrap_stream(body_stream))
        };

        // The connection can hold the body, and the batches in it, after this:
        // when the receiver answers or stops reading before the body's end.
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                self.finish_request();
                tracing::debug!(forwarder = self.name, metrics = total, "forwarded metrics");
                Ok(total)
            }
            Ok(resp) => {
                let answer = http::ErrorAnswer::read(resp).await;
                if refuses_for_good(answer.status) {
                    tracing::error!(
                        forwarder = self.name,
                        error = %answer,
                        metrics = total,
                        "receiver refused metrics, dropping them"
                    );
                    self.stats.add_failed_request();
                    self.stats.add_dropped_metrics(total);
                    self.finish_request();
                    return Ok(0);
                }
                self.requeue(popped);
                Err(answer.to_string())
            }
            Err(e) => {
                self.requeue(popped);
                let error = with_sources(&e.without_url());
                Err(format!("POST {}: {error}", self.log_endpoint))
            }
        }
    }
}

/// Logs the metrics that are lost when a forwarder ends, as it is dropped.
/// So it also does where the forwarder doesn't get to its end, because a
/// receiver that never answers takes longer than ferrometer's stop.
struct End<'a> {
    forwarder: &'a OtlphttpForwarder,
    /// Why the last request failed, if it did.
    error: Option<String>,
}

impl Drop for End<'_> {
    fn drop(&mut self) {
        let Ok(mut state) = self.forwarder.state.lock() else {
            return;
        };
        self.forwarder.end_overflow(&mut state);
        let lost = state.unsent();
        if lost > 0 {
            tracing::warn!(
                forwarder = self.forwarder.name,
                error = self.error.as_deref().map(tracing::field::display),
                metrics = lost,
                "metrics not sent before the stop are lost"
            );
        }
    }
}

#[async_trait]
impl Forwarder for OtlphttpForwarder {
    fn name(&self) -> &str {
        &self.name
    }

    fn submit(&self, metrics: Vec<Metric>) {
        if metrics.is_empty() {
            return;
        }
        {
            let mut state = self.state.lock().expect("buffer mutex poisoned");
            state.total_metrics += metrics.len();
            state.batches.push_back(Arc::new(metrics));
            self.drop_oldest(&mut state);
        }
        self.notify.notify_one();
    }

    async fn run(&self) -> Result<()> {
        let mut end = End {
            forwarder: self,
            error: None,
        };
        let mut backoff = Duration::ZERO;
        let mut backoff_until: Option<Instant> = None;

        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                end.error = self.drain_and_send().await.err();
                return Ok(());
            }

            let has_data = !self
                .state
                .lock()
                .expect("buffer mutex poisoned")
                .batches
                .is_empty();
            if !has_data {
                self.notify.notified().await;
                continue;
            }

            if let Some(deadline) = backoff_until {
                let now = Instant::now();
                if let Some(wait) = deadline.checked_duration_since(now) {
                    tokio::select! {
                        _ = tokio::time::sleep(wait) => {}
                        _ = self.notify.notified() => {
                            continue;
                        }
                    }
                }
            }

            match self.drain_and_send().await {
                Ok(_) => {
                    backoff = Duration::ZERO;
                    backoff_until = None;
                }
                Err(e) => {
                    backoff = if backoff.is_zero() {
                        self.backoff_initial
                    } else {
                        (backoff * 2).min(self.backoff_max)
                    };
                    backoff_until = Some(Instant::now() + backoff);
                    tracing::warn!(
                        forwarder = self.name,
                        error = %e,
                        backoff_ms = backoff.as_millis() as u64,
                        "forward failed"
                    );
                }
            }
        }
    }

    fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
        self.notify.notify_one();
    }
}

/// Whether an answer with `status` refuses the metrics of the request
/// themselves, so that the receiver would never take them.
fn refuses_for_good(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::PAYLOAD_TOO_LARGE | StatusCode::UNPROCESSABLE_ENTITY
    )
}

fn build_slice_request(
    slice: &[Metric],
    resource_attributes: &[KeyValue],
) -> ExportMetricsServiceRequest {
    // Key by &str borrowed from the Arc<str>; the Arc stays alive through
    // the &Metric references stored in each Vec.
    let mut by_name: BTreeMap<&str, Vec<&Metric>> = BTreeMap::new();
    for m in slice {
        by_name.entry(m.name.as_ref()).or_default().push(m);
    }

    let mut otlp_metrics = Vec::with_capacity(by_name.len());
    for (name, group) in by_name {
        let metric_type = &group[0].metric_type;
        let data_points: Vec<NumberDataPoint> = group
            .iter()
            .map(|m| NumberDataPoint {
                attributes: labels_to_attributes(&m.labels),
                time_unix_nano: system_time_to_nanos(m.timestamp),
                value: Some(number_data_point::Value::AsDouble(m.value)),
                ..Default::default()
            })
            .collect();

        let data = match metric_type {
            MetricType::Gauge => metric::Data::Gauge(Gauge { data_points }),
            MetricType::Counter => metric::Data::Sum(Sum {
                data_points,
                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                is_monotonic: true,
            }),
        };

        otlp_metrics.push(OtlpMetric {
            name: name.to_string(),
            data: Some(data),
            ..Default::default()
        });
    }

    // Per-metric labels flow through as datapoint attributes. The Resource
    // carries only what the user explicitly configured via
    // resource-attributes (typically service.name / service.instance.id
    // for OTel semantic-convention compatibility).
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: resource_attributes.to_vec(),
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: otlp_metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        key_strindex: 0,
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_string())),
        }),
    }
}

fn labels_to_attributes(labels: &BTreeMap<String, String>) -> Vec<KeyValue> {
    labels.iter().map(|(k, v)| kv(k, v)).collect()
}

fn system_time_to_nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use async_compression::tokio::bufread::GzipDecoder;
    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::journal_log::logged_by;
    use crate::signal::Labels;
    use crate::stand_in;

    /// Longer than any step of a test takes.
    const DEADLINE: Duration = Duration::from_secs(60);

    async fn forwarder(endpoint: &str, settings: &str) -> Arc<OtlphttpForwarder> {
        let config = format!("endpoint = \"{endpoint}\"\n{settings}");
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        OtlphttpForwarder::new(
            "local",
            &toml::from_str(&config).unwrap(),
            ForwarderStats::default(),
        )
        .await
        .unwrap()
    }

    /// Batches that take `bytes` in a request, also when it is compressed.
    fn batches(bytes: usize) -> Vec<Vec<Metric>> {
        const LETTERS: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        const LABEL: usize = 40_000;
        let mut random = 1u64;
        let mut letter = || {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            char::from(LETTERS[(random % 64) as usize])
        };
        // A letter has 6 bits of what a byte can hold.
        let metrics: Vec<Metric> = (0..bytes * 8 / 6 / LABEL + 2)
            .map(|index| Metric {
                name: format!("demo_{index}").into(),
                labels: Arc::new(Labels::from([(
                    "text".to_string(),
                    (0..LABEL).map(|_| letter()).collect(),
                )])),
                value: index as f64,
                timestamp: UNIX_EPOCH + Duration::from_secs(1_700_000_000),
                metric_type: MetricType::Gauge,
            })
            .collect();
        let (first, second) = metrics.split_at(metrics.len() / 2);
        vec![first.to_vec(), second.to_vec()]
    }

    /// `count` metrics that are collected together, each of the name `name`.
    fn metrics(name: &str, count: usize) -> Vec<Metric> {
        let metric = Metric {
            name: name.into(),
            labels: Arc::new(Labels::new()),
            value: 1.0,
            timestamp: UNIX_EPOCH,
            metric_type: MetricType::Gauge,
        };
        vec![metric; count]
    }

    /// The names of the metrics in `body`, a request without compression,
    /// each with the number of its metrics.
    fn names(body: &[u8]) -> Vec<(String, usize)> {
        let request = ExportMetricsServiceRequest::decode(body).unwrap();
        let resources = request.resource_metrics.into_iter();
        resources
            .flat_map(|resource| resource.scope_metrics)
            .flat_map(|scope| scope.metrics)
            .map(|metric| match metric.data {
                Some(metric::Data::Gauge(gauge)) => (metric.name, gauge.data_points.len()),
                _ => panic!("{} isn't a gauge", metric.name),
            })
            .collect()
    }

    /// A receiver that answers its requests with `answers`, one after
    /// another, and then with 200, and gives the `names` of each request.
    fn receiver(
        answers: &'static [&'static str],
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<Vec<(String, usize)>>,
    ) {
        let (requests, received) = tokio::sync::mpsc::unbounded_channel();
        let mut answers = answers.iter();
        let endpoint = stand_in::serve(move |mut request| {
            let names = names(&request.body().unwrap());
            request.answer(answers.next().unwrap_or(&"200 OK"), "", "not today");
            let _ = requests.send(names);
        });
        (endpoint, received)
    }

    /// Asserts that the lines of `log` that contain `message` are as many as
    /// `expected` and that each ends with its part of it.
    fn assert_logs(log: &str, message: &str, expected: &[&str]) {
        let lines: Vec<&str> = log.lines().filter(|line| line.contains(message)).collect();
        assert!(
            lines.len() == expected.len()
                && lines
                    .iter()
                    .zip(expected)
                    .all(|(line, end)| line.ends_with(end)),
            "not `{message}` with {expected:?}:\n{log}"
        );
    }

    /// The backoff is longer than the test: the second batch arrives only if
    /// there is none after the refusal, nor one left of the failure before.
    #[test]
    fn drops_a_request_that_the_receiver_refuses_for_good() {
        for (answers, refusal) in [
            (&["400 Bad Request"] as &[&str], "HTTP 400 Bad Request"),
            (&["413 Payload Too Large"], "HTTP 413 Payload Too Large"),
            (
                &["422 Unprocessable Entity"],
                "HTTP 422 Unprocessable Entity",
            ),
        ] {
            let (endpoint, mut received) = receiver(answers);
            let mut requests = Vec::new();
            let log = logged_by(async {
                let forwarder = forwarder(
                    &endpoint,
                    "compression = \"none\"\nrequest-max-metrics = 3\n\
                     backoff-initial = \"1h\"\nbackoff-max = \"1h\"",
                )
                .await;
                forwarder.submit(metrics("refused", 3));
                forwarder.submit(metrics("next", 2));
                tokio::select! {
                    _ = forwarder.run() => panic!("the forwarder ended"),
                    _ = async {
                        while requests.len() < 2 {
                            let request = tokio::time::timeout(DEADLINE, received.recv()).await;
                            requests.push(request.expect("the next batch never arrives").unwrap());
                        }
                    } => {}
                }
            });
            assert_eq!(
                requests,
                [[("refused".into(), 3)], [("next".into(), 2)]],
                "{refusal}"
            );
            assert_logs(
                &log,
                "<3>ferrometer::forwarder::otlphttp: receiver refused metrics, dropping them",
                &[&format!(
                    "forwarder=\"local\" error={refusal}: not today metrics=3"
                )],
            );
            assert_logs(&log, "forward failed", &[]);
        }
    }

    #[test]
    fn starts_the_backoff_again_after_a_refused_request() {
        let (endpoint, mut received) = receiver(&[
            "503 Service Unavailable",
            "503 Service Unavailable",
            "400 Bad Request",
            "503 Service Unavailable",
        ]);
        let log = logged_by(async {
            let mut forwarder =
                forwarder(&endpoint, "compression = \"none\"\nrequest-max-metrics = 1").await;
            Arc::get_mut(&mut forwarder).unwrap().backoff_initial = Duration::from_millis(10);
            forwarder.submit(metrics("refused", 1));
            forwarder.submit(metrics("next", 1));
            tokio::select! {
                _ = forwarder.run() => panic!("the forwarder ended"),
                _ = async {
                    for _ in 0..5 {
                        let request = tokio::time::timeout(DEADLINE, received.recv()).await;
                        request.expect("the next batch never arrives").unwrap();
                    }
                } => {}
            }
        });
        assert_logs(
            &log,
            "forward failed",
            &["backoff_ms=10", "backoff_ms=20", "backoff_ms=10"],
        );
    }

    #[tokio::test]
    async fn sends_again_after_every_other_answer() {
        let answers = &[
            "401 Unauthorized",
            "403 Forbidden",
            "404 Not Found",
            "429 Too Many Requests",
            "500 Internal Server Error",
            "503 Service Unavailable",
        ];
        let (endpoint, _received) = receiver(answers);
        let forwarder = forwarder(&endpoint, "compression = \"none\"").await;
        forwarder.submit(metrics("kept", 3));
        for answer in answers {
            assert_eq!(
                forwarder.drain_and_send().await,
                Err(format!("HTTP {answer}: not today"))
            );
            assert_eq!(forwarder.state.lock().unwrap().total_metrics, 3, "{answer}");
        }
        assert_eq!(forwarder.drain_and_send().await, Ok(3));
    }

    /// The sizes of the batches in the buffer, oldest first.
    fn buffered(forwarder: &OtlphttpForwarder) -> Vec<usize> {
        let state = forwarder.state.lock().unwrap();
        let sizes: Vec<usize> = state.batches.iter().map(|batch| batch.len()).collect();
        assert_eq!(state.total_metrics, sizes.iter().sum::<usize>());
        sizes
    }

    /// The buffered and the dropped metrics and the failed requests that the
    /// forwarder tells.
    fn told(forwarder: &OtlphttpForwarder) -> [u64; 3] {
        let stats = &forwarder.stats;
        [
            stats.buffered_metrics(),
            stats.dropped_metrics(),
            stats.failed_requests(),
        ]
    }

    #[tokio::test]
    async fn tells_what_waits_what_is_lost_and_what_failed() {
        let (endpoint, _received) = receiver(&["503 Service Unavailable", "400 Bad Request"]);
        let forwarder = forwarder(
            &endpoint,
            "compression = \"none\"\nbuffer-max-metrics = 10\nrequest-max-metrics = 4",
        )
        .await;
        assert_eq!(told(&forwarder), [0, 0, 0]);
        forwarder.submit(metrics("dropped", 3));
        forwarder.submit(metrics("refused", 4));
        assert_eq!(told(&forwarder), [7, 0, 0]);
        forwarder.submit(metrics("taken", 5));
        assert_eq!(told(&forwarder), [9, 3, 0]);

        forwarder.drain_and_send().await.unwrap_err();
        assert_eq!(told(&forwarder), [9, 3, 1]);
        assert_eq!(forwarder.drain_and_send().await, Ok(0));
        assert_eq!(told(&forwarder), [5, 7, 2], "after a refusal");

        let popped = forwarder.pop_for_send();
        forwarder.submit(metrics("meanwhile", 6));
        assert_eq!(told(&forwarder), [11, 7, 2], "with a request in flight");
        forwarder.requeue(popped);
        assert_eq!(told(&forwarder), [6, 12, 3]);
        assert_eq!(forwarder.drain_and_send().await, Ok(6));
        assert_eq!(told(&forwarder), [0, 12, 3]);
    }

    /// The receiver doesn't listen, so there is no answer.
    #[tokio::test]
    async fn tells_of_a_request_that_gets_no_answer() {
        let (endpoint, _held) = stand_in::refuse();
        let forwarder = forwarder(&endpoint, "").await;
        forwarder.submit(metrics("kept", 1));
        forwarder.drain_and_send().await.unwrap_err();
        assert_eq!(told(&forwarder), [1, 0, 1]);
    }

    const BEGINS: &str = "<4>ferrometer::forwarder::otlphttp: buffer is full";
    const ENDS: &str = "<4>ferrometer::forwarder::otlphttp: buffer stopped dropping metrics";
    const LOST: &str =
        "<4>ferrometer::forwarder::otlphttp: metrics not sent before the stop are lost";

    /// Each of two outages drops metrics at a collection and at a request
    /// that fails.
    #[test]
    fn logs_once_when_the_buffer_overflows_and_once_when_it_has_room() {
        let (endpoint, _received) = receiver(&[
            "503 Service Unavailable",
            "503 Service Unavailable",
            "200 OK",
            "200 OK",
            "503 Service Unavailable",
            "400 Bad Request",
        ]);
        let log = logged_by(async {
            let forwarder = forwarder(
                &endpoint,
                "compression = \"none\"\nbuffer-max-metrics = 10\nrequest-max-metrics = 4",
            )
            .await;
            for size in 1..=5 {
                forwarder.submit(metrics("outage", size));
            }
            assert_eq!(buffered(&forwarder), [4, 5]);
            forwarder.drain_and_send().await.unwrap_err();
            forwarder.submit(metrics("outage", 2));
            assert_eq!(buffered(&forwarder), [5, 2]);

            let popped = forwarder.pop_for_send();
            forwarder.submit(metrics("outage", 6));
            assert_eq!(buffered(&forwarder), [2, 6]);
            forwarder.requeue(popped);
            assert_eq!(buffered(&forwarder), [2, 6]);

            forwarder.drain_and_send().await.unwrap_err();
            assert_eq!(forwarder.drain_and_send().await, Ok(2));
            assert_eq!(buffered(&forwarder), [6], "more than half is in use");
            forwarder.submit(metrics("outage", 5));
            assert_eq!(buffered(&forwarder), [5]);
            assert_eq!(forwarder.drain_and_send().await, Ok(5));

            forwarder.submit(metrics("second", 7));
            forwarder.submit(metrics("second", 8));
            forwarder.drain_and_send().await.unwrap_err();
            assert_eq!(forwarder.drain_and_send().await, Ok(0));
        });
        assert_logs(&log, BEGINS, &["buffer_max_metrics=10"; 2]);
        // 1 + 2 + 3 at first, then 4, 5 and 6.
        assert_logs(&log, ENDS, &["metrics=21", "metrics=7"]);
    }

    #[test]
    fn keeps_the_newest_batch_when_it_is_larger_than_the_buffer() {
        let (endpoint, mut received) = receiver(&["503 Service Unavailable"]);
        let log = logged_by(async {
            let forwarder = forwarder(
                &endpoint,
                "compression = \"none\"\nbuffer-max-metrics = 10\nrequest-max-metrics = 5",
            )
            .await;
            forwarder.submit(metrics("large", 11));
            forwarder.drain_and_send().await.unwrap_err();
            received.recv().await.unwrap();
            assert_eq!(buffered(&forwarder), [11]);
            assert_eq!(forwarder.drain_and_send().await, Ok(11));
            assert_eq!(received.recv().await.unwrap(), [("large".into(), 11)]);
        });
        assert_logs(&log, BEGINS, &[]);

        let log = logged_by(async {
            let forwarder = forwarder(&endpoint, "buffer-max-metrics = 10").await;
            forwarder.submit(metrics("small", 1));
            forwarder.submit(metrics("large", 11));
            assert_eq!(buffered(&forwarder), [11]);
            let popped = forwarder.pop_for_send();
            forwarder.submit(metrics("larger", 12));
            forwarder.requeue(popped);
            assert_eq!(buffered(&forwarder), [12]);
            forwarder.submit(metrics("small", 1));
            assert_eq!(buffered(&forwarder), [1]);
        });
        assert_logs(&log, BEGINS, &["buffer_max_metrics=10"]);
    }

    #[test]
    fn logs_what_a_stop_loses() {
        for (answers, lines, overflow) in [
            (&["200 OK"] as &[&str], &["local\" metrics=6"] as &[&str], 0),
            (
                &["503 Service Unavailable"],
                &["local\" error=HTTP 503 Service Unavailable: not today metrics=10"],
                0,
            ),
            (&["422 Unprocessable Entity"], &["local\" metrics=6"], 0),
            (&["200 OK"], &["local\" metrics=6"], 3),
        ] {
            let (endpoint, _received) = receiver(answers);
            let log = logged_by(async {
                let forwarder = forwarder(
                    &endpoint,
                    "compression = \"none\"\nbuffer-max-metrics = 10\nrequest-max-metrics = 4",
                )
                .await;
                if overflow > 0 {
                    forwarder.submit(metrics("dropped", overflow));
                }
                forwarder.submit(metrics("last request", 4));
                forwarder.submit(metrics("left", 6));
                forwarder.shutdown();
                forwarder.run().await.unwrap();
            });
            assert_logs(&log, LOST, lines);
            let dropped = format!("metrics={overflow}");
            let dropped: &[&str] = if overflow > 0 { &[&dropped] } else { &[] };
            assert_logs(&log, ENDS, dropped);
        }

        let (endpoint, _received) = receiver(&[]);
        let log = logged_by(async {
            let forwarder = forwarder(&endpoint, "compression = \"none\"").await;
            forwarder.submit(metrics("last request", 4));
            forwarder.shutdown();
            forwarder.run().await.unwrap();
        });
        assert_logs(&log, LOST, &[]);
    }

    /// The receiver holds the first request, and ferrometer doesn't wait for
    /// it at a stop.
    #[test]
    fn logs_what_is_lost_with_a_request_that_gets_no_answer() {
        let (taken, mut received) = tokio::sync::mpsc::unbounded_channel();
        let endpoint = stand_in::serve(move |request| {
            let _ = taken.send(request);
        });
        let log = logged_by(async {
            let forwarder = forwarder(&endpoint, "request-max-metrics = 4").await;
            forwarder.submit(metrics("in flight", 4));
            forwarder.submit(metrics("left", 6));
            tokio::select! {
                _ = forwarder.run() => panic!("the forwarder ended"),
                request = tokio::time::timeout(DEADLINE, received.recv()) => {
                    request.expect("nothing is sent").unwrap();
                }
            }
        });
        assert_logs(&log, LOST, &["metrics=10"]);
    }

    /// Asserts that the forwarder logs a failure with `error`, and sends the
    /// same metrics again, after a request whose body the receiver never
    /// reads: it `answers` right after the head, or not at all. The body is
    /// larger than the buffers of the sockets, so the connection holds the
    /// rest of it when the request ends.
    fn assert_sends_an_unread_request_again(answers: bool, error: &str) {
        let batches = batches(6_000_000);
        let sent: Vec<ResourceMetrics> = batches
            .iter()
            .flat_map(|batch| build_slice_request(batch, &[]).resource_metrics)
            .collect();
        for compression in ["gzip", "none"] {
            let (bodies, mut received) = tokio::sync::mpsc::unbounded_channel();
            let mut unread = Vec::new();
            let endpoint = stand_in::serve(move |mut request| {
                if unread.is_empty() {
                    if answers {
                        request.answer("503 Service Unavailable", "", "");
                    }
                    unread.push(request);
                } else if let Some(body) = request.body() {
                    request.answer("200 OK", "", "");
                    let _ = bodies.send(body);
                }
            });
            let mut body = Vec::new();
            let log = logged_by(async {
                let settings = format!(
                    "compression = \"{compression}\"\ntimeout = \"{}\"\n\
                         backoff-initial = \"0s\"",
                    if answers { "60s" } else { "2s" }
                );
                let forwarder = forwarder(&endpoint, &settings).await;
                for batch in &batches {
                    forwarder.submit(batch.clone());
                }
                tokio::select! {
                    _ = forwarder.run() => panic!("the forwarder ended"),
                    received = tokio::time::timeout(DEADLINE, received.recv()) => {
                        body = received.expect("nothing is sent again").unwrap();
                    }
                }
                if compression == "gzip" {
                    let mut plain = Vec::new();
                    let mut decoder = GzipDecoder::new(&body[..]);
                    decoder.read_to_end(&mut plain).await.unwrap();
                    body = plain;
                }
            });

            let failed = log.lines().find(|line| line.contains("forward failed"));
            assert!(
                failed.is_some_and(|line| line.contains(error)),
                "{compression}: no failure with `{error}`:\n{log}"
            );
            let request = ExportMetricsServiceRequest::decode(&body[..]).unwrap();
            assert!(
                request.resource_metrics == sent,
                "{compression}: other metrics were sent again"
            );
        }
    }

    #[test]
    fn sends_again_after_an_answer_that_comes_before_the_end_of_the_body() {
        assert_sends_an_unread_request_again(true, "HTTP 503 Service Unavailable");
    }

    #[test]
    fn sends_again_after_a_receiver_that_stops_reading() {
        assert_sends_an_unread_request_again(false, "error sending request");
    }

    /// A client that follows a 302 sends a GET, which gets a 200 here.
    #[tokio::test]
    async fn keeps_a_batch_that_the_receiver_redirects() {
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            requests += 1;
            request.body();
            match requests {
                1 => request.answer("302 Found", "Location: /elsewhere\r\n", ""),
                _ => request.answer("200 OK", "", ""),
            }
        });
        let forwarder = forwarder(&endpoint, "").await;
        forwarder.submit(batches(1).remove(0));

        let error = forwarder.drain_and_send().await.unwrap_err();
        let location = format!("{endpoint}/elsewhere");
        assert_eq!(error, format!("HTTP 302 Found (Location: {location})"));
        assert_eq!(forwarder.state.lock().unwrap().total_metrics, 1);

        assert_eq!(forwarder.drain_and_send().await, Ok(1));
    }

    /// The rest of the page never comes.
    #[tokio::test]
    async fn fails_with_the_status_and_the_start_of_a_page_on_one_line() {
        let mut unfinished = Vec::new();
        let endpoint = stand_in::serve(move |mut request| {
            request.body();
            let page = "<html>\n<h1>502 Bad Gateway</h1>\n".to_string() + &"x".repeat(10_000);
            request.write(&format!(
                "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 1000000\r\n\r\n{page}"
            ));
            unfinished.push(request);
        });
        let forwarder = forwarder(&endpoint, "timeout = \"60s\"").await;
        forwarder.submit(batches(1).remove(0));
        let error = tokio::time::timeout(Duration::from_secs(10), forwarder.drain_and_send())
            .await
            .expect("it waits for the whole page")
            .unwrap_err();
        assert!(
            error.starts_with("HTTP 502 Bad Gateway: <html> <h1>502 Bad Gateway</h1> xxx"),
            "{error}"
        );
    }

    #[test]
    fn logs_why_a_request_fails() {
        let (endpoint, _held) = stand_in::refuse();
        let log = logged_by(async {
            let forwarder = forwarder(&endpoint, "").await;
            forwarder.submit(batches(1).remove(0));
            let _ = tokio::time::timeout(Duration::from_secs(1), forwarder.run()).await;
        });
        let failed = log.lines().find(|line| line.contains("forward failed"));
        assert!(
            failed.is_some_and(|line| line.contains("Connection refused (os error 111)")),
            "no failure that names the refusal:\n{log}"
        );
    }

    /// The receiver gives no answer to the first of two requests.
    #[test]
    fn logs_the_endpoint_without_its_credentials() {
        let (taken, mut received) = tokio::sync::mpsc::unbounded_channel();
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            request.body();
            requests += 1;
            if requests == 2 {
                request.answer("200 OK", "", "");
                let _ = taken.send(());
            }
        });
        let written = endpoint.replace("http://", "http://pusher:hunter2@") + "?token=s3cr3t";
        let log = logged_by(async {
            let forwarder = forwarder(&written, "backoff-initial = \"0s\"").await;
            forwarder.submit(batches(1).remove(0));
            tokio::select! {
                _ = forwarder.run() => panic!("the forwarder ended"),
                taken = tokio::time::timeout(DEADLINE, received.recv()) => {
                    taken.expect("nothing is sent again").unwrap();
                }
            }
        });

        let logged = format!("error=POST {endpoint}/: error sending request");
        let failed = log.lines().find(|line| line.contains("forward failed"));
        assert!(
            failed.is_some_and(|line| line.contains(&logged)),
            "no failure with `{logged}`:\n{log}"
        );
        stand_in::assert_has_no_credentials(&log);
    }
}
