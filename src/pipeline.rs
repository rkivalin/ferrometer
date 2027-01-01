use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::collector::Collector;
use crate::config::{CollectorConfig, Config, ForwarderConfig};
use crate::error::Result;
use crate::forwarder::Forwarder;
use crate::forwarder::stats::{ForwarderStats, StatsByForwarder};
use crate::lag::ShipperLags;
use crate::shutdown::Shutdown;
use crate::signal::Metric;

/// Hard-coded soft deadline: how long a "ready" batch waits for slower
/// collectors to join before being submitted on its own.
const SOFT_DEADLINE: Duration = Duration::from_secs(1);

/// Per-collector scheduler entry. The scheduler is the single owner of
/// all metric collection; each `Scheduled` tracks its own cadence and any
/// in-flight collect() future.
struct Scheduled {
    name: String,
    collector: Arc<Mutex<Box<dyn Collector>>>,
    interval: Duration,
    max_runtime: Duration,
    next_run: Instant,
    /// Set while a collect() is in flight.
    active: Option<JoinHandle<()>>,
}

/// Result handed from a spawned collector task back to the scheduler loop.
struct CollectionResult {
    name: String,
    started_at: Instant,
    metrics: Option<Vec<Metric>>,
}

/// Metrics pending submission, one entry per finished-but-not-yet-emitted
/// collector.
struct Finished {
    metrics: Vec<Metric>,
    soft_deadline_at: Instant,
}

/// Collects and forwards the metrics until `shutdown` is requested. `lags`
/// are what a collector of ferrometer itself reports of the log shippers.
pub async fn run(config: Config, lags: ShipperLags, shutdown: Shutdown) -> Result<()> {
    let stats: StatsByForwarder = config
        .metrics
        .forwarders
        .keys()
        .map(|name| (name.clone(), ForwarderStats::default()))
        .collect();

    // Build collectors into Scheduled entries.
    let now = Instant::now();
    let mut scheduleds: Vec<Scheduled> = Vec::new();
    for (name, cc) in &config.metrics.collectors {
        let collector = build_collector(name, cc, &lags, &stats).await?;
        let (interval, max_runtime) = collector_schedule_params(cc);
        scheduleds.push(Scheduled {
            name: name.clone(),
            collector: Arc::new(Mutex::new(collector)),
            interval,
            max_runtime,
            next_run: now,
            active: None,
        });
    }

    // Build forwarders.
    let mut forwarders: Vec<Arc<dyn Forwarder>> = Vec::new();
    let mut forwarder_tasks: Vec<JoinHandle<Result<()>>> = Vec::new();
    for (name, forwarder_config) in &config.metrics.forwarders {
        let fwd = build_forwarder(name, forwarder_config, stats[name].clone()).await?;
        let run_fwd = fwd.clone();
        forwarder_tasks.push(tokio::spawn(async move { run_fwd.run().await }));
        forwarders.push(fwd);
    }

    tracing::info!(
        collectors = scheduleds.len(),
        forwarders = forwarders.len(),
        "pipeline started"
    );

    scheduler_loop(scheduleds, &forwarders, shutdown).await?;

    // Signal forwarders to flush and exit, then await their tasks
    for fwd in &forwarders {
        fwd.shutdown();
    }
    for task in forwarder_tasks {
        if let Err(e) = task.await {
            tracing::error!(error = %e, "forwarder task panicked");
        }
    }

    tracing::info!("shutdown complete");
    Ok(())
}

async fn scheduler_loop(
    mut scheduleds: Vec<Scheduled>,
    forwarders: &[Arc<dyn Forwarder>],
    shutdown: Shutdown,
) -> Result<()> {
    let mut shutdown = std::pin::pin!(shutdown.requested());
    let (result_tx, mut result_rx) = mpsc::channel::<CollectionResult>(32);
    let mut finished: Vec<Finished> = Vec::new();

    loop {
        let now = Instant::now();

        // 1. Start any due, idle collectors.
        for s in &mut scheduleds {
            if s.active.is_none() && s.next_run <= now {
                s.next_run = next_run(s.next_run, s.interval, now);
                let name = s.name.clone();
                let collector = s.collector.clone();
                let max_runtime = s.max_runtime;
                let tx = result_tx.clone();
                let started_at = now;
                s.active = Some(tokio::spawn(async move {
                    let collect_fut = async {
                        let mut g = collector.lock().await;
                        g.collect().await
                    };
                    let outcome = tokio::time::timeout(max_runtime, collect_fut).await;
                    let metrics = match outcome {
                        Ok(Ok(m)) => {
                            tracing::debug!(collector = %name, count = m.len(), "collected");
                            Some(m)
                        }
                        Ok(Err(e)) => {
                            tracing::warn!(collector = %name, error = %e, "collect failed");
                            None
                        }
                        Err(_) => {
                            tracing::warn!(
                                collector = %name,
                                max_runtime_ms = max_runtime.as_millis() as u64,
                                "collector exceeded max_runtime, aborted"
                            );
                            None
                        }
                    };
                    let _ = tx
                        .send(CollectionResult {
                            name,
                            started_at,
                            metrics,
                        })
                        .await;
                }));
            }
        }

        // 2. If we already have finished data ready to emit, emit immediately.
        //    Two triggers:
        //      - no active collectors left (all done), or
        //      - earliest soft deadline has elapsed
        let any_active = scheduleds.iter().any(|s| s.active.is_some());
        let earliest_soft = finished.iter().map(|f| f.soft_deadline_at).min();
        let ready_to_emit =
            !finished.is_empty() && (!any_active || earliest_soft.is_some_and(|d| d <= now));

        if ready_to_emit {
            submit_batch(&mut finished, forwarders);
            continue;
        }

        // 3. Decide what to wait for.
        let next_due = scheduleds
            .iter()
            .filter(|s| s.active.is_none())
            .map(|s| s.next_run)
            .min();

        // If nothing is active and there are no finished batches and no
        // upcoming due collectors, we're done (no collectors configured?).
        if !any_active && finished.is_empty() && next_due.is_none() {
            return Ok(());
        }

        tokio::select! {
            biased;
            _ = &mut shutdown => {
                // Abort in-flight collectors.
                for s in &mut scheduleds {
                    if let Some(h) = s.active.take() { h.abort(); }
                }
                // Emit whatever we have.
                if !finished.is_empty() {
                    submit_batch(&mut finished, forwarders);
                }
                return Ok(());
            }
            r = result_rx.recv() => {
                if let Some(res) = r {
                    handle_result(res, &mut scheduleds, &mut finished);
                }
            }
            _ = async { tokio::time::sleep_until(earliest_soft.unwrap()).await },
                if earliest_soft.is_some() => {}
            _ = async { tokio::time::sleep_until(next_due.unwrap()).await },
                if next_due.is_some() => {}
        }
    }
}

/// The first of the times that follow `due` in steps of `interval` that is
/// after `now`, or `now` itself if `interval` is zero.
fn next_run(due: Instant, interval: Duration, now: Instant) -> Instant {
    let late = now.saturating_duration_since(due).as_nanos();
    let Some(into_interval) = late.checked_rem(interval.as_nanos()) else {
        return now;
    };
    now + (interval - Duration::from_nanos(into_interval as u64))
}

fn handle_result(
    res: CollectionResult,
    scheduleds: &mut [Scheduled],
    finished: &mut Vec<Finished>,
) {
    if let Some(s) = scheduleds.iter_mut().find(|s| s.name == res.name) {
        s.active = None;
    }
    if let Some(metrics) = res.metrics
        && !metrics.is_empty()
    {
        finished.push(Finished {
            metrics,
            soft_deadline_at: res.started_at + SOFT_DEADLINE,
        });
    }
}

fn submit_batch(finished: &mut Vec<Finished>, forwarders: &[Arc<dyn Forwarder>]) {
    let batch: Vec<Metric> = finished.drain(..).flat_map(|f| f.metrics).collect();
    if batch.is_empty() {
        return;
    }
    tracing::debug!(count = batch.len(), "emitting batch");
    for fwd in forwarders {
        fwd.submit(batch.clone());
    }
}

fn collector_schedule_params(cc: &CollectorConfig) -> (Duration, Duration) {
    match cc {
        CollectorConfig::Unix(c) => (*c.interval, *c.max_runtime),
        CollectorConfig::Prometheus(c) => (*c.interval, *c.max_runtime),
        CollectorConfig::Internal(c) => (*c.interval, *c.max_runtime),
    }
}

async fn build_collector(
    name: &str,
    config: &CollectorConfig,
    lags: &ShipperLags,
    stats: &StatsByForwarder,
) -> Result<Box<dyn Collector>> {
    match config {
        #[cfg(feature = "collector-unix")]
        CollectorConfig::Unix(c) => Ok(Box::new(crate::collector::unix::UnixCollector::new(
            name, c,
        )?)),
        #[cfg(not(feature = "collector-unix"))]
        CollectorConfig::Unix(_) => Err(crate::error::Error::Config(format!(
            "collector {name}: unix collector not compiled (enable feature 'collector-unix')"
        ))),
        #[cfg(feature = "collector-prometheus")]
        CollectorConfig::Prometheus(c) => Ok(Box::new(
            crate::collector::prometheus::PrometheusScraper::new(name, c).await?,
        )),
        #[cfg(not(feature = "collector-prometheus"))]
        CollectorConfig::Prometheus(_) => Err(crate::error::Error::Config(format!(
            "collector {name}: prometheus scraper not compiled (enable feature 'collector-prometheus')"
        ))),
        CollectorConfig::Internal(c) => Ok(Box::new(
            crate::collector::internal::InternalCollector::new(name, c, lags, stats),
        )),
    }
}

#[cfg_attr(not(feature = "forwarder-otlphttp"), allow(unused_variables))]
async fn build_forwarder(
    name: &str,
    config: &ForwarderConfig,
    stats: ForwarderStats,
) -> Result<Arc<dyn Forwarder>> {
    match config {
        #[cfg(feature = "forwarder-otlphttp")]
        ForwarderConfig::Otlphttp(c) => {
            Ok(crate::forwarder::otlphttp::OtlphttpForwarder::new(name, c, stats).await?)
        }
        #[cfg(not(feature = "forwarder-otlphttp"))]
        ForwarderConfig::Otlphttp(_) => Err(crate::error::Error::Config(format!(
            "forwarder {name}: otlphttp forwarder not compiled (enable feature 'forwarder-otlphttp')"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;

    use super::*;
    use crate::shutdown;

    struct Idle;

    #[async_trait]
    impl Collector for Idle {
        async fn collect(&mut self) -> Result<Vec<Metric>> {
            Ok(Vec::new())
        }

        fn name(&self) -> &str {
            "idle"
        }
    }

    #[test]
    fn next_run_keeps_to_the_steps_of_the_interval_and_skips_those_missed() {
        let due = Instant::now();
        let after = |seconds: f64| due + Duration::from_secs_f64(seconds);
        let interval = Duration::from_secs(15);
        for (now, next) in [
            (0.0, 15.0),
            (0.5, 15.0),
            (14.5, 15.0),
            (15.0, 30.0),
            (50.0, 60.0),
        ] {
            assert_eq!(
                next_run(due, interval, after(now)),
                after(next),
                "{now}s late"
            );
        }
        assert_eq!(next_run(due, Duration::ZERO, after(1.0)), after(1.0));
    }

    /// The runtime has one thread, so a scheduler that never waits keeps
    /// the request to stop from being made at all.
    #[test]
    fn a_collector_without_an_interval_leaves_room_for_the_request_to_stop() {
        shutdown::assert_leaves_room_to_stop(|shutdown| async move {
            let idle = Scheduled {
                name: "idle".into(),
                collector: Arc::new(Mutex::new(Box::new(Idle))),
                interval: Duration::ZERO,
                max_runtime: Duration::from_secs(1),
                next_run: Instant::now(),
                active: None,
            };
            scheduler_loop(vec![idle], &[], shutdown).await
        });
    }

    /// The receiver refuses the first request for good, which has the three
    /// metrics of the first collection, and takes the second one.
    #[cfg(feature = "forwarder-otlphttp")]
    #[tokio::test]
    async fn reports_what_a_forwarder_drops() {
        use crate::proto::opentelemetry::proto::{
            collector::metrics::v1::ExportMetricsServiceRequest,
            metrics::v1::{metric::Data, number_data_point::Value},
        };
        use crate::stand_in;
        use prost::Message;

        let (bodies, mut received) = mpsc::unbounded_channel();
        let mut answers = ["400 Bad Request"].into_iter();
        let endpoint = stand_in::serve(move |mut request| {
            let body = request.body().unwrap();
            request.answer(answers.next().unwrap_or("200 OK"), "", "");
            let _ = bodies.send(body);
        });
        let config = format!(
            r#"
            [instance]
            name = "test"

            [metrics.collectors.self]
            type = "internal"
            interval = "1s"

            [metrics.forwarders.main]
            type = "otlphttp"
            endpoint = "{endpoint}"
            compression = "none"
            "#
        );
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let (_trigger, shutdown) = shutdown::channel();
        let run = run(
            toml::from_str(&config).unwrap(),
            ShipperLags::new(),
            shutdown,
        );
        let mut reported = async || -> Vec<(String, f64)> {
            let body = tokio::time::timeout(Duration::from_secs(60), received.recv()).await;
            let body = body.expect("no request arrives").unwrap();
            let request = ExportMetricsServiceRequest::decode(&body[..]).unwrap();
            let metrics = &request.resource_metrics[0].scope_metrics[0].metrics;
            metrics
                .iter()
                .map(|metric| {
                    let points = match metric.data.as_ref().unwrap() {
                        Data::Gauge(gauge) => &gauge.data_points,
                        Data::Sum(sum) => &sum.data_points,
                        _ => panic!("{} is neither a gauge nor a counter", metric.name),
                    };
                    let Some(Value::AsDouble(value)) = points[0].value else {
                        panic!("{} has no value", metric.name);
                    };
                    (metric.name.clone(), value)
                })
                .collect()
        };
        let expected = |values: [f64; 3]| -> Vec<(String, f64)> {
            [
                "ferrometer_forwarder_buffered_metrics",
                "ferrometer_forwarder_dropped_metrics_total",
                "ferrometer_forwarder_failed_requests_total",
            ]
            .map(String::from)
            .into_iter()
            .zip(values)
            .collect()
        };
        tokio::select! {
            _ = run => panic!("the pipeline ended"),
            _ = async {
                assert_eq!(reported().await, expected([0.0, 0.0, 0.0]));
                assert_eq!(reported().await, expected([0.0, 3.0, 1.0]));
            } => {}
        }
    }
}
