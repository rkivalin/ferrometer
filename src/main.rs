#[cfg(any(
    feature = "forwarder-otlphttp",
    feature = "collector-prometheus",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
mod auth;
mod cli;
mod collector;
mod config;
mod error;
mod forwarder;
#[cfg(any(
    feature = "forwarder-otlphttp",
    feature = "collector-prometheus",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
mod http;
mod journal_log;
mod lag;
#[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
mod log;
mod pipeline;
#[cfg(test)]
#[allow(dead_code)]
mod reference;
#[cfg(all(
    test,
    feature = "collector-unix",
    feature = "collector-prometheus",
    feature = "forwarder-otlphttp",
    feature = "log-source-journald-systemd",
    feature = "log-sink-loki"
))]
mod reference_data;
mod shutdown;
mod signal;
#[cfg(all(
    test,
    any(
        feature = "forwarder-otlphttp",
        feature = "collector-prometheus",
        all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
    )
))]
#[cfg_attr(not(feature = "forwarder-otlphttp"), allow(dead_code))]
mod stand_in;
#[cfg(any(
    feature = "forwarder-otlphttp",
    feature = "collector-prometheus",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
mod tls;

#[cfg(feature = "forwarder-otlphttp")]
mod proto;

use std::io::{IsTerminal, Write};
use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use tracing_subscriber::EnvFilter;

use cli::{Cli, Command};
use lag::{Lag, ShipperLags};
use shutdown::Shutdown;

/// The version of this build: the release version, such as `1.240`, that the
/// build is given as `FERROMETER_VERSION`, or the version in `Cargo.toml` for
/// a build without it.
const VERSION: &str = match option_env!("FERROMETER_VERSION") {
    Some(version) if !version.is_empty() => version,
    _ => env!("CARGO_PKG_VERSION"),
};

/// How long the tasks get to wind down after a shutdown request before the
/// process exits without them. The slow part is the metrics flush: a
/// forwarder finishes the request it has in flight and then makes its final
/// attempt, each of which can take its full request timeout against an
/// endpoint that has stopped answering. Half of systemd's default
/// `TimeoutStopSec` (90s), past which the stop ends in SIGKILL and counts as
/// failed.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(45);

fn main() -> ExitCode {
    let journal = journal_log::is_journal(
        std::io::stderr(),
        std::env::var_os("JOURNAL_STREAM").as_deref(),
    );
    if journal {
        std::panic::set_hook(Box::new(|panic| {
            let rust_backtrace = std::env::var_os("RUST_BACKTRACE");
            let text = journal_log::panic_text(panic, rust_backtrace.as_deref());
            report(&text, true);
        }));
    }
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) if journal && error.use_stderr() => {
            report(&error.render().to_string(), journal);
            return ExitCode::from(error.exit_code() as u8);
        }
        Err(error) => error.exit(),
    };
    match execute(cli, journal) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            report(&format!("Error: {error:?}"), journal);
            ExitCode::FAILURE
        }
    }
}

/// Writes the error that ends the process, or the text of a panic, to
/// standard error, in the form of the journal if `journal` says that it is
/// the journal's stream. An error that can't be written is lost, and the
/// exit status still tells of it.
fn report(error: &str, journal: bool) {
    let text = if journal {
        journal_log::error_lines(error.trim_end())
    } else {
        format!("{error}\n")
    };
    let _ = std::io::stderr().write_all(text.as_bytes());
}

fn execute(cli: Cli, journal: bool) -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run(cli, journal));
    // Dropping the runtime would wait for blocking-pool threads for as long
    // as they take (a statvfs on a dead mount, a DNS lookup). Nothing they
    // do matters once we are exiting, so do not let them hold up the stop.
    runtime.shutdown_background();
    result
}

async fn run(cli: Cli, journal: bool) -> anyhow::Result<()> {
    // reqwest's feature `rustls-no-provider` leaves the crypto provider of
    // rustls to ferrometer, and building a client panics without one. Its
    // feature `rustls` would bring the same provider, and the crates of
    // QUIC to Cargo.lock.
    #[cfg(any(
        feature = "forwarder-otlphttp",
        feature = "collector-prometheus",
        all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
    ))]
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let filter = match cli.verbose {
        0 => "ferrometer=info",
        1 => "ferrometer=debug",
        2 => "ferrometer=trace",
        _ => "trace",
    };
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(filter));
    // A line that can't be written is lost. The subscriber would otherwise
    // report it with eprintln!, which panics when standard error is what
    // failed.
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_writer(std::io::stderr)
        .log_internal_errors(false);
    if journal {
        subscriber
            .with_ansi(false)
            .event_format(journal_log::JournalFormat)
            .init();
    } else if std::io::stderr().is_terminal() {
        // The default has colors unless NO_COLOR is set.
        subscriber.init();
    } else {
        subscriber.with_ansi(false).init();
    }

    match cli.command {
        Command::Run => {
            let config = config::Config::load(&cli.config)?;
            let logs_config = config.logs.clone();
            let instance_name = config.instance.name.clone();
            let lags = shipper_lags(&logs_config);
            let shutdown = Shutdown::on_signals()?;

            // LocalSet hosts !Send tasks (e.g. the log shipper with the
            // systemd crate's Journal, which is neither Send nor Sync).
            // Send-bound tasks can still be spawned via tokio::spawn inside.
            let local = tokio::task::LocalSet::new();
            local
                .run_until(async move {
                    let mut tasks = tokio::task::JoinSet::new();
                    let pipeline_shutdown = shutdown.clone();
                    let pipeline_lags = lags.clone();
                    tasks.spawn(async move {
                        (
                            "metrics pipeline".to_string(),
                            pipeline::run(config, pipeline_lags, pipeline_shutdown).await,
                        )
                    });

                    spawn_logs(&mut tasks, logs_config, instance_name, &lags, &shutdown).await?;

                    wait_for_tasks(tasks, shutdown, SHUTDOWN_GRACE).await
                })
                .await?;
        }
        Command::ConfigCheck => {
            // load_unresolved skips placeholder expansion so admins can
            // validate a config from their shell without STATE_DIRECTORY
            // and CREDENTIALS_DIRECTORY set.
            let config = config::Config::load_unresolved(&cli.config)?;
            println!(
                "Configuration is valid. {} collector(s), {} forwarder(s), {} log shipper(s) configured.",
                config.metrics.collectors.len(),
                config.metrics.forwarders.len(),
                config.logs.shippers.len(),
            );
        }
    }

    Ok(())
}

/// A long-running task's name (for the error message) and how it ended.
type TaskResult = (String, error::Result<()>);

/// Wait for every task, failing as soon as one of them fails or panics, so
/// that the process exits non-zero and systemd restarts the service. The
/// tasks have to be watched together: awaited one after another, a task
/// that died early goes unnoticed for as long as the ones ahead of it keep
/// running. A task that returns cleanly (shutdown, or nothing configured
/// for it) is not a failure; the rest are still awaited.
///
/// Once shutdown has been requested the tasks have `grace` left to finish.
/// After that the wait is over and whatever is still running is abandoned:
/// the stop was asked for, so it must not hang on a task that cannot
/// complete.
async fn wait_for_tasks(
    mut tasks: tokio::task::JoinSet<TaskResult>,
    shutdown: Shutdown,
    grace: Duration,
) -> anyhow::Result<()> {
    let mut grace_over = std::pin::pin!(async {
        shutdown.requested().await;
        tokio::time::sleep(grace).await;
    });
    loop {
        let joined = tokio::select! {
            joined = tasks.join_next() => joined,
            _ = &mut grace_over => {
                tracing::warn!(
                    grace_secs = grace.as_secs(),
                    unfinished = tasks.len(),
                    "tasks still running after the shutdown grace period, exiting without them"
                );
                return Ok(());
            }
        };
        let Some(joined) = joined else {
            return Ok(());
        };
        let (name, result) = joined.map_err(|e| anyhow::anyhow!("task: {e}"))?;
        result.map_err(|e| anyhow::anyhow!("{name}: {e}"))?;
    }
}

/// A lag for each log shipper that `spawn_logs` runs, which is none in a
/// build without the log features.
fn shipper_lags(logs_config: &config::LogsConfig) -> ShipperLags {
    let runs = cfg!(all(
        feature = "log-source-journald-systemd",
        feature = "log-sink-loki"
    ));
    let names = logs_config.shippers.keys().filter(|_| runs);
    names.map(|name| (name.clone(), Lag::default())).collect()
}

#[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
async fn spawn_logs(
    tasks: &mut tokio::task::JoinSet<TaskResult>,
    logs_config: config::LogsConfig,
    instance_name: String,
    lags: &ShipperLags,
    shutdown: &Shutdown,
) -> anyhow::Result<()> {
    use std::collections::BTreeMap;

    use config::{LogSinkConfig, LogSourceConfig};
    use log::shipper::Shipper;
    use log::sink::Sink;
    use log::sink::loki::LokiSink;
    use log::source::Source;
    use log::source::journald::JournaldSource;

    for (name, shipper_config) in logs_config.shippers {
        let mut extra_static_labels = BTreeMap::new();
        extra_static_labels.insert(log::INSTANCE_LABEL.to_string(), instance_name.clone());

        let source: Box<dyn Source> = match shipper_config.source {
            LogSourceConfig::Journald(cfg) => {
                Box::new(JournaldSource::new(&name, &cfg, extra_static_labels)?)
            }
        };
        let sink: Box<dyn Sink> = match shipper_config.sink {
            LogSinkConfig::Loki(cfg) => Box::new(LokiSink::new(&name, &cfg).await?),
        };
        let shipper = Shipper::new(
            source,
            sink,
            *shipper_config.backoff_initial,
            *shipper_config.backoff_max,
            lags[&name].clone(),
        );
        let shutdown = shutdown.clone();
        tasks.spawn_local(
            async move { (format!("log shipper {name}"), shipper.run(shutdown).await) },
        );
    }
    Ok(())
}

#[cfg(not(all(feature = "log-source-journald-systemd", feature = "log-sink-loki")))]
async fn spawn_logs(
    _tasks: &mut tokio::task::JoinSet<TaskResult>,
    logs_config: config::LogsConfig,
    _instance_name: String,
    _lags: &ShipperLags,
    _shutdown: &Shutdown,
) -> anyhow::Result<()> {
    if !logs_config.shippers.is_empty() {
        tracing::warn!(
            count = logs_config.shippers.len(),
            "log shippers configured but log-source-journald-systemd + log-sink-loki features \
             are not compiled in; log shipping disabled"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failed(name: &str) -> TaskResult {
        (name.to_string(), Err(error::Error::Config("boom".into())))
    }

    #[test]
    fn version_falls_back_to_the_package_version() {
        if option_env!("FERROMETER_VERSION").is_none_or(str::is_empty) {
            assert_eq!(VERSION, env!("CARGO_PKG_VERSION"));
        }
    }

    /// Wait with shutdown never requested.
    async fn wait(tasks: tokio::task::JoinSet<TaskResult>) -> anyhow::Result<()> {
        let (_trigger, shutdown) = shutdown::channel();
        wait_for_tasks(tasks, shutdown, Duration::ZERO).await
    }

    #[tokio::test]
    async fn task_failure_is_reported_while_other_tasks_keep_running() {
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(std::future::pending::<TaskResult>());
        tasks.spawn(async { failed("log shipper journal") });
        let err = wait(tasks).await.unwrap_err();
        assert_eq!(err.to_string(), "log shipper journal: config error: boom");
    }

    #[tokio::test]
    async fn clean_task_exit_keeps_waiting_for_the_rest() {
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async { ("metrics pipeline".to_string(), Ok(())) });
        tasks.spawn(async {
            tokio::task::yield_now().await;
            failed("log shipper journal")
        });
        assert!(wait(tasks).await.is_err());

        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async { ("metrics pipeline".to_string(), Ok(())) });
        tasks.spawn(async { ("log shipper journal".to_string(), Ok(())) });
        assert!(wait(tasks).await.is_ok());
    }

    #[tokio::test]
    async fn stuck_task_does_not_hold_up_shutdown_past_the_grace_period() {
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(std::future::pending::<TaskResult>());
        let (trigger, shutdown) = shutdown::channel();
        trigger.trigger();
        let waited = wait_for_tasks(tasks, shutdown, Duration::from_millis(20));
        let result = tokio::time::timeout(Duration::from_secs(10), waited).await;
        assert!(result.expect("still waiting for the stuck task").is_ok());
    }

    #[tokio::test]
    async fn task_failure_during_the_grace_period_is_still_reported() {
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(async {
            tokio::task::yield_now().await;
            failed("metrics pipeline")
        });
        let (trigger, shutdown) = shutdown::channel();
        trigger.trigger();
        let result = wait_for_tasks(tasks, shutdown, Duration::from_secs(10)).await;
        assert!(result.is_err());
    }
}
