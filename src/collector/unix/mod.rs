use std::time::Duration;

use async_trait::async_trait;
use regex::Regex;
use tokio::time::{Instant, timeout_at};

use crate::collector::Collector;
use crate::collector::label_cache::LabelCache;
use crate::config::UnixCollectorConfig;
use crate::error::{Error, Result};
use crate::signal::{Labels, Metric};

mod btrfs;
mod cpu;
mod disk;
mod filesystem;
mod hwmon;
mod loadavg;
mod md;
mod memory;
mod netdev;
mod pressure;
mod reader;
mod uname;
mod vmstat;

#[cfg(test)]
pub use hwmon::SENSOR_FAMILIES as HWMON_SENSOR_FAMILIES;

use filesystem::Filesystems;
use reader::Reader;

/// How long a collection waits for one sub-collector before it starts the
/// next one beside it. Those that answer sooner share one thread.
const HEAD_START: Duration = Duration::from_millis(100);

/// How long before its `max-runtime` a collection ends, so that the pipeline
/// doesn't end it first and lose what it has.
const MARGIN: Duration = Duration::from_millis(100);

/// How many collections in a row a sub-collector that was left out has to
/// answer before the log says that it works again. One whose time lies
/// around `max-runtime` would have a line at every collection otherwise.
const COLLECTIONS_TO_WORK_AGAIN: u32 = 3;

/// Reads the host with its sub-collectors. One that fails, or hasn't answered
/// when the collection has to end, is left out, and the others report.
pub struct UnixCollector {
    name: String,
    /// How long a collection takes at most.
    runtime: Duration,
    sub_collectors: Vec<SubCollector>,
}

impl UnixCollector {
    pub fn new(name: &str, config: &UnixCollectorConfig) -> Result<Self> {
        let regex = |setting: &str, pattern: &str| {
            Regex::new(pattern).map_err(|e| Error::Config(format!("invalid {setting} regex: {e}")))
        };
        let disks = regex("disk-devices", &config.disk_devices)?;
        let interfaces = regex("net-devices", &config.net_devices)?;
        let mount_points = regex("filesystem-mount-points", &config.filesystem_mount_points)?;
        let fs_types = regex("filesystem-fs-types", &config.filesystem_fs_types)?;
        let chips = regex("hwmon-chips", &config.hwmon_chips)?;
        let dedupe_devices = config.filesystem_dedupe_devices;

        let base: Labels = config
            .static_labels
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let source = |sub_collector: &str| {
            let cache = LabelCache::new(base.clone());
            let disks = disks.clone();
            let interfaces = interfaces.clone();
            let chips = chips.clone();
            Some(match sub_collector {
                "cpu" => Source::files(cache, cpu::collect),
                "memory" => Source::files(cache, memory::collect),
                "disk" => Source::files(cache, move |cache| disk::collect(cache, &disks)),
                "filesystem" => Source::Filesystems(Filesystems::new(
                    name,
                    cache,
                    mount_points.clone(),
                    fs_types.clone(),
                    dedupe_devices,
                )),
                "md" => Source::files(cache, md::collect),
                "hwmon" => Source::files(cache, move |cache| hwmon::collect(cache, &chips)),
                "netdev" => Source::files(cache, move |cache| netdev::collect(cache, &interfaces)),
                "loadavg" => Source::files(cache, loadavg::collect),
                "uname" => Source::files(cache, uname::collect),
                "pressure" => Source::files(cache, pressure::collect),
                "vmstat" => Source::files(cache, vmstat::collect),
                "btrfs" => Source::files(cache, btrfs::collect),
                _ => return None,
            })
        };
        let sub_collectors = config
            .collectors
            .iter()
            .filter_map(|sub| Some(SubCollector::new(sub, source(sub)?)))
            .collect();
        Ok(Self {
            name: name.to_string(),
            runtime: config.max_runtime.saturating_sub(MARGIN),
            sub_collectors,
        })
    }
}

#[async_trait]
impl Collector for UnixCollector {
    async fn collect(&mut self) -> Result<Vec<Metric>> {
        let end = Instant::now() + self.runtime;
        let mut answers = Vec::with_capacity(self.sub_collectors.len());
        for sub in &mut self.sub_collectors {
            answers.push(sub.source.ask(end).await);
        }

        let mut waiting: Vec<(&mut Source, &mut Answer)> = self
            .sub_collectors
            .iter_mut()
            .map(|sub| &mut sub.source)
            .zip(&mut answers)
            .filter(|(_, answer)| matches!(answer, Answer::Waiting))
            .collect();
        // The files are being read already, and the filesystems are asked
        // only while they are waited for.
        waiting.sort_by_key(|(source, _)| matches!(source, Source::Files(_)));
        for (source, answer) in waiting {
            *answer = source.answer(end).await;
        }

        let mut metrics = Vec::new();
        for (sub, answer) in self.sub_collectors.iter_mut().zip(answers) {
            metrics.extend(sub.metrics_of(answer, &self.name));
        }
        Ok(metrics)
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// What a sub-collector reads.
enum Source {
    Files(Reader<Vec<Metric>>),
    Filesystems(Filesystems),
}

/// What a sub-collector has given to a collection so far.
enum Answer {
    Metrics(Result<Vec<Metric>>),
    Waiting,
    /// Its read of an earlier collection hasn't returned.
    Hangs,
}

impl Source {
    /// Files that `collect` reads, with the labels of their metrics in `cache`.
    fn files(
        mut cache: LabelCache,
        mut collect: impl FnMut(&mut LabelCache) -> Result<Vec<Metric>> + Send + 'static,
    ) -> Self {
        Self::Files(Reader::new(move || {
            let metrics = collect(&mut cache)?;
            cache.end_collection();
            Ok(metrics)
        }))
    }

    /// Starts to read, unless a read of an earlier collection hangs, and
    /// waits `HEAD_START` for files, but not beyond `end`.
    async fn ask(&mut self, end: Instant) -> Answer {
        let free = match self {
            Self::Files(files) => files.is_free(),
            Self::Filesystems(filesystems) => filesystems.is_free(),
        };
        match self {
            _ if !free => Answer::Hangs,
            Self::Files(files) => {
                let head_start = end.min(Instant::now() + HEAD_START);
                match timeout_at(head_start, files.read()).await {
                    Ok(result) => Answer::Metrics(result),
                    Err(_) => Answer::Waiting,
                }
            }
            Self::Filesystems(_) => Answer::Waiting,
        }
    }

    /// What it gives by `end`.
    async fn answer(&mut self, end: Instant) -> Answer {
        let result = match self {
            Self::Files(files) => timeout_at(end, files.read()).await.ok(),
            Self::Filesystems(filesystems) => filesystems.collect(end).await,
        };
        result.map_or(Answer::Waiting, Answer::Metrics)
    }
}

struct SubCollector {
    name: String,
    source: Source,
    /// Whether the log has said, since it last worked, that it fails.
    fails: bool,
    /// Whether the log has said, since it last worked, that it doesn't answer.
    hangs: bool,
    /// How many collections in a row it has answered since the log said that
    /// it fails or doesn't answer.
    answered: u32,
}

impl SubCollector {
    fn new(name: &str, source: Source) -> Self {
        Self {
            name: name.to_string(),
            source,
            fails: false,
            hangs: false,
            answered: 0,
        }
    }

    /// The metrics of `answer`, at the end of a collection of `collector`. The
    /// log says it when the sub-collector begins to be left out, and when it
    /// has answered `COLLECTIONS_TO_WORK_AGAIN` collections in a row since.
    fn metrics_of(&mut self, answer: Answer, collector: &str) -> Vec<Metric> {
        match answer {
            Answer::Metrics(Ok(metrics)) => {
                if self.fails || self.hangs {
                    self.answered += 1;
                    if self.answered == COLLECTIONS_TO_WORK_AGAIN {
                        tracing::info!(
                            collector,
                            sub_collector = self.name,
                            "sub-collector works again"
                        );
                        self.fails = false;
                        self.hangs = false;
                    }
                }
                return metrics;
            }
            Answer::Metrics(Err(error)) => {
                self.answered = 0;
                if !self.fails {
                    self.fails = true;
                    tracing::warn!(
                        collector,
                        sub_collector = self.name,
                        error = %error,
                        "sub-collector failed, left out until it works again"
                    );
                }
            }
            Answer::Waiting | Answer::Hangs => {
                self.answered = 0;
                if !self.hangs {
                    self.hangs = true;
                    tracing::warn!(
                        collector,
                        sub_collector = self.name,
                        "sub-collector doesn't answer, left out until it does"
                    );
                }
            }
        }
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::{Arc, Condvar, Mutex};

    use super::*;
    use crate::collector::families::{self, NODE_LOAD1};
    use crate::journal_log;

    /// How long a test waits for what it expects before it fails.
    const LIMIT: Duration = Duration::from_secs(10);

    #[derive(Clone, Copy, PartialEq)]
    enum Reads {
        Metrics,
        Error,
        Never,
    }

    /// The files of a sub-collector made up for a test, and how many times
    /// they were read.
    struct StandIn {
        state: Mutex<(Reads, usize)>,
        changed: Condvar,
    }

    impl StandIn {
        fn read(&self, name: &str, cache: &mut LabelCache) -> Result<Vec<Metric>> {
            let mut state = self.state.lock().unwrap();
            state.1 += 1;
            let state = self
                .changed
                .wait_while(state, |(reads, _)| *reads == Reads::Never)
                .unwrap();
            if state.0 == Reads::Error {
                return Err(Error::Collector(format!("{name}: no such file")));
            }
            let labels = cache.intern([("name".to_string(), name.to_string())].into());
            Ok(vec![NODE_LOAD1.sample(1.0, labels)])
        }
    }

    /// A collector of sub-collectors made up for a test. Every read returns
    /// when it is dropped, as the runtime of a test waits for them.
    struct Host {
        collector: UnixCollector,
        files: Vec<(&'static str, Arc<StandIn>)>,
    }

    impl Host {
        fn new(names: &[&'static str]) -> Self {
            let files: Vec<(&'static str, Arc<StandIn>)> = names
                .iter()
                .map(|name| {
                    let stand_in = StandIn {
                        state: Mutex::new((Reads::Metrics, 0)),
                        changed: Condvar::new(),
                    };
                    (*name, Arc::new(stand_in))
                })
                .collect();
            let sub_collectors = files.iter().map(|(name, stand_in)| {
                let (name, stand_in) = (*name, stand_in.clone());
                let cache = LabelCache::new(Labels::new());
                let source = Source::files(cache, move |cache| stand_in.read(name, cache));
                SubCollector::new(name, source)
            });
            Self {
                collector: UnixCollector {
                    name: "system".into(),
                    runtime: Duration::from_secs(1),
                    sub_collectors: sub_collectors.collect(),
                },
                files,
            }
        }

        fn stand_in(&self, name: &str) -> &StandIn {
            let found = self.files.iter().find(|(each, _)| *each == name);
            &found.unwrap().1
        }

        /// Has the files of `name` give `reads`, to a read in flight too,
        /// and waits for that one to return.
        async fn set(&mut self, name: &str, reads: Reads) {
            self.stand_in(name).state.lock().unwrap().0 = reads;
            self.stand_in(name).changed.notify_all();
            let sub = self.collector.sub_collectors.iter_mut();
            let sub = sub.into_iter().find(|sub| sub.name == name).unwrap();
            let Source::Files(files) = &mut sub.source else {
                panic!("{name} reads no files");
            };
            while reads != Reads::Never && !files.is_free() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn reads_of(&self, name: &str) -> usize {
            self.stand_in(name).state.lock().unwrap().1
        }

        /// The sub-collectors that a collection reports, in its order.
        async fn collect(&mut self) -> Vec<String> {
            let metrics = tokio::time::timeout(LIMIT, self.collector.collect()).await;
            let metrics = metrics.expect("the collection waits for a read that hangs");
            let metrics = metrics.unwrap().into_iter();
            metrics.map(|m| m.labels["name"].clone()).collect()
        }
    }

    impl Drop for Host {
        fn drop(&mut self) {
            for (_, stand_in) in &self.files {
                stand_in.state.lock().unwrap().0 = Reads::Metrics;
                stand_in.changed.notify_all();
            }
        }
    }

    /// The lines of the log of `test` about the sub-collectors, without the
    /// module and the collector that each one names.
    fn log_of(test: impl Future<Output = ()>) -> Vec<String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let log = journal_log::logged(|| runtime.block_on(test));
        log.lines()
            .map(|line| {
                line.replace("ferrometer::collector::unix: ", "")
                    .replace(" collector=\"system\"", "")
            })
            .collect()
    }

    #[test]
    fn leaves_out_a_sub_collector_that_fails_until_it_works() {
        let log = log_of(async {
            let mut host = Host::new(&["cpu", "disk", "md"]);
            assert_eq!(host.collect().await, ["cpu", "disk", "md"]);

            host.set("disk", Reads::Error).await;
            for _ in 0..3 {
                assert_eq!(host.collect().await, ["cpu", "md"]);
            }

            host.set("disk", Reads::Metrics).await;
            for _ in 0..4 {
                assert_eq!(host.collect().await, ["cpu", "disk", "md"]);
            }
        });
        assert_eq!(
            log,
            [
                "<4>sub-collector failed, left out until it works again sub_collector=\"disk\" \
                 error=collector error: disk: no such file",
                "<6>sub-collector works again sub_collector=\"disk\"",
            ]
        );
    }

    async fn metrics_from(source: &mut Source) -> Result<Vec<Metric>> {
        match source.answer(Instant::now() + LIMIT).await {
            Answer::Metrics(result) => result,
            _ => panic!("the sub-collector doesn't answer"),
        }
    }

    #[tokio::test]
    async fn drops_the_labels_of_a_series_that_is_gone() {
        let mut disk = 0;
        let mut disks = Source::files(LabelCache::new(Labels::new()), move |cache| {
            disk += 1;
            let labels = cache.intern([("device".to_string(), disk.to_string())].into());
            Ok(vec![NODE_LOAD1.sample(1.0, labels)])
        });
        let metrics = metrics_from(&mut disks).await.unwrap();
        let first = Arc::downgrade(&metrics[0].labels);
        drop(metrics);
        for _ in 0..4 {
            metrics_from(&mut disks).await.unwrap();
        }
        assert!(first.upgrade().is_none(), "the labels are still kept");
    }

    #[test]
    fn leaves_out_sub_collectors_that_hang_until_they_answer() {
        let log = log_of(async {
            let mut host = Host::new(&["cpu", "hwmon", "md", "uname"]);
            host.set("hwmon", Reads::Never).await;
            host.set("md", Reads::Never).await;
            assert_eq!(
                host.collect().await,
                ["cpu", "uname"],
                "the first collection that meets the hang"
            );
            for _ in 0..3 {
                let started = Instant::now();
                assert_eq!(host.collect().await, ["cpu", "uname"]);
                let waits_for_one = started.elapsed() >= host.collector.runtime;
                assert!(!waits_for_one, "waits again for what hangs");
            }
            assert_eq!(host.reads_of("cpu"), 4);
            assert_eq!(host.reads_of("hwmon"), 1, "reads while one hangs");

            host.set("hwmon", Reads::Metrics).await;
            assert_eq!(host.collect().await, ["cpu", "hwmon", "uname"]);
            assert_eq!(host.reads_of("hwmon"), 2, "the late read is reported");
            host.set("md", Reads::Metrics).await;
            for _ in 0..4 {
                assert_eq!(host.collect().await, ["cpu", "hwmon", "md", "uname"]);
            }
        });
        let doesnt_answer = "<4>sub-collector doesn't answer, left out until it does";
        let works_again = "<6>sub-collector works again";
        assert_eq!(
            log,
            [
                format!("{doesnt_answer} sub_collector=\"hwmon\""),
                format!("{doesnt_answer} sub_collector=\"md\""),
                format!("{works_again} sub_collector=\"hwmon\""),
                format!("{works_again} sub_collector=\"md\""),
            ]
        );
    }

    #[test]
    fn says_once_that_a_sub_collector_that_answers_now_and_then_works_again() {
        let log = log_of(async {
            let mut host = Host::new(&["cpu", "hwmon"]);
            for _ in 0..3 {
                host.set("hwmon", Reads::Never).await;
                assert_eq!(host.collect().await, ["cpu"]);
                host.set("hwmon", Reads::Metrics).await;
                for _ in 0..COLLECTIONS_TO_WORK_AGAIN - 1 {
                    assert_eq!(host.collect().await, ["cpu", "hwmon"]);
                }
            }
            assert_eq!(host.collect().await, ["cpu", "hwmon"]);
        });
        assert_eq!(
            log,
            [
                "<4>sub-collector doesn't answer, left out until it does sub_collector=\"hwmon\"",
                "<6>sub-collector works again sub_collector=\"hwmon\"",
            ]
        );
    }

    #[test]
    fn reports_a_sub_collector_that_answers_before_the_end_in_its_place() {
        let log = log_of(async {
            let mut host = Host::new(&["cpu", "hwmon", "uname"]);
            host.collector.runtime = LIMIT;
            host.set("hwmon", Reads::Never).await;
            let slow = host.files[1].1.clone();
            let answers = async {
                tokio::time::sleep(HEAD_START * 2).await;
                slow.state.lock().unwrap().0 = Reads::Metrics;
                slow.changed.notify_all();
            };
            let (reported, ()) = tokio::join!(host.collect(), answers);
            assert_eq!(reported, ["cpu", "hwmon", "uname"]);
        });
        assert!(log.is_empty(), "{log:?}");
    }

    #[tokio::test]
    async fn ends_in_time_with_more_sub_collectors_that_hang_than_fit() {
        let (answers, hanging) = crate::config::SUB_COLLECTORS.split_first().unwrap();
        let mut host = Host::new(&crate::config::SUB_COLLECTORS);
        host.collector.runtime = HEAD_START * 2;
        for name in hanging {
            host.set(name, Reads::Never).await;
        }

        let started = Instant::now();
        assert_eq!(host.collect().await, [*answers]);
        let took = started.elapsed();
        let head_starts = HEAD_START * hanging.len() as u32;
        assert!(took < head_starts, "waits for each that hangs: {took:?}");

        let all_asked = async {
            while hanging.iter().any(|name| host.reads_of(name) == 0) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let all_asked = tokio::time::timeout(LIMIT, all_asked).await;
        assert!(all_asked.is_ok(), "one that hangs was never asked");
    }

    /// Runs every sub-collector on the host, whose devices decide which of its
    /// families it reports. `filesystem` asks local filesystems alone, as a
    /// network mount of the host can hang.
    #[tokio::test]
    async fn reports_only_the_families_of_the_sub_collectors() {
        let config: UnixCollectorConfig = toml::from_str(
            "disk-devices = \"\"\n\
             net-devices = \"\"\n\
             filesystem-fs-types = \"^(ext4|xfs|btrfs)$\"",
        )
        .unwrap();
        let mut collector = UnixCollector::new("system", &config).unwrap();
        let names: Vec<&str> = collector
            .sub_collectors
            .iter()
            .map(|sub| sub.name.as_str())
            .collect();
        assert_eq!(names, crate::config::SUB_COLLECTORS);
        let mut reported = 0;
        for sub in &mut collector.sub_collectors {
            let metrics = metrics_from(&mut sub.source).await.unwrap_or_default();
            families::assert_of_families(&metrics, &families::of(&sub.name));
            reported += metrics.len();
        }
        assert!(reported > 0);
    }
}
