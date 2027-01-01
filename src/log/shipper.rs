use std::time::Duration;

use tokio::time::Instant;

use crate::error::{Error, Result};
use crate::lag::Lag;
use crate::log::sink::Sink;
use crate::log::source::{Batch, LogEntry, Source};
use crate::shutdown::Shutdown;

/// The failure in a row from which on a failed send is logged as an error
/// rather than a warning.
const FAILURES_UNTIL_ERROR: u64 = 10;

/// Drives one Source → Sink pair. The source internally decides when a
/// batch is "ready" (size limit reached or debounce window elapsed since
/// first entry) and blocks peek_batch until then. On successful delivery
/// the shipper acks the cursor; on failure it waits out the exponential
/// backoff, then retries the same (possibly topped-up) batch.
///
/// If the sink rejects a request as too large (`Error::SinkPayloadTooLarge`)
/// retrying verbatim can never succeed, so the shipper instead sends the
/// batch in chunks of at most half the bytes that were refused last, and
/// acks once every chunk is delivered. A single entry the sink refuses on
/// its own is logged at error level and dropped. It may have been all that
/// the sink refused, so from then on the chunks double with each delivery,
/// until the next rejection. Because the source can only ack at batch
/// granularity, a crash mid-split re-sends the already delivered chunks
/// after restart; Loki dedupes identical entries, and the split path is rare
/// by design (the source caps batches by bytes).
///
/// If the sink rejects a request as invalid (`Error::SinkRejected`, HTTP
/// 400) the rejection is likewise permanent — Loki has already ingested the
/// valid entries and dropped the rest — so the shipper logs it at error
/// level with the sink's message and treats the request as delivered.
///
/// Any other failure of a send is treated as an outage of the sink, and the
/// batch is sent until the sink takes it. A sink can also answer that way to
/// a batch that it will never take, so from `FAILURES_UNTIL_ERROR` failures
/// in a row on they are logged at error level, and a line at info level says
/// when they are over.
///
/// Source errors are treated as transient: a failed read or ack is logged
/// and retried after the same backoff. The shipper never gives up on its
/// own, since one that has returned ships nothing until the process
/// restarts.
///
/// A shutdown request stops the shipper wherever it is waiting — on the
/// source, the sink or a backoff — without waiting for a request in flight:
/// its batch is not acked and is shipped again after the restart. The source
/// is closed on the way out.
///
/// No ring buffer — the underlying log store (e.g. journald) is the
/// durable buffer. During a sink outage memory stays flat; on recovery
/// the shipper walks forward from the last acked cursor.
pub struct Shipper {
    source: Box<dyn Source>,
    sink: Box<dyn Sink>,
    backoff: Backoff,
    failures: Failures,
    lag: Lag,
}

impl Shipper {
    /// `lag` gets the time of the oldest entry of the batch in hand that
    /// the sink hasn't taken. It keeps the last one until the batch is acked.
    pub fn new(
        source: Box<dyn Source>,
        sink: Box<dyn Sink>,
        backoff_initial: Duration,
        backoff_max: Duration,
        lag: Lag,
    ) -> Self {
        Self {
            source,
            sink,
            backoff: Backoff {
                initial: backoff_initial,
                max: backoff_max,
                current: Duration::ZERO,
                until: None,
            },
            failures: Failures::default(),
            lag,
        }
    }

    pub async fn run(mut self, shutdown: Shutdown) -> Result<()> {
        let mut shutdown = std::pin::pin!(shutdown.requested());
        let mut progress = Progress::default();

        tracing::info!(
            source = self.source.name(),
            sink = self.sink.name(),
            "log shipper started"
        );

        loop {
            if let Some(deadline) = self.backoff.until {
                // A read that fails at once and a wait that is over already
                // would never let the task that takes the signals run.
                let wait = async {
                    tokio::task::yield_now().await;
                    tokio::time::sleep_until(deadline).await;
                };
                tokio::select! {
                    _ = wait => {}
                    _ = &mut shutdown => break,
                }
            }

            let batch = tokio::select! {
                b = self.source.peek_batch() => b,
                _ = &mut shutdown => break,
            };

            let batch = match batch {
                Ok(Some(batch)) => batch,
                // Source reports it's exhausted; nothing more to do.
                Ok(None) => break,
                Err(e) => {
                    let backoff = self.backoff.fail();
                    tracing::warn!(
                        source = self.source.name(),
                        sink = self.sink.name(),
                        error = %e,
                        backoff_ms = backoff.as_millis() as u64,
                        "log source read failed"
                    );
                    continue;
                }
            };

            let total = batch.entries.len();
            let pending = &batch.entries[progress.sent.min(total)..];
            if pending.is_empty() {
                // Everything delivered (or the batch was empty) — ack and
                // start fresh.
                self.finish_batch(&batch, &mut progress).await;
                continue;
            }
            self.lag.set_oldest(pending[0].timestamp);
            let n = entries_within(pending, progress.max_bytes);
            let slice = &pending[..n];

            let send_result = tokio::select! {
                r = self.sink.send(slice) => r,
                _ = &mut shutdown => break,
            };
            progress.requests += 1;
            if matches!(
                send_result,
                Ok(()) | Err(Error::SinkPayloadTooLarge(_) | Error::SinkRejected(_))
            ) {
                self.end_failures();
            }

            match send_result {
                Ok(()) => {
                    progress.delivered(n);
                    self.backoff.reset();
                    if progress.sent >= total {
                        self.finish_batch(&batch, &mut progress).await;
                    } else {
                        tracing::debug!(
                            source = self.source.name(),
                            sink = self.sink.name(),
                            sent = progress.sent,
                            total,
                            "shipped partial batch"
                        );
                    }
                }
                Err(Error::SinkPayloadTooLarge(msg)) => {
                    // Retrying verbatim can never succeed; no backoff here.
                    if n == 1 {
                        let entry = &slice[0];
                        tracing::error!(
                            source = self.source.name(),
                            sink = self.sink.name(),
                            error = %msg,
                            approx_bytes = entry.approx_size(),
                            labels = ?entry.labels,
                            message = %truncate(&entry.message, 200),
                            "dropping log entry: sink rejects it as too large on its own"
                        );
                        progress.sent += 1;
                        progress.dropped += 1;
                        progress.growing = true;
                        if progress.sent >= total {
                            self.finish_batch(&batch, &mut progress).await;
                        }
                    } else {
                        progress.max_bytes = approx_size(slice) / 2;
                        progress.growing = false;
                        progress.splits += 1;
                        tracing::warn!(
                            source = self.source.name(),
                            sink = self.sink.name(),
                            error = %msg,
                            entries = n,
                            approx_bytes = approx_size(slice),
                            next_chunk = entries_within(pending, progress.max_bytes),
                            "sink rejected batch as too large, splitting"
                        );
                    }
                }
                Err(Error::SinkRejected(msg)) => {
                    tracing::error!(
                        source = self.source.name(),
                        sink = self.sink.name(),
                        error = %msg,
                        entries = n,
                        approx_bytes = approx_size(slice),
                        "sink rejected entries as invalid; dropping them (valid entries in the \
                         request were still ingested)"
                    );
                    progress.delivered(n);
                    progress.rejected += n;
                    self.backoff.reset();
                    if progress.sent >= total {
                        self.finish_batch(&batch, &mut progress).await;
                    }
                }
                Err(e) => {
                    let backoff = self.backoff.fail();
                    let failing_for = self.failures.add();
                    if self.failures.count < FAILURES_UNTIL_ERROR {
                        tracing::warn!(
                            source = self.source.name(),
                            sink = self.sink.name(),
                            error = %e,
                            entries = n,
                            approx_bytes = approx_size(slice),
                            backoff_ms = backoff.as_millis() as u64,
                            "log ship failed"
                        );
                    } else {
                        tracing::error!(
                            source = self.source.name(),
                            sink = self.sink.name(),
                            error = %e,
                            entries = n,
                            approx_bytes = approx_size(slice),
                            backoff_ms = backoff.as_millis() as u64,
                            failures = self.failures.count,
                            failing_secs = failing_for.as_secs(),
                            "log ship keeps failing"
                        );
                    }
                }
            }
        }

        self.source.close().await;
        tracing::info!(
            source = self.source.name(),
            sink = self.sink.name(),
            "log shipper stopped"
        );
        Ok(())
    }

    /// End the row of failed sends, if there is one, and say so if it was
    /// long enough to be logged as errors.
    fn end_failures(&mut self) {
        let failures = std::mem::take(&mut self.failures);
        if let Some(since) = failures.since
            && failures.count >= FAILURES_UNTIL_ERROR
        {
            tracing::info!(
                source = self.source.name(),
                sink = self.sink.name(),
                failures = failures.count,
                failing_secs = since.elapsed().as_secs(),
                "log shipper recovered"
            );
        }
    }

    /// Ack the in-flight batch and reset split progress. If delivery was
    /// anything other than one clean request, summarize how it went at info
    /// so the outcome of a split is visible without debug logging.
    ///
    /// A failed ack leaves `progress` alone: after the backoff the same
    /// batch comes back from `peek_batch` with nothing left to send (unless
    /// it was topped up), and only the ack is retried.
    async fn finish_batch(&mut self, batch: &Batch, progress: &mut Progress) {
        if let Err(e) = self.source.ack(&batch.end_cursor).await {
            let backoff = self.backoff.fail();
            tracing::warn!(
                source = self.source.name(),
                sink = self.sink.name(),
                error = %e,
                backoff_ms = backoff.as_millis() as u64,
                "log source ack failed"
            );
            return;
        }
        self.lag.clear();
        if progress.splits > 0 || progress.dropped > 0 || progress.rejected > 0 {
            tracing::info!(
                source = self.source.name(),
                sink = self.sink.name(),
                entries = batch.entries.len(),
                approx_bytes = batch.approx_bytes,
                requests = progress.requests,
                splits = progress.splits,
                dropped = progress.dropped,
                rejected = progress.rejected,
                "batch delivered after splitting/dropping"
            );
        }
        *progress = Progress::default();
    }
}

/// Exponential backoff shared by every step the shipper retries (send,
/// source read, ack): doubles per consecutive failure up to `max`, reset by
/// a delivered request.
struct Backoff {
    initial: Duration,
    max: Duration,
    current: Duration,
    until: Option<Instant>,
}

impl Backoff {
    /// Record a failure and return how long the shipper now waits.
    fn fail(&mut self) -> Duration {
        self.current = if self.current.is_zero() {
            self.initial
        } else {
            (self.current * 2).min(self.max)
        };
        self.until = Some(Instant::now() + self.current);
        self.current
    }

    fn reset(&mut self) {
        self.current = Duration::ZERO;
        self.until = None;
    }
}

/// The sends that have failed in a row, without those that the sink refused
/// for what they hold.
#[derive(Default)]
struct Failures {
    count: u64,
    /// When the first of them failed.
    since: Option<Instant>,
}

impl Failures {
    /// Record a failure and return how long ago the first of the row was.
    fn add(&mut self) -> Duration {
        self.count += 1;
        self.since.get_or_insert_with(Instant::now).elapsed()
    }
}

/// Delivery progress of the in-flight batch, for the split/drop paths.
/// `sent` entries from the front have been delivered (or deliberately
/// dropped) but not yet acked — ack is per batch, by end cursor. Reset on
/// ack. Relies on peek_batch only ever appending to the in-flight batch
/// between calls, so a prefix count stays valid. `requests` and the counters
/// after it feed the summary log in `finish_batch`.
struct Progress {
    sent: usize,
    /// Approximate bytes that go into one request, or one entry if that is
    /// larger. A batch that is too large as a whole goes in chunks of this
    /// size to its end, and the entries beside one that is too large on its
    /// own fit into few requests.
    max_bytes: usize,
    /// Whether `max_bytes` doubles with each delivery: an entry was dropped
    /// as too large since the last time a chunk was split.
    growing: bool,
    /// Requests made for this batch, successful or not.
    requests: u32,
    /// Too-large rejections of more than one entry.
    splits: u32,
    /// Entries dropped because the sink refused them on their own.
    dropped: usize,
    /// Entries in requests the sink rejected as invalid (HTTP 400).
    rejected: usize,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            sent: 0,
            max_bytes: usize::MAX,
            growing: false,
            requests: 0,
            splits: 0,
            dropped: 0,
            rejected: 0,
        }
    }
}

impl Progress {
    /// Record that the sink took a request of `n` entries.
    fn delivered(&mut self, n: usize) {
        self.sent += n;
        if self.growing {
            self.max_bytes = self.max_bytes.saturating_mul(2);
        }
    }
}

/// How many of the first `entries` have at most `max_bytes` together, but at
/// least one.
fn entries_within(entries: &[LogEntry], max_bytes: usize) -> usize {
    let mut bytes = 0;
    let fitting = entries.iter().take_while(|entry| {
        bytes += entry.approx_size();
        bytes <= max_bytes
    });
    fitting.count().max(1)
}

fn approx_size(entries: &[LogEntry]) -> usize {
    entries.iter().map(LogEntry::approx_size).sum()
}

/// First `max` chars of `s`, with an ellipsis if anything was cut.
fn truncate(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::{BTreeMap, VecDeque};
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};
    use std::time::SystemTime;

    use async_trait::async_trait;

    use super::*;
    use crate::journal_log;
    use crate::log::sink::loki::LokiSink;
    use crate::shutdown;
    use crate::stand_in;

    fn entry(msg: &str) -> LogEntry {
        LogEntry {
            timestamp: SystemTime::UNIX_EPOCH,
            message: msg.to_string(),
            labels: BTreeMap::new(),
            metadata: BTreeMap::new(),
        }
    }

    fn batch(msgs: &[&str], cursor: &str) -> Batch {
        let mut b = Batch::default();
        for m in msgs {
            b.push(entry(m), cursor.to_string());
        }
        b
    }

    /// How many times each source call fails before it starts working.
    #[derive(Default)]
    struct SourceFaults {
        peeks: usize,
        acks: usize,
    }

    /// Serves a fixed list of batches, then reports exhaustion — or, if
    /// `tailing`, waits for more forever, as journald does. Emulates the
    /// real contract: peek returns the same batch until ack, and a failed
    /// call changes nothing.
    #[derive(Default)]
    struct MockSource {
        batches: Vec<Arc<Batch>>,
        next: usize,
        in_flight: Option<Arc<Batch>>,
        acks: Rc<RefCell<Vec<String>>>,
        faults: SourceFaults,
        tailing: bool,
        closes: Rc<Cell<usize>>,
    }

    #[async_trait(?Send)]
    impl Source for MockSource {
        async fn peek_batch(&mut self) -> Result<Option<Arc<Batch>>> {
            if self.faults.peeks > 0 {
                self.faults.peeks -= 1;
                return Err(Error::Source("read failed".into()));
            }
            if let Some(b) = &self.in_flight {
                return Ok(Some(b.clone()));
            }
            let Some(b) = self.batches.get(self.next) else {
                if self.tailing {
                    std::future::pending::<()>().await;
                }
                return Ok(None);
            };
            self.next += 1;
            self.in_flight = Some(b.clone());
            Ok(Some(b.clone()))
        }
        async fn ack(&mut self, cursor: &String) -> Result<()> {
            if self.faults.acks > 0 {
                self.faults.acks -= 1;
                return Err(Error::Source("ack failed".into()));
            }
            self.acks.borrow_mut().push(cursor.clone());
            self.in_flight = None;
            Ok(())
        }
        async fn close(&mut self) {
            self.closes.set(self.closes.get() + 1);
        }
        fn name(&self) -> &str {
            "mock-source"
        }
    }

    /// Rejects any request with more than `max_entries` entries, or any
    /// single entry whose message is longer than `max_line`, as too large;
    /// rejects any request containing a message starting with "bad" as
    /// invalid. Records the message lists of successful sends.
    struct MockSink {
        max_entries: usize,
        max_line: usize,
        sends: Arc<Mutex<Vec<Vec<String>>>>,
        attempts: Arc<Mutex<usize>>,
    }

    #[async_trait]
    impl Sink for MockSink {
        async fn send(&self, entries: &[LogEntry]) -> Result<()> {
            *self.attempts.lock().unwrap() += 1;
            if entries.len() > self.max_entries
                || entries.iter().any(|e| e.message.len() > self.max_line)
            {
                return Err(Error::SinkPayloadTooLarge("HTTP 413".into()));
            }
            if entries.iter().any(|e| e.message.starts_with("bad")) {
                return Err(Error::SinkRejected("HTTP 400".into()));
            }
            self.sends
                .lock()
                .unwrap()
                .push(entries.iter().map(|e| e.message.clone()).collect());
            Ok(())
        }
        fn name(&self) -> &str {
            "mock-sink"
        }
    }

    /// Gives each request the next of its answers, and takes every request
    /// once it has none left.
    struct AnsweringSink(Mutex<VecDeque<Result<()>>>);

    #[async_trait]
    impl Sink for AnsweringSink {
        async fn send(&self, _: &[LogEntry]) -> Result<()> {
            self.0.lock().unwrap().pop_front().unwrap_or(Ok(()))
        }
        fn name(&self) -> &str {
            "mock-sink"
        }
    }

    fn failures(count: usize) -> impl Iterator<Item = Result<()>> {
        (0..count).map(|_| Err(Error::Sink("HTTP 500: no".into())))
    }

    /// The priority and the message of each line that a shipper logs about
    /// failed sends and their end, for `batches` batches of two entries and a
    /// sink that gives `answers`, and all that it logs.
    fn lines_about_failures(
        batches: usize,
        answers: impl IntoIterator<Item = Result<()>>,
    ) -> (Vec<&'static str>, String) {
        let source = MockSource {
            batches: (0..batches)
                .map(|_| Arc::new(batch(&["a", "b"], "c")))
                .collect(),
            ..Default::default()
        };
        let shipper = Shipper::new(
            Box::new(source),
            Box::new(AnsweringSink(Mutex::new(answers.into_iter().collect()))),
            Duration::from_millis(1),
            Duration::from_millis(1),
            Lag::default(),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let log = journal_log::logged(|| {
            let (_trigger, shutdown) = shutdown::channel();
            runtime.block_on(shipper.run(shutdown)).unwrap();
        });
        let known = [WARNING, ERROR, RECOVERED];
        let lines = log
            .lines()
            .filter_map(|line| known.into_iter().find(|known| line.starts_with(known)))
            .collect();
        (lines, log)
    }

    const WARNING: &str = "<4>ferrometer::log::shipper: log ship failed ";
    const ERROR: &str = "<3>ferrometer::log::shipper: log ship keeps failing ";
    const RECOVERED: &str = "<6>ferrometer::log::shipper: log shipper recovered ";

    #[test]
    fn logs_the_tenth_failure_in_a_row_as_an_error_and_the_end_of_the_row_once() {
        let (lines, log) = lines_about_failures(3, failures(11));
        let expected = [&[WARNING; 9][..], &[ERROR; 2], &[RECOVERED]].concat();
        assert_eq!(lines, expected, "{log}");
        for line in [
            "<4>ferrometer::log::shipper: log ship failed source=\"mock-source\" \
             sink=\"mock-sink\" error=log sink error: HTTP 500: no entries=2 approx_bytes=34 \
             backoff_ms=1\n",
            "<3>ferrometer::log::shipper: log ship keeps failing source=\"mock-source\" \
             sink=\"mock-sink\" error=log sink error: HTTP 500: no entries=2 approx_bytes=34 \
             backoff_ms=1 failures=10 failing_secs=",
            "<6>ferrometer::log::shipper: log shipper recovered source=\"mock-source\" \
             sink=\"mock-sink\" failures=11 failing_secs=",
        ] {
            assert!(log.contains(line), "no {line:?} in:\n{log}");
        }
    }

    #[test]
    fn counts_failures_anew_after_an_answer_that_ends_the_row() {
        let rejected = || Err(Error::SinkRejected("HTTP 400".into()));
        let too_large = || Err(Error::SinkPayloadTooLarge("HTTP 413".into()));
        for answer in [|| Ok(()), rejected, too_large] {
            let answers = failures(9).chain([answer()]).chain(failures(9));
            let (lines, log) = lines_about_failures(2, answers);
            assert_eq!(lines, [WARNING; 18], "{:?}:\n{log}", answer());

            let answers = failures(10).chain([answer()]).chain(failures(1));
            let (lines, log) = lines_about_failures(2, answers);
            let expected = [&[WARNING; 9][..], &[ERROR, RECOVERED, WARNING]].concat();
            assert_eq!(lines, expected, "{:?}:\n{log}", answer());
        }
    }

    /// Loki takes the connection and never answers the first request.
    #[test]
    fn sends_again_what_loki_never_answers() {
        let mut unanswered = Vec::new();
        let endpoint = stand_in::serve(move |mut request| {
            request.body();
            if unanswered.is_empty() {
                unanswered.push(request);
            } else {
                request.answer("204 No Content", "", "");
            }
        });
        let config = format!("endpoint = \"{endpoint}\"\ntimeout = \"1s\"");
        let acks = Rc::new(RefCell::new(Vec::new()));
        let source = MockSource {
            batches: vec![Arc::new(batch(&["a"], "c"))],
            acks: acks.clone(),
            ..Default::default()
        };
        let log = journal_log::logged_by(async {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let sink = LokiSink::new("loki", &toml::from_str(&config).unwrap()).await;
            let shipper = Shipper::new(
                Box::new(source),
                Box::new(sink.unwrap()),
                Duration::from_millis(1),
                Duration::from_millis(1),
                Lag::default(),
            );
            let (_trigger, shutdown) = shutdown::channel();
            tokio::time::timeout(Duration::from_secs(60), shipper.run(shutdown))
                .await
                .expect("the shipper waits for the answer")
                .unwrap();
        });

        let failed = log.lines().find(|line| line.starts_with(WARNING));
        assert!(
            failed.is_some_and(|line| line.contains("operation timed out")),
            "no failure that names the timeout:\n{log}"
        );
        assert_eq!(*acks.borrow(), ["c"]);
    }

    async fn run(
        batches: Vec<Batch>,
        max_entries: usize,
        max_line: usize,
    ) -> (Vec<Vec<String>>, Vec<String>, usize) {
        run_with_faults(batches, max_entries, max_line, SourceFaults::default()).await
    }

    async fn run_with_faults(
        batches: Vec<Batch>,
        max_entries: usize,
        max_line: usize,
        faults: SourceFaults,
    ) -> (Vec<Vec<String>>, Vec<String>, usize) {
        let acks = Rc::new(RefCell::new(Vec::new()));
        let sends = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(0));
        let source = MockSource {
            batches: batches.into_iter().map(Arc::new).collect(),
            acks: acks.clone(),
            faults,
            ..Default::default()
        };
        let sink = MockSink {
            max_entries,
            max_line,
            sends: sends.clone(),
            attempts: attempts.clone(),
        };
        // The source runs dry and ends the shipper; shutdown is never
        // requested.
        let (_trigger, shutdown) = shutdown::channel();
        tokio::task::LocalSet::new()
            .run_until(async { shipper(source, sink).run(shutdown).await.unwrap() })
            .await;
        let sends = sends.lock().unwrap().clone();
        let acks = acks.borrow().clone();
        let attempts = *attempts.lock().unwrap();
        (sends, acks, attempts)
    }

    fn shipper(source: MockSource, sink: MockSink) -> Shipper {
        Shipper::new(
            Box::new(source),
            Box::new(sink),
            Duration::from_millis(1),
            Duration::from_millis(1),
            Lag::default(),
        )
    }

    /// Run a shipper over a tailing source until shutdown is requested, a
    /// little after it has had time to ship `batches` and go idle. Returns
    /// the sends, the acks and how often the source was closed.
    async fn run_until_shutdown(
        batches: Vec<Batch>,
        faults: SourceFaults,
    ) -> (Vec<Vec<String>>, Vec<String>, usize) {
        let acks = Rc::new(RefCell::new(Vec::new()));
        let closes = Rc::new(Cell::new(0));
        let sends = Arc::new(Mutex::new(Vec::new()));
        let source = MockSource {
            batches: batches.into_iter().map(Arc::new).collect(),
            acks: acks.clone(),
            faults,
            tailing: true,
            closes: closes.clone(),
            ..Default::default()
        };
        let sink = MockSink {
            max_entries: 100,
            max_line: 100,
            sends: sends.clone(),
            attempts: Arc::default(),
        };
        let (trigger, shutdown) = shutdown::channel();
        let stop = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            trigger.trigger();
        };
        let run =
            tokio::time::timeout(Duration::from_secs(10), shipper(source, sink).run(shutdown));
        let (result, ()) = tokio::join!(run, stop);
        result
            .expect("shipper did not stop on the shutdown request")
            .unwrap();
        let sends = sends.lock().unwrap().clone();
        let acks = acks.borrow().clone();
        (sends, acks, closes.get())
    }

    #[tokio::test]
    async fn happy_path_sends_whole_batch_then_acks() {
        let (sends, acks, attempts) = run(
            vec![batch(&["a", "b", "c"], "c1"), batch(&["d"], "c2")],
            100,
            100,
        )
        .await;
        assert_eq!(sends, vec![vec!["a", "b", "c"], vec!["d"]]);
        assert_eq!(acks, vec!["c1", "c2"]);
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn oversized_batch_is_split_and_acked_once_fully_delivered() {
        let msgs = ["a", "b", "c", "d", "e", "f", "g"];
        let (sends, acks, _) = run(vec![batch(&msgs, "c1")], 2, 100).await;
        // 7 → rejected; 3 → rejected; 1,1,1,1,1,1,1 delivered in order.
        let flat: Vec<String> = sends.iter().flatten().cloned().collect();
        assert_eq!(flat, msgs);
        assert!(sends.iter().all(|s| s.len() <= 2));
        assert_eq!(acks, vec!["c1"]);
    }

    #[tokio::test]
    async fn chunk_size_persists_within_batch_and_resets_on_ack() {
        let b1: Vec<&str> = (0..8).map(|_| "x").collect();
        let (sends, acks, attempts) =
            run(vec![batch(&b1, "c1"), batch(&["y"], "c2")], 4, 100).await;
        // Batch 1: 8 rejected, then 4 + 4 delivered (chunk stays at 4).
        // Batch 2: single entry sent in one request (chunk reset).
        assert_eq!(sends.len(), 3);
        assert_eq!(sends[0].len(), 4);
        assert_eq!(sends[1].len(), 4);
        assert_eq!(sends[2], vec!["y"]);
        assert_eq!(acks, vec!["c1", "c2"]);
        assert_eq!(attempts, 4);
    }

    #[tokio::test]
    async fn single_oversized_entry_is_dropped_and_rest_delivered() {
        let (sends, acks, _) = run(vec![batch(&["a", "toolong", "b"], "c1")], 100, 3).await;
        let flat: Vec<String> = sends.iter().flatten().cloned().collect();
        assert_eq!(flat, vec!["a", "b"]);
        assert_eq!(acks, vec!["c1"]);
    }

    /// The requests that it takes to ship a batch of 1000 entries, of which a
    /// sink that takes `max_entries` at once refuses those at `refused`,
    /// with a message of `bytes` bytes.
    async fn requests_for_1000(max_entries: usize, refused: &[usize], bytes: usize) -> usize {
        let long = "x".repeat(bytes);
        let mut messages = vec!["ok"; 1000];
        for &i in refused {
            messages[i] = &long;
        }
        let (sends, acks, attempts) =
            run(vec![batch(&messages, "c1")], max_entries, bytes - 1).await;
        let sent: Vec<String> = sends.into_iter().flatten().collect();
        assert_eq!(sent, vec!["ok"; 1000 - refused.len()]);
        assert_eq!(acks, ["c1"]);
        attempts
    }

    #[tokio::test]
    async fn a_refused_entry_costs_few_requests() {
        // The batch, the three entries before, the entry, all after it.
        assert_eq!(requests_for_1000(1000, &[3], 5_000_000).await, 4);
        // An entry as small as the others, which the sink refuses for
        // something else: down to it by halves, and up again.
        for refused in [0, 3, 500, 999] {
            let requests = requests_for_1000(1000, &[refused], 3).await;
            assert!(requests <= 25, "{requests} requests with {refused} refused");
        }
    }

    #[tokio::test]
    async fn a_batch_too_large_as_a_whole_is_not_refused_for_each_chunk() {
        // 1000 and 500 refused, 4 times 250 delivered.
        assert_eq!(requests_for_1000(300, &[], 3).await, 6);
        // With an entry that is too large too, one more chunk is refused.
        assert_eq!(requests_for_1000(300, &[3], 100_000).await, 9);
        assert_eq!(requests_for_1000(100, &[3], 100_000).await, 24);
    }

    #[tokio::test]
    async fn lone_oversized_entry_batch_is_dropped_and_acked() {
        let (sends, acks, _) = run(vec![batch(&["toolong"], "c1")], 100, 3).await;
        assert!(sends.is_empty());
        assert_eq!(acks, vec!["c1"]);
    }

    #[tokio::test]
    async fn rejected_batch_is_dropped_and_acked() {
        let (sends, acks, attempts) = run(
            vec![batch(&["a", "bad", "b"], "c1"), batch(&["c"], "c2")],
            100,
            100,
        )
        .await;
        // The 400 batch is acked without retry or split; shipping continues.
        assert_eq!(sends, vec![vec!["c"]]);
        assert_eq!(acks, vec!["c1", "c2"]);
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn source_read_error_is_retried() {
        let faults = SourceFaults { peeks: 3, acks: 0 };
        let (sends, acks, attempts) =
            run_with_faults(vec![batch(&["a", "b"], "c1")], 100, 100, faults).await;
        assert_eq!(sends, vec![vec!["a", "b"]]);
        assert_eq!(acks, vec!["c1"]);
        assert_eq!(attempts, 1);
    }

    #[tokio::test]
    async fn failed_ack_is_retried_without_resending() {
        let faults = SourceFaults { peeks: 0, acks: 3 };
        let (sends, acks, attempts) = run_with_faults(
            vec![batch(&["a", "b"], "c1"), batch(&["c"], "c2")],
            100,
            100,
            faults,
        )
        .await;
        assert_eq!(sends, vec![vec!["a", "b"], vec!["c"]]);
        assert_eq!(acks, vec!["c1", "c2"]);
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn failed_ack_after_a_split_keeps_delivery_progress() {
        let msgs = ["a", "b", "c", "d"];
        let faults = SourceFaults { peeks: 0, acks: 2 };
        let (sends, acks, attempts) =
            run_with_faults(vec![batch(&msgs, "c1")], 2, 100, faults).await;
        // 4 rejected, then 2 + 2 delivered; the ack retries send nothing.
        assert_eq!(sends, vec![vec!["a", "b"], vec!["c", "d"]]);
        assert_eq!(acks, vec!["c1"]);
        assert_eq!(attempts, 3);
    }

    #[tokio::test]
    async fn shutdown_stops_a_shipper_waiting_for_entries_and_closes_the_source() {
        let (sends, acks, closes) =
            run_until_shutdown(vec![batch(&["a", "b"], "c1")], SourceFaults::default()).await;
        assert_eq!(sends, vec![vec!["a", "b"]]);
        assert_eq!(acks, vec!["c1"]);
        assert_eq!(closes, 1);
    }

    #[tokio::test]
    async fn shutdown_stops_a_shipper_that_is_backing_off() {
        // The source never recovers, so the shipper alternates between a
        // failing read and its backoff for as long as it runs.
        let faults = SourceFaults {
            peeks: usize::MAX,
            acks: 0,
        };
        let (sends, acks, closes) = run_until_shutdown(vec![batch(&["a"], "c1")], faults).await;
        assert!(sends.is_empty());
        assert!(acks.is_empty());
        assert_eq!(closes, 1);
    }

    #[test]
    fn a_failing_source_without_a_backoff_leaves_room_for_the_request_to_stop() {
        shutdown::assert_leaves_room_to_stop(|shutdown| {
            let source = MockSource {
                faults: SourceFaults {
                    peeks: usize::MAX,
                    acks: 0,
                },
                ..Default::default()
            };
            let sink = MockSink {
                max_entries: 100,
                max_line: 100,
                sends: Arc::default(),
                attempts: Arc::default(),
            };
            let shipper = Shipper::new(
                Box::new(source),
                Box::new(sink),
                Duration::ZERO,
                Duration::ZERO,
                Lag::default(),
            );
            shipper.run(shutdown)
        });
    }

    /// Notes the lag of its shipper, in seconds, at each request, and
    /// answers as `sink` does.
    struct LagSink {
        sink: AnsweringSink,
        lag: Lag,
        seen: Arc<Mutex<Vec<f64>>>,
    }

    #[async_trait]
    impl Sink for LagSink {
        async fn send(&self, entries: &[LogEntry]) -> Result<()> {
            self.seen.lock().unwrap().push(self.lag.age().as_secs_f64());
            self.sink.send(entries).await
        }
        fn name(&self) -> &str {
            "mock-sink"
        }
    }

    /// The lag that a sink which gives `answers` sees at each request, for a
    /// batch of an entry of 300 seconds ago and one of 100 seconds ago, and
    /// the lag once the shipper has stopped, after `run_for` at the latest.
    async fn lags(
        answers: impl IntoIterator<Item = Result<()>>,
        faults: SourceFaults,
        run_for: Duration,
    ) -> (Vec<f64>, f64) {
        let mut batch = Batch::default();
        for seconds in [300, 100] {
            let timestamp = SystemTime::now() - Duration::from_secs(seconds);
            batch.push(
                LogEntry {
                    timestamp,
                    ..entry("a")
                },
                "c1".to_string(),
            );
        }
        let source = MockSource {
            batches: vec![Arc::new(batch)],
            faults,
            ..Default::default()
        };
        let lag = Lag::default();
        let seen = Arc::default();
        let sink = LagSink {
            sink: AnsweringSink(Mutex::new(answers.into_iter().collect())),
            lag: lag.clone(),
            seen: Arc::clone(&seen),
        };
        let backoff = Duration::from_millis(1);
        let shipper = Shipper::new(
            Box::new(source),
            Box::new(sink),
            backoff,
            backoff,
            lag.clone(),
        );
        assert_eq!(lag.age(), Duration::ZERO, "before the first batch");
        let (_trigger, shutdown) = shutdown::channel();
        let _ = tokio::time::timeout(run_for, shipper.run(shutdown)).await;
        let seen = seen.lock().unwrap().clone();
        (seen, lag.age().as_secs_f64())
    }

    const LONG: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn the_lag_grows_while_a_batch_fails_and_ends_with_its_delivery() {
        let (seen, after) = lags(failures(3), SourceFaults::default(), LONG).await;
        assert_eq!(seen.len(), 4);
        assert!(seen.is_sorted_by(|a, b| a < b), "{seen:?} doesn't grow");
        assert!(seen.iter().all(|lag| (300.0..400.0).contains(lag)));
        assert_eq!(after, 0.0);
    }

    #[tokio::test]
    async fn the_lag_goes_on_while_the_shipper_waits_to_send_again() {
        let run_for = Duration::from_millis(50);
        let (_, waiting) = lags(failures(1_000_000), SourceFaults::default(), run_for).await;
        assert!((300.0..400.0).contains(&waiting), "{waiting}");
    }

    #[tokio::test]
    async fn the_lag_is_that_of_the_entries_not_taken_and_lasts_until_the_ack() {
        // The batch in two requests, and a cursor that can't be acked.
        let too_large = Err(Error::SinkPayloadTooLarge("HTTP 413".into()));
        let faults = SourceFaults {
            peeks: 0,
            acks: usize::MAX,
        };
        let (seen, after) = lags([too_large], faults, Duration::from_millis(50)).await;
        assert_eq!(seen.len(), 3);
        assert!(seen[..2].iter().all(|lag| (300.0..400.0).contains(lag)));
        assert!((100.0..200.0).contains(&seen[2]), "{seen:?}");
        assert!((100.0..200.0).contains(&after), "{after} without an ack");
    }

    #[tokio::test]
    async fn exhausted_source_is_closed_too() {
        let closes = Rc::new(Cell::new(0));
        let source = MockSource {
            closes: closes.clone(),
            ..Default::default()
        };
        let sink = MockSink {
            max_entries: 100,
            max_line: 100,
            sends: Arc::default(),
            attempts: Arc::default(),
        };
        let (_trigger, shutdown) = shutdown::channel();
        shipper(source, sink).run(shutdown).await.unwrap();
        assert_eq!(closes.get(), 1);
    }

    #[test]
    fn truncate_respects_char_boundaries() {
        assert_eq!(truncate("héllo", 2), "hé…");
        assert_eq!(truncate("hi", 5), "hi");
    }
}
