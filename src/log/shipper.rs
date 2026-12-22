use std::time::Duration;

use tokio::time::Instant;

use crate::error::{Error, Result};
use crate::log::sink::Sink;
use crate::log::source::{Batch, LogEntry, Source};
use crate::shutdown::Shutdown;

/// Drives one Source → Sink pair. The source internally decides when a
/// batch is "ready" (size limit reached or debounce window elapsed since
/// first entry) and blocks peek_batch until then. On successful delivery
/// the shipper acks the cursor; on failure it waits out the exponential
/// backoff, then retries the same (possibly topped-up) batch.
///
/// If the sink rejects a request as too large (`Error::SinkPayloadTooLarge`)
/// retrying verbatim can never succeed, so the shipper instead sends the
/// batch in progressively smaller chunks (halving on each rejection) and
/// acks once every chunk is delivered. A single entry the sink refuses on
/// its own is logged at error level and dropped. Because the source can
/// only ack at batch granularity, a crash mid-split re-sends the already
/// delivered chunks after restart; Loki dedupes identical entries, and the
/// split path is rare by design (the source caps batches by bytes).
///
/// If the sink rejects a request as invalid (`Error::SinkRejected`, HTTP
/// 400) the rejection is likewise permanent — Loki has already ingested the
/// valid entries and dropped the rest — so the shipper logs it at error
/// level with the sink's message and treats the request as delivered.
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
}

impl Shipper {
    pub fn new(
        source: Box<dyn Source>,
        sink: Box<dyn Sink>,
        backoff_initial: Duration,
        backoff_max: Duration,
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
            let n = pending.len().min(progress.chunk);
            let slice = &pending[..n];

            let send_result = tokio::select! {
                r = self.sink.send(slice) => r,
                _ = &mut shutdown => break,
            };
            progress.requests += 1;

            match send_result {
                Ok(()) => {
                    progress.sent += n;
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
                        if progress.sent >= total {
                            self.finish_batch(&batch, &mut progress).await;
                        }
                    } else {
                        progress.chunk = n / 2;
                        progress.splits += 1;
                        tracing::warn!(
                            source = self.source.name(),
                            sink = self.sink.name(),
                            error = %msg,
                            entries = n,
                            approx_bytes = approx_size(slice),
                            next_chunk = progress.chunk,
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
                    progress.sent += n;
                    progress.rejected += n;
                    self.backoff.reset();
                    if progress.sent >= total {
                        self.finish_batch(&batch, &mut progress).await;
                    }
                }
                Err(e) => {
                    let backoff = self.backoff.fail();
                    tracing::warn!(
                        source = self.source.name(),
                        sink = self.sink.name(),
                        error = %e,
                        entries = n,
                        approx_bytes = approx_size(slice),
                        backoff_ms = backoff.as_millis() as u64,
                        "log ship failed"
                    );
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

/// Delivery progress of the in-flight batch, for the split/drop paths.
/// `sent` entries from the front have been delivered (or deliberately
/// dropped) but not yet acked — ack is per batch, by end cursor — and
/// `chunk` caps how many entries go into one request. Reset on ack. Relies
/// on peek_batch only ever appending to the in-flight batch between calls,
/// so a prefix count stays valid. The remaining counters feed the summary
/// log in `finish_batch`.
struct Progress {
    sent: usize,
    chunk: usize,
    /// Requests made for this batch, successful or not.
    requests: u32,
    /// Too-large rejections that halved `chunk`.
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
            chunk: usize::MAX,
            requests: 0,
            splits: 0,
            dropped: 0,
            rejected: 0,
        }
    }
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
    use std::collections::BTreeMap;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};
    use std::time::SystemTime;

    use async_trait::async_trait;

    use super::*;
    use crate::shutdown;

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
            );
            shipper.run(shutdown)
        });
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
