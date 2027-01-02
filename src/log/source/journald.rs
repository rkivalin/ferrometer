use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use systemd::journal::{Journal, JournalEntryField, JournalRecord, OpenOptions};
use tokio::io::unix::AsyncFd;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::config::JournaldSourceConfig;
use crate::error::{Error, Result};
use crate::log::source::{Batch, Cursor, LogEntry, Source};

/// How often an overdue cursor write is retried while the journal is quiet.
/// Under load every ack retries it anyway.
const CURSOR_RETRY_INTERVAL: Duration = Duration::from_secs(30);

/// How long a cursor write takes before a line of the log says that the
/// shipper waits for it.
const CURSOR_WRITE_PATIENCE: Duration = Duration::from_secs(10);

/// Where libsystemd looks for the volatile journal and for the persistent one.
const RUNTIME_JOURNAL: &str = "/run/log/journal";
const PERSISTENT_JOURNAL: &str = "/var/log/journal";

/// How often a source that waits for an entry looks whether the directories
/// of the journal have changed.
const DIRECTORIES_LOOK_INTERVAL: Duration = Duration::from_secs(30);

/// Thin wrapper around a raw fd that implements AsRawFd but has no Drop,
/// so tokio's AsyncFd does not close the fd when the Source is dropped —
/// the fd is owned by the Journal and libsystemd closes it on Journal drop.
struct JournalFdRef(RawFd);

impl AsRawFd for JournalFdRef {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

pub struct JournaldSource {
    name: String,
    /// async_fd is declared before journal so it drops first. On Source drop
    /// we want tokio to deregister the fd from the epoll set before libsystemd
    /// closes the fd in Journal's Drop. `reopen_journal_if_moved`
    /// replaces them in the same order.
    async_fd: AsyncFd<JournalFdRef>,
    journal: Journal,
    runtime_only: bool,
    /// The directories that `journal` was opened from.
    directories: JournalDirectories,
    /// `DIRECTORIES_LOOK_INTERVAL`, but for the tests.
    look_interval: Duration,
    cursor_file: CursorFile,
    /// Position delivery has reached, or the one that the source begins from
    /// at the end of the journal. This in-memory value is what the source
    /// runs on; `cursor_file` is its copy for the next start.
    last_acked: Option<Cursor>,
    /// When the source began at the end of a journal without entries, which
    /// gave it no cursor to begin from.
    empty_at: Option<SystemTime>,
    /// In-flight batch. Set when a batch is handed to the caller; cleared on
    /// ack. On peek during retry, we try_unwrap this Arc (safe because the
    /// caller drops its Arc clone between loop iterations), top up with any
    /// entries that accumulated, and re-wrap.
    in_flight: Option<Arc<Batch>>,
    /// Whether the journal has been positioned since it was opened. Before
    /// the first peek, `false` — we seek either to the saved cursor or to
    /// tail.
    positioned: bool,
    batch_size: usize,
    /// Approximate byte cap per batch; 0 disables. See
    /// `JournaldSourceConfig::batch_max_bytes`.
    batch_max_bytes: usize,
    /// An entry already read from the journal that did not fit under the
    /// byte cap of the batch being filled. It is the first entry of the next
    /// batch; holding it here (rather than stepping the journal back) keeps
    /// the journal position monotonic and avoids re-reading the record.
    pending: Option<(LogEntry, Cursor)>,
    batch_wait: Duration,
    /// Mapping label_name → journal_field. Applied per-entry.
    labels_map: BTreeMap<String, String>,
    /// Static labels merged into every LogEntry. Includes entries from config
    /// static_labels plus any extras (e.g. instance) passed at construction.
    static_labels: BTreeMap<String, String>,
    /// Mapping metadata_name → journal_field. Applied per-entry.
    metadata_map: BTreeMap<String, String>,
}

impl JournaldSource {
    pub fn new(
        name: &str,
        config: &JournaldSourceConfig,
        extra_static_labels: BTreeMap<String, String>,
    ) -> Result<Self> {
        // Looked at before the journal is opened, so that a change in between
        // is found at the next look.
        let directories = JournalDirectories::read_by(config.runtime_only);
        let (async_fd, journal) = open_journal(config.runtime_only)?;

        let cursor_file = CursorFile::new(config.cursor_file.clone());
        let last_acked = read_saved_cursor(name, &cursor_file.path)?;

        // Merge config static_labels with any extras passed from main
        // (typically {"instance": <config.instance.name>}). Extras win on
        // conflict so the caller can always override.
        let mut static_labels = config.static_labels.clone();
        for (k, v) in extra_static_labels {
            static_labels.insert(k, v);
        }

        Ok(Self {
            name: name.to_string(),
            async_fd,
            journal,
            runtime_only: config.runtime_only,
            directories,
            look_interval: DIRECTORIES_LOOK_INTERVAL,
            cursor_file,
            last_acked,
            empty_at: None,
            in_flight: None,
            positioned: false,
            batch_size: config.batch_size,
            batch_max_bytes: config.batch_max_bytes,
            pending: None,
            batch_wait: *config.batch_wait,
            labels_map: config.labels.clone(),
            static_labels,
            metadata_map: config.metadata.clone(),
        })
    }

    async fn position_to_start(&mut self) -> Result<()> {
        match (&self.last_acked, self.empty_at) {
            (Some(cursor), _) => {
                tracing::debug!(cursor = %cursor, "journald: seeking to saved cursor");
                if let Err(e) = self.journal.seek_cursor(cursor.as_str()) {
                    tracing::warn!(
                        source = self.name,
                        error = %e,
                        "saved cursor not found in journal, seeking to tail"
                    );
                    self.position_to_end().await?;
                } else {
                    let advanced = self
                        .journal
                        .next()
                        .map_err(|e| Error::Source(format!("next after seek: {e}")))?;
                    tracing::debug!(advanced, "journald: advanced past saved cursor");
                    // seek_cursor does not fail when the saved entry has been
                    // rotated out of the journal: it seeks to the closest
                    // position, and next() has then landed on the entry
                    // after the gap, which was never shipped. Seek again
                    // without stepping, so that entry is read rather than
                    // passed over as if it were the saved one.
                    let saved_entry_gone = advanced > 0
                        && !self
                            .journal
                            .test_cursor(cursor.as_str())
                            .map_err(|e| Error::Source(format!("test_cursor: {e}")))?
                        && !step_to_copy(&mut self.journal, cursor)?;
                    if saved_entry_gone {
                        self.journal
                            .seek_cursor(cursor.as_str())
                            .map_err(|e| Error::Source(format!("seek_cursor: {e}")))?;
                        tracing::warn!(
                            source = self.name,
                            cursor = %cursor,
                            "journald: saved cursor is no longer in the journal, resuming with \
                             the oldest entry after it; anything logged in between is lost"
                        );
                    }
                }
            }
            (None, Some(empty_at)) => {
                tracing::debug!("journald: no cursor yet, seeking to the time of the start");
                let since_epoch = empty_at.duration_since(UNIX_EPOCH).unwrap_or_default();
                self.journal
                    .seek_realtime_usec(since_epoch.as_micros() as u64)
                    .map_err(|e| Error::Source(format!("seek_realtime_usec: {e}")))?;
            }
            (None, None) => {
                tracing::debug!("journald: no saved cursor, seeking to tail");
                self.position_to_end().await?;
            }
        }
        self.positioned = true;
        Ok(())
    }

    /// Position the journal on its last entry, so that the next one read is
    /// the first one logged from now on. The tail alone is not enough: from
    /// there, some versions of libsystemd never read an entry logged later.
    ///
    /// The place is saved, so that a restart before the first ack goes on
    /// from it. An empty journal has none to save, and `empty_at` stands in
    /// for it.
    async fn position_to_end(&mut self) -> Result<()> {
        let now = SystemTime::now();
        self.journal
            .seek_tail()
            .map_err(|e| Error::Source(format!("seek_tail: {e}")))?;
        let moved = self
            .journal
            .previous()
            .map_err(|e| Error::Source(format!("previous after seek_tail: {e}")))?;
        tracing::debug!(moved, "journald: seek_tail + previous");
        if moved > 0 {
            let cursor = self
                .journal
                .cursor()
                .map_err(|e| Error::Source(format!("cursor after seek_tail: {e}")))?;
            let cursor = self.last_acked.insert(cursor);
            self.cursor_file.persist(&self.name, cursor).await;
        } else {
            self.last_acked = None;
            self.empty_at = Some(now);
        }
        Ok(())
    }

    /// Open the journal again if its directories have changed since it was
    /// opened, and position it behind the last acked entry. libsystemd never
    /// reads a directory that was missing when it opened the journal, such as
    /// `/var/log/journal` on a host whose journal becomes persistent.
    ///
    /// Only for a moment when every entry read so far is acked: the others
    /// would be read again.
    async fn reopen_journal_if_moved(&mut self) -> Result<()> {
        let directories = self.directories.look_again();
        if directories == self.directories {
            return Ok(());
        }
        let (async_fd, journal) = open_journal(self.runtime_only)?;
        self.async_fd = async_fd;
        self.journal = journal;
        self.directories = directories;
        self.positioned = false;
        tracing::info!(
            source = self.name,
            "journald: journal directories have changed, opened the journal again"
        );
        self.position_to_start().await
    }

    /// Wait for the journal to signal that new entries may be available,
    /// then call process() to consume the notification so next_record() can
    /// see appended data.
    async fn wait_for_journal_event(&mut self) -> Result<()> {
        let mut guard = self
            .async_fd
            .readable()
            .await
            .map_err(|e| Error::Source(format!("async_fd readable: {e}")))?;
        guard.clear_ready();
        drop(guard);
        let result = self
            .journal
            .process()
            .map_err(|e| Error::Source(format!("process: {e}")))?;
        tracing::trace!(?result, "journald: process() after wakeup");
        Ok(())
    }

    /// Whether `batch` has room for more entries under both the entry-count
    /// and byte caps. Used by every fill path (initial catch-up, coalesce
    /// window, and the retry top-up in `peek_batch`) so a batch can never
    /// grow past the caps no matter how it was assembled.
    fn batch_has_room(&self, batch: &Batch) -> bool {
        batch.entries.len() < self.batch_size
            && (self.batch_max_bytes == 0 || batch.approx_bytes < self.batch_max_bytes)
    }

    /// Step to the next entry of the journal and read its fields, or give
    /// `None` at the end of the journal. After an error the journal stands on
    /// the entry that failed, and the next call goes on behind it.
    fn next_record(&mut self) -> Result<Option<JournalRecord>> {
        let advanced = self
            .journal
            .next()
            .map_err(|e| Error::Source(format!("next: {e}")))?;
        if advanced == 0 {
            return Ok(None);
        }
        let mut record = JournalRecord::new();
        self.journal.restart_data();
        while let Some(field) = self
            .journal
            .enumerate_data()
            .map_err(|e| Error::Source(format!("enumerate_data: {e}")))?
        {
            add_field(&mut record, &field);
        }
        Ok(Some(record))
    }

    /// Read available entries into `batch` until it is full by count
    /// (`batch_size`) or by approximate bytes (`batch_max_bytes`), advancing
    /// the journal cursor. Does not block — returns as soon as next_record()
    /// returns None.
    ///
    /// The byte cap is enforced *before* an entry is admitted: if the next
    /// entry would push a non-empty batch over the limit it is parked in
    /// `self.pending` and becomes the first entry of the next batch. A
    /// single entry larger than the cap is always admitted into an
    /// otherwise-empty batch — the cap bounds batches, it must not wedge
    /// the source.
    fn drain_available(&mut self, batch: &mut Batch) -> Result<()> {
        while self.batch_has_room(batch) {
            let (entry, cursor) = match self.pending.take() {
                Some(p) => p,
                None => match self.next_record()? {
                    Some(record) => {
                        let cursor = self
                            .journal
                            .cursor()
                            .map_err(|e| Error::Source(format!("cursor: {e}")))?;
                        let timestamp = self
                            .journal
                            .timestamp()
                            .map_err(|e| Error::Source(format!("timestamp: {e}")))?;
                        (self.record_to_entry(record, timestamp), cursor)
                    }
                    None => break,
                },
            };
            if self.batch_max_bytes != 0
                && !batch.entries.is_empty()
                && batch.approx_bytes + entry.approx_size() > self.batch_max_bytes
            {
                self.pending = Some((entry, cursor));
                break;
            }
            batch.push(entry, cursor);
        }
        Ok(())
    }

    fn record_to_entry(&self, mut record: JournalRecord, timestamp: SystemTime) -> LogEntry {
        let message = record.remove("MESSAGE").unwrap_or_default();

        // Start with static labels, overlay dynamic mapping on top so
        // config.labels wins over static_labels when both target the same
        // key (unusual but well-defined).
        let mut labels = self.static_labels.clone();
        for (label_name, journal_key) in &self.labels_map {
            if let Some(value) = record.get(journal_key) {
                labels.insert(label_name.clone(), value.clone());
            }
        }

        let mut metadata = BTreeMap::new();
        for (meta_name, journal_key) in &self.metadata_map {
            if let Some(value) = record.get(journal_key) {
                metadata.insert(meta_name.clone(), value.clone());
            }
        }

        LogEntry {
            timestamp,
            message,
            labels,
            metadata,
        }
    }

    /// Build a fresh batch: drain any entries already past the current
    /// cursor, then — if nothing was there — block until the journal
    /// signals new data. Once at least one entry is in hand, coalesce
    /// more entries within `batch_wait` up to `batch_size` entries or
    /// `batch_max_bytes` approximate bytes, whichever comes first.
    ///
    /// A read error with entries already in hand does not fail the batch:
    /// the journal's read position is past them, so dropping them would
    /// skip them for good. They are handed out instead, and the error comes
    /// back from the next call if it was not a one-off.
    async fn build_batch(&mut self) -> Result<Batch> {
        if !self.positioned {
            self.position_to_start().await?;
        }

        let mut batch = Batch::default();
        if let Err(e) = self.fill_batch(&mut batch).await {
            if batch.entries.is_empty() {
                return Err(e);
            }
            tracing::warn!(
                source = self.name,
                error = %e,
                entries = batch.entries.len(),
                "journald: read failed mid-batch, shipping the entries read so far"
            );
        }

        tracing::trace!(
            entries = batch.entries.len(),
            approx_bytes = batch.approx_bytes,
            "journald: built batch"
        );
        Ok(batch)
    }

    async fn fill_batch(&mut self, batch: &mut Batch) -> Result<()> {
        // Immediate catch-up. On restart with a saved cursor there is
        // typically a backlog of entries between the last acked cursor and
        // the journal's current tail; reading them before awaiting fd
        // events lets us drain the backlog right away instead of stalling
        // for up to batch_wait (or forever, on a quiet system).
        self.drain_available(batch)?;

        // Block until at least one entry is available if the catch-up
        // found nothing.
        let mut cursor_retry_at = Instant::now() + CURSOR_RETRY_INTERVAL;
        let mut look_at = Instant::now() + self.look_interval;
        while batch.entries.is_empty() {
            tokio::select! {
                r = self.wait_for_journal_event() => r?,
                // No ack is coming while the journal is quiet, so the
                // overdue cursor write has to be retried from here.
                _ = tokio::time::sleep_until(cursor_retry_at), if self.cursor_file.dirty => {
                    if let Some(cursor) = &self.last_acked {
                        self.cursor_file.persist(&self.name, cursor).await;
                    }
                    cursor_retry_at = Instant::now() + CURSOR_RETRY_INTERVAL;
                    continue;
                }
                // Nothing that was read is unacked here: the batch is empty,
                // and the catch-up has taken `pending`.
                _ = tokio::time::sleep_until(look_at) => {
                    self.reopen_journal_if_moved().await?;
                    look_at = Instant::now() + self.look_interval;
                }
            }
            self.drain_available(batch)?;
        }

        // Coalesce more entries within the batch window.
        let deadline = Instant::now() + self.batch_wait;
        while self.batch_has_room(batch) {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let wakeup = tokio::select! {
                r = self.wait_for_journal_event() => r,
                _ = tokio::time::sleep(remaining) => break,
            };
            wakeup?;
            self.drain_available(batch)?;
        }
        Ok(())
    }
}

/// The journal of the host, as `watch_journal` gives it.
fn open_journal(runtime_only: bool) -> Result<(AsyncFd<JournalFdRef>, Journal)> {
    let journal = OpenOptions::default()
        .system(true)
        .local_only(true)
        .runtime_only(runtime_only)
        .open()
        .map_err(|e| Error::Source(format!("open journal: {e}")))?;
    watch_journal(journal)
}

/// `journal` with its fd in the epoll set of the runtime. The fd comes first,
/// so that it drops first.
fn watch_journal(journal: Journal) -> Result<(AsyncFd<JournalFdRef>, Journal)> {
    let fd = journal
        .fd()
        .map_err(|e| Error::Source(format!("journal fd: {e}")))?;
    // SAFETY: the fd is the one that the journal keeps for as long as it is
    // open, and the source drops its `async_fd` before its `journal`, as their
    // order in the struct says.
    let async_fd = unsafe { AsyncFd::register(JournalFdRef(fd)) }
        .map_err(|e| Error::Source(format!("register journal fd: {e}")))?;
    Ok((async_fd, journal))
}

/// Which directories were at the paths of the journal when they were looked
/// at.
#[derive(Debug, PartialEq)]
struct JournalDirectories(Vec<(PathBuf, Option<DirectoryId>)>);

/// Tells a directory from a later one at the same path. The time of its
/// creation does where a filesystem gives the inode of a removed directory to
/// the next one.
#[derive(Debug, PartialEq)]
struct DirectoryId {
    device: u64,
    inode: u64,
    created: Option<SystemTime>,
}

impl JournalDirectories {
    /// Look at the directories that libsystemd reads with this option.
    fn read_by(runtime_only: bool) -> Self {
        if runtime_only {
            Self::at([RUNTIME_JOURNAL])
        } else {
            Self::at([RUNTIME_JOURNAL, PERSISTENT_JOURNAL])
        }
    }

    fn at(paths: impl IntoIterator<Item = impl Into<PathBuf>>) -> Self {
        let look = |path: PathBuf| {
            let id = std::fs::metadata(&path).ok().map(|found| DirectoryId {
                device: found.dev(),
                inode: found.ino(),
                created: found.created().ok(),
            });
            (path, id)
        };
        Self(paths.into_iter().map(Into::into).map(look).collect())
    }

    /// Look at the same paths now.
    fn look_again(&self) -> Self {
        Self::at(self.0.iter().map(|(path, _)| path))
    }
}

/// The value of the field `name` of `cursor`, such as `m`.
fn cursor_field<'a>(cursor: &'a str, name: &str) -> Option<&'a str> {
    cursor
        .split(';')
        .find_map(|field| field.strip_prefix(name)?.strip_prefix('='))
}

/// Whether `a` and `b` both have each of the fields `names`, with the same
/// values.
fn agree_in(names: &[&str], a: &str, b: &str) -> bool {
    names.iter().all(|name| {
        let value = cursor_field(a, name);
        value.is_some() && value == cursor_field(b, name)
    })
}

/// Position `journal` on the copy that journald made of the entry of `saved`
/// when it flushed the volatile journal to the persistent one, and give
/// whether there is one.
///
/// The copy has a number of its own, in another sequence or, with systemd 254
/// and 255, in the same one, where the saved number leads to the oldest copy.
/// So the search goes by the time.
fn step_to_copy(journal: &mut Journal, saved: &str) -> Result<bool> {
    let without_number: Vec<_> = saved
        .split(';')
        .filter(|field| !field.starts_with("s=") && !field.starts_with("i="))
        .collect();
    // A cursor without a time is refused, and has no copy to find.
    if journal.seek_cursor(without_number.join(";")).is_err() {
        return Ok(false);
    }
    stops_at_copy(saved, || {
        let advanced = journal
            .next()
            .map_err(|e| Error::Source(format!("next after seek: {e}")))?;
        if advanced == 0 {
            return Ok(None);
        }
        journal
            .cursor()
            .map(Some)
            .map_err(|e| Error::Source(format!("cursor after seek: {e}")))
    })
}

/// Call `next` for the cursors of one entry after the other, up to the copy of
/// the entry of `saved`, and give whether it came. `next` starts with the
/// first entry of the time of `saved`, which many can share, such as the lines
/// of one write to the standard output of a service.
///
/// A copy keeps the times of its entry and the hash of its content.
fn stops_at_copy(saved: &str, mut next: impl FnMut() -> Result<Option<Cursor>>) -> Result<bool> {
    while let Some(entry) = next()? {
        if agree_in(&["b", "m", "t", "x"], &entry, saved) {
            return Ok(true);
        }
        if !agree_in(&["b", "m"], &entry, saved) {
            break;
        }
    }
    Ok(false)
}

/// Add `field` to `record`, in place of an earlier one with its name. A field
/// without a value, which only a damaged journal has, is left out.
fn add_field(record: &mut JournalRecord, field: &JournalEntryField<'_>) {
    if let Some(value) = field.value() {
        record.insert(
            String::from_utf8_lossy(field.name()).into(),
            String::from_utf8_lossy(value).into(),
        );
    }
}

/// The on-disk copy of the in-memory cursor: where shipping resumes after
/// a restart. Delivery runs on the in-memory cursor, so a write that fails
/// (full disk, I/O error) must not stop it. The file just falls behind
/// until a later write succeeds; a restart in between re-sends what was
/// shipped since, which Loki dedupes, or begins at the end of the journal if
/// no write has succeeded yet.
struct CursorFile {
    path: PathBuf,
    /// The last write failed, so the file is older than the in-memory
    /// cursor.
    dirty: bool,
    /// The write that `persist` waits for. It is still here after a
    /// `persist` that was dropped before its end, and may still be running.
    writing: Option<CursorWrite>,
    /// `CURSOR_WRITE_PATIENCE`, but for the tests.
    patience: Duration,
}

/// A write of the cursor file that has been started.
struct CursorWrite {
    result: oneshot::Receiver<Result<()>>,
    /// When to warn that the write hasn't ended.
    overdue_at: Instant,
    warned: bool,
}

impl CursorFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            dirty: false,
            writing: None,
            patience: CURSOR_WRITE_PATIENCE,
        }
    }

    /// Bring the file up to `cursor`. Failures are logged on state
    /// transitions only: `warn` when writes start failing, `info` when they
    /// work again, `debug` for each repeat in between.
    ///
    /// The write has a thread of its own, so that a disk that is slow or
    /// hangs holds up the caller alone, and the calls that hang on tokio's
    /// blocking pool, such as a statvfs on a dead mount, don't hold up the
    /// write. One write runs at a time, as they share the temporary file:
    /// what a dropped call has left running ends first.
    async fn persist(&mut self, source: &str, cursor: &str) {
        let _ = self.finish_write(source).await;
        let result = match start_write(self.path.clone(), cursor.to_string()) {
            Ok(result) => {
                self.writing = Some(CursorWrite {
                    result,
                    overdue_at: Instant::now() + self.patience,
                    warned: false,
                });
                self.finish_write(source).await
            }
            Err(e) => Err(Error::FileWrite {
                path: self.path.clone(),
                source: e,
            }),
        };
        match result {
            Ok(()) => {
                if self.dirty {
                    tracing::info!(
                        source,
                        path = %self.path.display(),
                        "journald: cursor file is up to date again"
                    );
                }
                self.dirty = false;
            }
            Err(e) => {
                if self.dirty {
                    tracing::debug!(source, error = %e, "journald: cursor write still failing");
                } else {
                    tracing::warn!(
                        source,
                        error = %e,
                        "journald: cursor write failed, shipping continues from the in-memory \
                         cursor; until this recovers, a restart goes on from the last cursor \
                         written, or from the end of the journal if there is none"
                    );
                }
                self.dirty = true;
            }
        }
    }

    /// Wait for the write that has been started, if there is one, however
    /// long it takes, and give its result. It is warned about once if it
    /// takes longer than `patience`, and its end is logged then.
    async fn finish_write(&mut self, source: &str) -> Result<()> {
        let Some(writing) = &mut self.writing else {
            return Ok(());
        };
        let ended = loop {
            tokio::select! {
                biased;
                ended = &mut writing.result => break ended,
                _ = tokio::time::sleep_until(writing.overdue_at), if !writing.warned => {
                    tracing::warn!(
                        source,
                        path = %self.path.display(),
                        "journald: cursor write has not ended, the shipper waits for it and \
                         ships nothing meanwhile"
                    );
                    writing.warned = true;
                }
            }
        };
        if writing.warned {
            tracing::info!(
                source,
                path = %self.path.display(),
                "journald: cursor write has ended"
            );
        }
        self.writing = None;
        ended.unwrap_or_else(|_| {
            Err(Error::FileWrite {
                path: self.path.clone(),
                source: std::io::Error::other("the write panicked"),
            })
        })
    }

    /// Whether the file may be older than the in-memory cursor.
    fn is_behind(&self) -> bool {
        self.dirty || self.writing.is_some()
    }
}

/// Replace the file at `path` with one that holds `cursor`, on a new thread,
/// which gives the result.
fn start_write(path: PathBuf, cursor: String) -> std::io::Result<oneshot::Receiver<Result<()>>> {
    let (done, writing) = oneshot::channel();
    std::thread::Builder::new()
        .name("cursor-write".to_string())
        .spawn(move || {
            let _ = done.send(replace_cursor(&path, &cursor));
        })?;
    Ok(writing)
}

/// The file that a write of the cursor file `path` makes before it takes that
/// one's place.
fn temporary_file(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".tmp");
    name.into()
}

/// Replace the file at `path` with one that holds `cursor`. Its data is on the
/// disk before it takes the place of the old one: a power loss leaves one of
/// the two, never an empty file.
fn replace_cursor(path: &Path, cursor: &str) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| Error::FileWrite {
            path: parent.to_path_buf(),
            source: e,
        })?;
    }
    let tmp = temporary_file(path);
    File::create(&tmp)
        .and_then(|mut file| {
            file.write_all(cursor.as_bytes())?;
            file.sync_all()
        })
        .map_err(|e| Error::FileWrite {
            path: tmp.clone(),
            source: e,
        })?;
    std::fs::rename(&tmp, path).map_err(|e| Error::FileWrite {
        path: path.to_path_buf(),
        source: e,
    })?;
    Ok(())
}

#[async_trait(?Send)]
impl Source for JournaldSource {
    async fn peek_batch(&mut self) -> Result<Option<Arc<Batch>>> {
        // Retry path: previous send failed, caller asks again. Top up the
        // in-flight batch with any entries that accumulated during backoff,
        // non-blocking.
        if let Some(arc) = self.in_flight.take() {
            let (mut batch, from_clone) = match Arc::try_unwrap(arc) {
                Ok(b) => (b, false),
                Err(shared) => {
                    // Caller still holds a reference — shouldn't happen in
                    // practice because the shipper drops its Arc between
                    // iterations, but fall back to returning the same Arc
                    // without mutation.
                    self.in_flight = Some(shared.clone());
                    return Ok(Some(shared));
                }
            };
            // Process any pending inotify events without blocking, then
            // drain whatever's available.
            if let Err(e) = self.journal.process() {
                tracing::warn!(error = %e, "journald: process() during top-up failed");
            }
            let before = batch.entries.len();
            // Topping up is opportunistic, so a read error is not worth
            // failing the retry over: the batch is deliverable as it
            // stands, including anything appended before the error.
            if let Err(e) = self.drain_available(&mut batch) {
                tracing::warn!(
                    source = self.name,
                    error = %e,
                    "journald: top-up of in-flight batch failed"
                );
            }
            if batch.entries.len() > before {
                tracing::debug!(
                    added = batch.entries.len() - before,
                    total = batch.entries.len(),
                    approx_bytes = batch.approx_bytes,
                    "journald: topped up in-flight batch"
                );
            }
            let _ = from_clone;
            let arc = Arc::new(batch);
            self.in_flight = Some(arc.clone());
            return Ok(Some(arc));
        }

        // Happy path: build a fresh batch.
        let batch = self.build_batch().await?;
        let arc = Arc::new(batch);
        self.in_flight = Some(arc.clone());
        Ok(Some(arc))
    }

    async fn ack(&mut self, cursor: &Cursor) -> Result<()> {
        // Advance in memory whether or not the file write succeeds; see
        // `CursorFile` for why a failed write must not hold up delivery.
        self.last_acked = Some(cursor.clone());
        self.in_flight = None;
        self.cursor_file.persist(&self.name, cursor).await;
        Ok(())
    }

    async fn close(&mut self) {
        if !self.cursor_file.is_behind() {
            return;
        }
        if let Some(cursor) = &self.last_acked {
            self.cursor_file.persist(&self.name, cursor).await;
        }
        if self.cursor_file.dirty {
            tracing::warn!(
                source = self.name,
                path = %self.cursor_file.path.display(),
                "journald: cursor file is still behind at shutdown; the next start goes on \
                 from the last cursor written, or from the end of the journal if there is none"
            );
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

fn read_saved_cursor(source: &str, path: &PathBuf) -> Result<Option<Cursor>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(Error::FileRead {
                path: path.clone(),
                source: e,
            });
        }
    };
    let Ok(text) = String::from_utf8(bytes) else {
        tracing::warn!(
            source,
            path = %path.display(),
            "journald: cursor file is not text, starting at the end of the journal"
        );
        return Ok(None);
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        tracing::warn!(
            source,
            path = %path.display(),
            "journald: cursor file is empty, starting at the end of the journal"
        );
        return Ok(None);
    }
    Ok(Some(trimmed.to_string()))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::OpenOptionsExt;
    use std::process::Command;
    use std::sync::mpsc;

    use systemd::journal::OpenDirectoryOptions;

    use super::*;
    use crate::config::DurationSetting;
    use crate::journal_log::logged;

    #[test]
    fn a_field_without_a_value_is_left_out_of_the_record() {
        let mut record = JournalRecord::new();
        for field in [
            &b"MESSAGE=first"[..],
            b"\0\0\0\0",
            b"PRIORITY",
            b"",
            b"EMPTY=",
            b"MESSAGE=a=b \xff",
        ] {
            add_field(&mut record, &field.into());
        }
        let expected = [("EMPTY", ""), ("MESSAGE", "a=b \u{fffd}")]
            .map(|(name, value)| (name.to_string(), value.to_string()));
        assert_eq!(record, JournalRecord::from(expected));
    }

    #[tokio::test]
    async fn failed_cursor_write_leaves_file_behind_until_a_later_write_succeeds() {
        let dir =
            std::env::temp_dir().join(format!("ferrometer-cursor-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("journal.cursor");
        let mut file = CursorFile::new(path.clone());

        file.persist("test", "c1").await;
        assert!(!file.dirty);
        assert_eq!(
            read_saved_cursor("test", &path).unwrap().as_deref(),
            Some("c1")
        );

        // A directory where the tmp file goes makes the write fail, standing
        // in for a full disk.
        let tmp = temporary_file(&path);
        std::fs::create_dir(&tmp).unwrap();
        file.persist("test", "c2").await;
        assert!(file.dirty);
        assert_eq!(
            read_saved_cursor("test", &path).unwrap().as_deref(),
            Some("c1")
        );

        std::fs::remove_dir(&tmp).unwrap();
        file.persist("test", "c3").await;
        assert!(!file.dirty);
        assert_eq!(
            read_saved_cursor("test", &path).unwrap().as_deref(),
            Some("c3")
        );

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn empty_cursor_file_is_warned_about_and_a_missing_one_is_not() {
        for (saved, warned) in [(Some(""), true), (Some("\n"), true), (None, false)] {
            let file = TestCursorFile::new("empty", saved);
            let log = logged(|| {
                assert_eq!(read_saved_cursor("test", &file.0).unwrap(), None);
            });
            assert_eq!(
                log.starts_with("<4>") && log.contains("journald: cursor file is empty"),
                warned,
                "the log for a file with {saved:?}: {log:?}"
            );
            assert_eq!(
                log.is_empty(),
                !warned,
                "the log for a file with {saved:?}: {log:?}"
            );
        }
    }

    #[test]
    fn cursor_file_that_is_not_text_is_warned_about_and_counts_as_none() {
        let file = TestCursorFile::new("binary", None);
        std::fs::write(&file.0, b"s=\xff\xfe").unwrap();
        let log = logged(|| {
            assert_eq!(read_saved_cursor("test", &file.0).unwrap(), None);
        });
        assert!(
            log.starts_with("<4>") && log.contains("journald: cursor file is not text"),
            "the log: {log:?}"
        );
    }

    #[test]
    fn cursor_file_that_cannot_be_read_is_an_error() {
        let file = TestCursorFile::new("unreadable", None);
        std::fs::create_dir(&file.0).unwrap();
        assert!(matches!(
            read_saved_cursor("test", &file.0),
            Err(Error::FileRead { .. })
        ));
    }

    /// Makes a write of a cursor file hang, as on a disk that doesn't answer:
    /// its temporary file is a pipe that is full and that nothing reads. The
    /// write ends with an error when this is dropped, and after 10 seconds, so
    /// that a write that holds the test's own thread fails the test rather
    /// than hanging it.
    struct HangingWrite {
        tmp: PathBuf,
        _held: mpsc::Sender<()>,
    }

    impl HangingWrite {
        fn new(cursor_file: &Path) -> Self {
            let tmp = temporary_file(cursor_file);
            let made = Command::new("mkfifo").arg(&tmp).status().unwrap();
            assert!(made.success());
            let mut pipe = File::options()
                .read(true)
                .write(true)
                .custom_flags(nix::libc::O_NONBLOCK)
                .open(&tmp)
                .unwrap();
            while pipe.write(&[0; 4096]).is_ok() {}
            let (held, released) = mpsc::channel::<()>();
            std::thread::spawn(move || {
                let _ = released.recv_timeout(Duration::from_secs(10));
                drop(pipe);
            });
            Self { tmp, _held: held }
        }

        /// Lets the next writes go to a file. The one that hangs still does.
        fn mend(&self) {
            std::fs::remove_file(&self.tmp).unwrap();
        }
    }

    /// Whether `wait` goes on for longer than a write that doesn't hang.
    async fn hangs(wait: impl Future) -> bool {
        tokio::time::timeout(Duration::from_millis(300), wait)
            .await
            .is_err()
    }

    #[tokio::test]
    async fn cursor_write_that_hangs_holds_up_only_the_writes_after_it() {
        let saved = TestCursorFile::new("hanging", Some("c0"));
        let mut file = CursorFile::new(saved.0.clone());
        let write = HangingWrite::new(&saved.0);
        assert!(
            hangs(file.persist("test", "c1")).await,
            "the write held the thread of the other tasks"
        );
        assert!(file.is_behind());

        write.mend();
        assert!(
            hangs(file.persist("test", "c2")).await,
            "a second write ran beside the one that hangs"
        );
        assert!(file.is_behind());

        drop(write);
        file.persist("test", "c3").await;
        assert!(!file.is_behind());
        assert_eq!(
            read_saved_cursor("test", &saved.0).unwrap().as_deref(),
            Some("c3")
        );
    }

    #[test]
    fn cursor_write_that_takes_long_is_logged_once_with_its_end() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let saved = TestCursorFile::new("overdue", None);
        let mut file = CursorFile::new(saved.0.clone());
        let log = logged(|| {
            runtime.block_on(async {
                let write = HangingWrite::new(&saved.0);
                file.patience = Duration::from_millis(50);
                assert!(
                    hangs(file.persist("test", "c1")).await,
                    "the shipper went on before the write ended"
                );
                file.patience = CURSOR_WRITE_PATIENCE;
                write.mend();
                assert!(
                    hangs(file.persist("test", "c2")).await,
                    "a second write ran beside the one that hangs"
                );
                drop(write);
                file.persist("test", "c3").await;
            });
        });
        let lines: Vec<_> = log
            .lines()
            .filter(|line| line.contains("journald: cursor write has"))
            .collect();
        let target = "ferrometer::log::source::journald";
        let fields = format!("source=\"test\" path={}", saved.0.display());
        assert_eq!(
            lines,
            [
                format!(
                    "<4>{target}: journald: cursor write has not ended, the shipper waits for it \
                     and ships nothing meanwhile {fields}"
                ),
                format!("<6>{target}: journald: cursor write has ended {fields}"),
            ],
            "the log: {log}"
        );
    }

    #[test]
    fn cursor_write_does_not_wait_for_the_calls_of_the_blocking_pool() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let saved = TestCursorFile::new("pool", None);
        let mut file = CursorFile::new(saved.0.clone());
        // Dropped before the runtime, whose end waits for the call.
        let (_held, released) = mpsc::channel::<()>();
        runtime.spawn_blocking(move || released.recv());
        let written = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), file.persist("test", "c1")).await
        });
        assert!(written.is_ok(), "the write waits for the blocking pool");
        assert!(!file.is_behind());
    }

    #[tokio::test]
    async fn cursor_files_of_one_stem_are_written_at_the_same_time() {
        let saved = TestCursorFile::new("stem", None);
        let cursor_file = |extension| CursorFile::new(saved.0.with_extension(extension));
        let (mut system, mut audit) = (cursor_file("system"), cursor_file("audit"));
        let write = HangingWrite::new(&system.path);
        assert!(
            hangs(system.persist("system", "c1")).await,
            "the write held the thread of the other tasks"
        );

        let written = tokio::time::timeout(Duration::from_secs(5), audit.persist("audit", "c2"));
        assert!(
            written.await.is_ok(),
            "the write of one file waits for that of the other"
        );
        assert!(!audit.is_behind());
        assert_eq!(
            read_saved_cursor("audit", &audit.path).unwrap().as_deref(),
            Some("c2")
        );

        write.mend();
        drop(write);
        system.persist("system", "c3").await;
        for (file, cursor) in [(&system, "c3"), (&audit, "c2")] {
            assert!(!file.is_behind());
            assert_eq!(
                read_saved_cursor("test", &file.path).unwrap().as_deref(),
                Some(cursor)
            );
        }
    }

    /// Cursors of the two oldest entries in the journal the source reads, or
    /// `None` where there is no journal to read (build chroots, containers).
    fn two_oldest_cursors() -> Option<(Cursor, Cursor)> {
        let mut journal = OpenOptions::default()
            .system(true)
            .local_only(true)
            .open()
            .ok()?;
        journal.seek_head().ok()?;
        let mut next_cursor = || match journal.next() {
            Ok(1..) => journal.cursor().ok(),
            _ => None,
        };
        Some((next_cursor()?, next_cursor()?))
    }

    /// The cursor an entry directly before `cursor` would have had: same
    /// journal, sequence number one lower, a microsecond earlier.
    fn cursor_before(cursor: &str) -> Cursor {
        let fields: Vec<String> = cursor
            .split(';')
            .map(|field| match field.split_once('=') {
                Some((name @ ("i" | "m"), value)) => {
                    format!("{name}={:x}", u64::from_str_radix(value, 16).unwrap() - 1)
                }
                _ => field.to_string(),
            })
            .collect();
        fields.join(";")
    }

    /// A source of the host's journal with the cursor file `cursor_file`.
    fn source_with(cursor_file: &Path) -> JournaldSource {
        let config = JournaldSourceConfig {
            batch_size: 1,
            batch_max_bytes: 0,
            batch_wait: DurationSetting::from_secs(0),
            cursor_file: cursor_file.to_path_buf(),
            runtime_only: false,
            labels: BTreeMap::new(),
            static_labels: BTreeMap::new(),
            metadata: BTreeMap::new(),
        };
        JournaldSource::new("test", &config, BTreeMap::new()).unwrap()
    }

    /// A cursor file that holds `saved`, or that isn't there, in a directory
    /// of its own that is removed with it.
    struct TestCursorFile(PathBuf);

    impl TestCursorFile {
        fn new(test: &str, saved: Option<&str>) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "ferrometer-cursor-{test}-test-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir(&dir).unwrap();
            let path = dir.join("journal.cursor");
            if let Some(saved) = saved {
                std::fs::write(&path, saved).unwrap();
            }
            Self(path)
        }
    }

    impl Drop for TestCursorFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(self.0.parent().unwrap());
        }
    }

    /// The cursor of the first entry a source hands out when it starts with
    /// `saved` as its saved cursor.
    async fn first_shipped_after(test: &str, saved: &str) -> Cursor {
        let file = TestCursorFile::new(test, Some(saved));
        let mut source = source_with(&file.0);
        let batch = source.peek_batch().await.unwrap().unwrap();
        batch.end_cursor.clone()
    }

    /// The cursor of the entry that a source stands on once it has started
    /// with the cursor file `cursor_file`, or `None` when it stands on none.
    async fn start_position(cursor_file: &Path) -> Option<Cursor> {
        let mut source = source_with(cursor_file);
        source.position_to_start().await.unwrap();
        source.journal.cursor().ok()
    }

    #[tokio::test]
    async fn saved_cursor_still_in_journal_resumes_with_the_entry_after_it() {
        let Some((oldest, second)) = two_oldest_cursors() else {
            eprintln!("skipped: no readable system journal");
            return;
        };
        assert_eq!(first_shipped_after("kept", &oldest).await, second);
    }

    #[tokio::test]
    async fn saved_cursor_gone_from_journal_resumes_with_the_closest_entry() {
        let Some((oldest, _)) = two_oldest_cursors() else {
            eprintln!("skipped: no readable system journal");
            return;
        };
        // An entry from just before the oldest one left: rotated out.
        let gone = cursor_before(&oldest);
        assert_eq!(first_shipped_after("gone", &gone).await, oldest);
    }

    #[tokio::test]
    async fn saved_cursor_of_an_entry_that_was_copied_resumes_with_the_entry_after_it() {
        let Some((_, second)) = two_oldest_cursors() else {
            eprintln!("skipped: no readable system journal");
            return;
        };
        let after = first_shipped_after("copied", &second).await;
        // The same entry, as the volatile journal numbered it: in a sequence
        // of its own, and in the one that goes on in the persistent journal.
        let (sequence, rest) = second.split_once(';').unwrap();
        let (_, times) = rest.split_once(';').unwrap();
        for original in [
            format!("s=0123456789abcdef0123456789abcdef;{rest}"),
            format!("{sequence};i=1;{times}"),
        ] {
            assert_eq!(
                first_shipped_after("copied", &original).await,
                after,
                "the start after {original}"
            );
        }
    }

    #[tokio::test]
    async fn saved_cursor_that_the_journal_refuses_starts_where_no_cursor_does() {
        if two_oldest_cursors().is_none() {
            eprintln!("skipped: no readable system journal");
            return;
        }
        for saved in ["garbage", "s=\0"] {
            assert_starts_at_the_end(saved).await;
        }
    }

    #[test]
    fn saved_cursor_that_the_journal_refuses_is_warned_about_with_the_source() {
        if two_oldest_cursors().is_none() {
            eprintln!("skipped: no readable system journal");
            return;
        }
        let file = TestCursorFile::new("warned", Some("garbage"));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let log = logged(|| {
            runtime.block_on(start_position(&file.0));
        });
        let warning = "saved cursor not found in journal, seeking to tail source=\"test\"";
        assert!(
            log.lines()
                .any(|line| line.starts_with("<4>") && line.contains(warning)),
            "the log: {log}"
        );
    }

    /// Asserts that a source with `saved` as its saved cursor starts from the
    /// entry that one without a cursor starts from.
    async fn assert_starts_at_the_end(saved: &str) {
        let start = async |saved| start_position(&TestCursorFile::new("refused", saved).0).await;
        // The host may log between two starts, which moves the end.
        for _ in 0..100 {
            let end = start(None).await;
            let refused = start(Some(saved)).await;
            if start(None).await == end {
                assert_eq!(refused, end, "the start after {saved:?}");
                return;
            }
        }
        panic!("the journal grew during each of 100 tries");
    }

    #[tokio::test]
    async fn start_at_the_end_of_the_journal_is_saved_for_a_restart() {
        if two_oldest_cursors().is_none() {
            eprintln!("skipped: no readable system journal");
            return;
        }
        for saved in [None, Some("garbage")] {
            let file = TestCursorFile::new("restart", saved);
            let end = start_position(&file.0)
                .await
                .expect("an entry at the end of the journal");
            assert_eq!(
                read_saved_cursor("test", &file.0).unwrap().as_ref(),
                Some(&end),
                "the cursor file after a start with {saved:?}"
            );
            assert_eq!(
                start_position(&file.0).await,
                Some(end),
                "the restart after a start with {saved:?}"
            );
        }
    }

    #[tokio::test]
    async fn start_at_the_end_of_the_journal_that_could_not_be_saved_is_saved_later() {
        if two_oldest_cursors().is_none() {
            eprintln!("skipped: no readable system journal");
            return;
        }
        let file = TestCursorFile::new("later", None);
        let tmp = temporary_file(&file.0);
        std::fs::create_dir(&tmp).unwrap();
        let mut source = source_with(&file.0);
        source.position_to_start().await.unwrap();
        let end = source.journal.cursor().unwrap();
        assert_eq!(read_saved_cursor("test", &file.0).unwrap(), None);

        std::fs::remove_dir(&tmp).unwrap();
        source.close().await;
        assert_eq!(
            read_saved_cursor("test", &file.0).unwrap(),
            Some(end),
            "the cursor file after a write that works again"
        );
    }

    #[tokio::test]
    async fn start_at_the_end_of_the_journal_that_a_stop_interrupts_is_saved_by_close() {
        if two_oldest_cursors().is_none() {
            eprintln!("skipped: no readable system journal");
            return;
        }
        let file = TestCursorFile::new("interrupted", None);
        let write = HangingWrite::new(&file.0);
        let mut source = source_with(&file.0);
        assert!(
            hangs(source.peek_batch()).await,
            "the write held the thread of the other tasks"
        );
        let end = source.journal.cursor().unwrap();

        write.mend();
        drop(write);
        source.close().await;
        assert_eq!(
            read_saved_cursor("test", &file.0).unwrap(),
            Some(end),
            "the cursor file after the stop"
        );
    }

    #[test]
    fn directories_of_the_journal_differ_once_one_appears_goes_or_is_replaced() {
        let file = TestCursorFile::new("directories", None);
        let dir = file.0.parent().unwrap();
        let (runtime, persistent) = (dir.join("run"), dir.join("var"));
        std::fs::create_dir(&runtime).unwrap();
        let only_runtime = JournalDirectories::at([&runtime, &persistent]);

        std::fs::write(runtime.join("system.journal"), "entries").unwrap();
        std::fs::create_dir(runtime.join("machine")).unwrap();
        assert_eq!(
            only_runtime.look_again(),
            only_runtime,
            "after a change inside a directory"
        );

        std::fs::create_dir(&persistent).unwrap();
        let both = only_runtime.look_again();
        assert_ne!(both, only_runtime, "after a directory has appeared");

        std::fs::rename(&runtime, dir.join("old")).unwrap();
        let only_persistent = both.look_again();
        assert_ne!(only_persistent, both, "after a directory has gone");

        std::fs::create_dir(&runtime).unwrap();
        let replaced = only_persistent.look_again();
        assert_ne!(replaced, both, "after a directory has been replaced");
        assert_eq!(replaced.look_again(), replaced);
    }

    #[test]
    fn looks_only_at_the_directories_that_the_option_reads() {
        let paths = |runtime_only| {
            let JournalDirectories(found) = JournalDirectories::read_by(runtime_only);
            found.into_iter().map(|(path, _)| path).collect::<Vec<_>>()
        };
        assert_eq!(paths(true), [Path::new("/run/log/journal")]);
        assert_eq!(
            paths(false),
            [Path::new("/run/log/journal"), Path::new("/var/log/journal")]
        );
    }

    #[test]
    fn copy_of_the_saved_entry_is_looked_for_among_the_entries_of_its_time() {
        let saved = "s=a1;i=3;b=b1;m=3ed;t=66;x=d2";
        // The entries that come, and how many are read, with whether the last
        // of these is the copy.
        for (entries, read, found) in [
            (
                // Numbered in a sequence of its own.
                &["s=a2;i=1;b=b1;m=3ed;t=66;x=d2"][..],
                1,
                true,
            ),
            (
                // Numbered on in the same sequence, behind another entry of
                // the time.
                &[
                    "s=a1;i=9;b=b1;m=3ed;t=66;x=d1",
                    "s=a1;i=a;b=b1;m=3ed;t=66;x=d2",
                    "s=a1;i=b;b=b1;m=3ed;t=66;x=d3",
                ],
                2,
                true,
            ),
            (
                &[
                    "s=a1;i=9;b=b1;m=3ed;t=66;x=d1",
                    "s=a1;i=a;b=b1;m=3ed;t=67;x=d2",
                    "s=a1;i=b;b=b1;m=3ee;t=66;x=d2",
                    "s=a1;i=c;b=b1;m=3ed;t=66;x=d2",
                ],
                3,
                false,
            ),
            (&["s=a1;i=9;b=b2;m=3ed;t=66;x=d2"], 1, false),
            (&["s=a1;i=9;b=b1;m=3ed;t=66;x=d1"], 2, false),
            (&[], 1, false),
        ] {
            let mut calls = 0;
            let next = || {
                calls += 1;
                Ok(entries.get(calls - 1).map(|entry| entry.to_string()))
            };
            assert_eq!(stops_at_copy(saved, next).unwrap(), found, "{entries:?}");
            assert_eq!(calls, read, "the entries read of {entries:?}");
        }
        let without_times = || Ok(Some("s=a1;i=3".to_string()));
        assert!(!stops_at_copy("s=a1;i=3", without_times).unwrap());
    }

    #[test]
    fn waiting_source_opens_the_journal_again_once_when_a_directory_appears() {
        let Some((oldest, _)) = two_oldest_cursors() else {
            eprintln!("skipped: no readable system journal");
            return;
        };
        let file = TestCursorFile::new("reopened", None);
        let persistent = file.0.parent().unwrap().join("var");
        let log = crate::journal_log::logged_by(async {
            let mut source = source_with(&file.0);
            source.directories = JournalDirectories::at([&persistent]);
            source.look_interval = Duration::from_millis(10);
            source.position_to_start().await.unwrap();
            // Takes what the host logs meanwhile.
            async fn wait(source: &mut JournaldSource) {
                let _ = tokio::time::timeout(Duration::from_millis(300), async {
                    loop {
                        let end = source
                            .peek_batch()
                            .await
                            .unwrap()
                            .unwrap()
                            .end_cursor
                            .clone();
                        source.ack(&end).await.unwrap();
                    }
                })
                .await;
            }

            wait(&mut source).await;
            assert!(source.directories.0[0].1.is_none());

            std::fs::create_dir(&persistent).unwrap();
            wait(&mut source).await;
            assert!(
                source.directories.0[0].1.is_some(),
                "the source didn't look at the directories"
            );

            // The next reading goes on behind the last acked entry.
            source.in_flight = None;
            source.last_acked = Some(oldest.clone());
            std::fs::remove_dir(&persistent).unwrap();
            source.reopen_journal_if_moved().await.unwrap();
            assert_eq!(source.journal.cursor().unwrap(), oldest);
        });
        let lines: Vec<_> = log
            .lines()
            .filter(|line| line.contains("opened the journal again"))
            .collect();
        let line = "<6>ferrometer::log::source::journald: journald: journal directories have \
                    changed, opened the journal again source=\"test\"";
        assert_eq!(lines, [line, line], "the log: {log}");
    }

    #[tokio::test]
    async fn quiet_source_looks_at_the_directories_no_more_often_than_it_should() {
        let file = TestCursorFile::new("looks", None);
        let mut source = source_with(&file.0);
        source.look_interval = Duration::from_millis(100);
        open_empty_journal(&mut source, &file);
        let mut polls = 0;
        let mut peek = source.peek_batch();
        let counted = std::future::poll_fn(|context| {
            polls += 1;
            peek.as_mut().poll(context)
        });
        assert!(hangs(counted).await, "a batch of an empty journal");
        assert!(polls < 20, "the source woke up {polls} times in 300 ms");
    }

    /// Gives `source` a journal without entries, in the directory of `file`.
    fn open_empty_journal(source: &mut JournaldSource, file: &TestCursorFile) {
        let dir = file.0.parent().unwrap().join("empty");
        std::fs::create_dir(&dir).unwrap();
        let journal = OpenDirectoryOptions::default()
            .open_directory(dir.to_str().unwrap())
            .unwrap();
        (source.async_fd, source.journal) = watch_journal(journal).unwrap();
    }

    #[tokio::test]
    async fn start_with_an_empty_journal_keeps_its_time_and_no_cursor() {
        for saved in [None, Some("garbage")] {
            let file = TestCursorFile::new("empty-start", saved);
            let mut source = source_with(&file.0);
            open_empty_journal(&mut source, &file);
            let before = SystemTime::now();
            source.position_to_start().await.unwrap();
            let empty_at = source.empty_at.expect("the time of the start");
            assert!(before <= empty_at && empty_at <= SystemTime::now());
            assert_eq!(source.last_acked, None, "after a start with {saved:?}");
        }
    }

    #[tokio::test]
    async fn source_that_began_with_an_empty_journal_goes_on_from_that_time() {
        let Some((oldest, _)) = two_oldest_cursors() else {
            eprintln!("skipped: no readable system journal");
            return;
        };
        let file = TestCursorFile::new("empty-at", None);
        let mut source = source_with(&file.0);
        source.empty_at = Some(UNIX_EPOCH);
        let batch = tokio::time::timeout(Duration::from_secs(5), source.peek_batch())
            .await
            .expect("the source doesn't read what was logged since")
            .unwrap()
            .unwrap();
        assert_eq!(batch.end_cursor, oldest);
    }
}
