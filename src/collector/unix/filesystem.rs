use std::collections::{HashMap, HashSet};
use std::future::poll_fn;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use procfs::ProcResult;
use procfs::process::MountInfo;
use regex::Regex;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::collector::families::{
    NODE_FILESYSTEM_AVAIL_BYTES, NODE_FILESYSTEM_DEVICE_ERROR, NODE_FILESYSTEM_FILES,
    NODE_FILESYSTEM_FILES_FREE, NODE_FILESYSTEM_FREE_BYTES, NODE_FILESYSTEM_READONLY,
    NODE_FILESYSTEM_SIZE_BYTES,
};
use crate::collector::label_cache::LabelCache;
use crate::collector::unix::reader::Reader;
use crate::error::{Error, Result};
use crate::signal::{Labels, Metric};

const IGNORED_FS_TYPES: &[&str] = &[
    "sysfs",
    "proc",
    "devtmpfs",
    "devpts",
    "tmpfs",
    "securityfs",
    "cgroup",
    "cgroup2",
    "pstore",
    "debugfs",
    "hugetlbfs",
    "mqueue",
    "configfs",
    "fusectl",
    "tracefs",
    "bpf",
    "nsfs",
    "ramfs",
    "rpc_pipefs",
    "nfsd",
    "efivarfs",
    "autofs",
    "binfmt_misc",
    "overlay",
    "squashfs",
    "erofs",
    "iso9660",
    "selinuxfs",
];

/// How many calls of `statvfs` a collection waits for at a time. Each one
/// takes a thread of tokio's pool, and those of a host with hundreds of
/// mounts would leave none for the lookups of host names.
const CALLS_AT_A_TIME: usize = 16;

/// The size and the free space of a filesystem, in bytes and in inodes.
struct Usage {
    size: f64,
    free: f64,
    available: f64,
    files: f64,
    files_free: f64,
}

async fn statvfs(path: PathBuf) -> nix::Result<Usage> {
    let call = tokio::task::spawn_blocking(move || {
        let stat = nix::sys::statvfs::statvfs(&path)?;
        let frsize = stat.fragment_size() as f64;
        Ok(Usage {
            size: stat.blocks() as f64 * frsize,
            free: stat.blocks_free() as f64 * frsize,
            available: stat.blocks_available() as f64 * frsize,
            files: stat.files() as f64,
            files_free: stat.files_free() as f64,
        })
    });
    call.await.unwrap_or(Err(nix::Error::EIO))
}

type Statvfs =
    Arc<dyn Fn(PathBuf) -> Pin<Box<dyn Future<Output = nix::Result<Usage>> + Send>> + Send + Sync>;

/// A mount by all that tells it from another one. The kernel gives the ID of
/// a mount that is gone out again, and the device number of a network
/// filesystem too.
#[derive(Clone, PartialEq, Eq, Hash)]
struct MountKey {
    id: i32,
    device: String,
    fs_type: String,
    source: Option<String>,
    mount_point: PathBuf,
}

fn key(mount: &MountInfo) -> MountKey {
    MountKey {
        id: mount.mnt_id,
        device: mount.majmin.clone(),
        fs_type: mount.fs_type.clone(),
        source: mount.mount_source.clone(),
        mount_point: mount.mount_point.clone(),
    }
}

struct Reply {
    usage: nix::Result<Usage>,
    took: Duration,
}

struct Call {
    reply: JoinHandle<Reply>,
    /// How long a collection had for the mount: the one that waited for it,
    /// or a later one that had more time.
    patience: Duration,
    /// Whether the log has said that the mount doesn't answer in time, and
    /// not yet that it does again.
    late: bool,
}

/// The calls of `statvfs` that a collector has in flight, one at most for
/// each mount, as one blocks for as long as the server of a network mount
/// doesn't answer. They outlive the collection that starts them, so that the
/// threads they hold are at most one for each mount that doesn't answer in
/// time, and `CALLS_AT_A_TIME` more during a collection.
struct StatvfsCalls {
    collector: String,
    statvfs: Statvfs,
    calls: HashMap<MountKey, Call>,
}

impl StatvfsCalls {
    /// No calls yet, for the collector with the name `collector` in the log.
    fn new(collector: &str) -> Self {
        Self {
            collector: collector.to_string(),
            statvfs: Arc::new(|path| Box::pin(statvfs(path))),
            calls: HashMap::new(),
        }
    }

    /// Each of `mounts` with its usage, or without one if its `statvfs`
    /// fails or hasn't returned by `end`, where the collection stops waiting.
    /// After that, no collection waits for the mount: each one reports what
    /// its last call has given since the one before, and starts the next,
    /// until a call takes no more than half the time that a collection has
    /// for the mount. The log says that the mount answers in time again once
    /// a collection has waited for it and got its usage.
    async fn usage(
        &mut self,
        mut mounts: Vec<MountInfo>,
        end: Instant,
    ) -> Vec<(MountInfo, Option<Usage>)> {
        let present: HashSet<MountKey> = mounts.iter().map(key).collect();
        self.calls
            .retain(|key, call| present.contains(key) || !call.reply.is_finished());

        // The mounts of one server are side by side, so that when more hang
        // with it than a collection waits for at a time, only those sorted
        // after them aren't asked before its end.
        mounts.sort_by_cached_key(|mount| {
            let source = mount.mount_source.clone();
            (mount.fs_type.clone(), source, mount.mount_point.clone())
        });

        let mut usages: HashMap<MountKey, Usage> = HashMap::new();
        // The late mounts to wait for again, with the patience for each.
        let mut again: HashMap<MountKey, Duration> = HashMap::new();
        for mount in &mounts {
            let key = key(mount);
            let Some(call) = self.calls.get_mut(&key) else {
                continue;
            };
            if call.reply.is_finished() {
                let (patience, late) = (call.patience, call.late);
                // An error, such as that of a soft NFS mount after its
                // retries, doesn't tell that the next call returns in time.
                let mut is_fast = false;
                if let Ok(Reply {
                    usage: Ok(usage),
                    took,
                }) = (&mut call.reply).await
                {
                    usages.insert(key.clone(), usage);
                    is_fast = took <= patience / 2;
                }
                if is_fast {
                    self.calls.remove(&key);
                    if late {
                        again.insert(key, patience);
                    }
                    continue;
                }
                self.start(mount, patience, late);
            }
            self.say_late(mount);
        }

        let mut rest = mounts.iter();
        let mut waiting: Vec<&MountInfo> = Vec::new();
        loop {
            while waiting.len() < CALLS_AT_A_TIME
                && let patience = end.saturating_duration_since(Instant::now())
                && !patience.is_zero()
                && let Some(mount) = rest.next()
            {
                let key = key(mount);
                if let Some(call) = self.calls.get_mut(&key) {
                    call.patience = call.patience.max(patience);
                } else {
                    self.start(mount, patience, again.remove(&key).is_some());
                    waiting.push(mount);
                }
            }
            if waiting.is_empty() {
                break;
            }
            let Ok((at, call, usage)) = timeout_at(end, self.first_reply(&waiting)).await else {
                break;
            };
            let mount = waiting.swap_remove(at);
            if let Some(usage) = usage {
                usages.insert(key(mount), usage);
                if call.late {
                    tracing::info!(
                        collector = %self.collector,
                        mountpoint = mount.mount_point.to_str(),
                        "filesystem answers in time again"
                    );
                }
            } else {
                usages.remove(&key(mount));
                if call.late {
                    self.start(mount, call.patience, true);
                }
            }
        }
        for mount in waiting {
            self.say_late(mount);
        }
        for mount in rest {
            if let Some(patience) = again.remove(&key(mount)) {
                self.start(mount, patience, true);
            }
        }
        let with_usage = |mount| {
            let usage = usages.remove(&key(&mount));
            (mount, usage)
        };
        mounts.into_iter().map(with_usage).collect()
    }

    /// The place in `waiting` of a mount whose call has returned, with the
    /// call, and the usage if it succeeded. Waits for the first one that
    /// returns.
    async fn first_reply(&mut self, waiting: &[&MountInfo]) -> (usize, Call, Option<Usage>) {
        let keys: Vec<MountKey> = waiting.iter().map(|mount| key(mount)).collect();
        poll_fn(|cx| {
            for (at, key) in keys.iter().enumerate() {
                if let Some(call) = self.calls.get_mut(key)
                    && let Poll::Ready(reply) = Pin::new(&mut call.reply).poll(cx)
                    && let Some(call) = self.calls.remove(key)
                {
                    let usage = reply.ok().and_then(|reply| reply.usage.ok());
                    return Poll::Ready((at, call, usage));
                }
            }
            Poll::Pending
        })
        .await
    }

    fn start(&mut self, mount: &MountInfo, patience: Duration, late: bool) {
        let usage = (self.statvfs)(mount.mount_point.clone());
        let reply = tokio::spawn(async move {
            let started = Instant::now();
            let usage = usage.await;
            Reply {
                usage,
                took: started.elapsed(),
            }
        });
        let call = Call {
            reply,
            patience,
            late,
        };
        self.calls.insert(key(mount), call);
    }

    fn say_late(&mut self, mount: &MountInfo) {
        if let Some(call) = self.calls.get_mut(&key(mount))
            && !call.late
        {
            call.late = true;
            tracing::warn!(
                collector = %self.collector,
                mountpoint = mount.mount_point.to_str(),
                "filesystem doesn't answer in time, not waited for until it does"
            );
        }
    }
}

/// The mounted filesystems that a collector reports.
pub struct Filesystems {
    mounts: Reader<Vec<MountInfo>>,
    calls: StatvfsCalls,
    cache: LabelCache,
}

impl Filesystems {
    /// The filesystems with a mount point that `mount_filter` takes and a
    /// type that `type_filter` does, for the collector with the name
    /// `collector` in the log.
    pub fn new(
        collector: &str,
        cache: LabelCache,
        mount_filter: Regex,
        type_filter: Regex,
        dedupe_devices: bool,
    ) -> Self {
        let mounts = move || {
            // /proc/self/mountinfo carries the per-mount root and major:minor
            // that /proc/mounts lacks — both are required to identify bind
            // mounts.
            let table = std::fs::read("/proc/self/mountinfo")
                .map_err(|e| Error::Collector(format!("filesystem: {e}")))?;
            let mounts =
                parse_mounts(&table).map_err(|e| Error::Collector(format!("filesystem: {e}")))?;
            Ok(reported_mounts(
                mounts,
                &mount_filter,
                &type_filter,
                dedupe_devices,
            ))
        };
        Self {
            mounts: Reader::new(mounts),
            calls: StatvfsCalls::new(collector),
            cache,
        }
    }

    /// Whether the table of the mounts isn't being read for an earlier
    /// collection.
    pub fn is_free(&mut self) -> bool {
        self.mounts.is_free()
    }

    /// The metrics of the filesystems, with the usage of those that have
    /// answered by `end`, or `None` if the table of the mounts isn't read by
    /// then.
    pub async fn collect(&mut self, end: Instant) -> Option<Result<Vec<Metric>>> {
        let mounts = match timeout_at(end, self.mounts.read()).await {
            Ok(Ok(mounts)) => mounts,
            Ok(Err(error)) => return Some(Err(error)),
            Err(_) => return None,
        };
        let mut metrics = Vec::new();
        for (mount, usage) in self.calls.usage(mounts, end).await {
            let mountpoint = match mount.mount_point.to_str() {
                Some(s) => s.to_string(),
                None => continue,
            };
            let device = mount.mount_source.clone().unwrap_or_default();

            let mut labels = Labels::new();
            labels.insert("device".into(), device);
            labels.insert("mountpoint".into(), mountpoint);
            labels.insert("fstype".into(), mount.fs_type.clone());
            let labels = self.cache.intern(labels);

            let flag = |on: bool| if on { 1.0 } else { 0.0 };
            let readonly = flag(is_read_only(&mount));
            metrics.push(NODE_FILESYSTEM_READONLY.sample(readonly, labels.clone()));
            let error = flag(usage.is_none());
            metrics.push(NODE_FILESYSTEM_DEVICE_ERROR.sample(error, labels.clone()));
            let Some(usage) = usage else {
                continue;
            };
            metrics.push(NODE_FILESYSTEM_SIZE_BYTES.sample(usage.size, labels.clone()));
            metrics.push(NODE_FILESYSTEM_FREE_BYTES.sample(usage.free, labels.clone()));
            metrics.push(NODE_FILESYSTEM_AVAIL_BYTES.sample(usage.available, labels.clone()));
            metrics.push(NODE_FILESYSTEM_FILES.sample(usage.files, labels.clone()));
            metrics.push(NODE_FILESYSTEM_FILES_FREE.sample(usage.files_free, labels));
        }
        self.cache.end_collection();
        Some(Ok(metrics))
    }
}

/// Whether the filesystem of `mount` is read-only. The options of the mount
/// itself don't tell: systemd's `ProtectSystem=strict` has every mount
/// read-only for ferrometer. ext4 of Linux 6.15 and later stays `rw` after an
/// error, and shows `emergency_ro` beside it.
fn is_read_only(mount: &MountInfo) -> bool {
    ["ro", "emergency_ro"]
        .iter()
        .any(|option| mount.super_options.contains_key(*option))
}

/// The mounts of `table`, in the form of `/proc/self/mountinfo`, without those
/// whose mount point or source isn't UTF-8, which no label can hold.
fn parse_mounts(table: &[u8]) -> ProcResult<Vec<MountInfo>> {
    table
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .filter(|line| {
            let mut fields = line.split(|byte| *byte == b' ');
            let mount_point = fields.nth(4);
            let source = fields.skip_while(|field| *field != b"-").nth(2);
            [mount_point, source]
                .into_iter()
                .flatten()
                .all(|field| str::from_utf8(field).is_ok())
        })
        .map(|line| MountInfo::from_line(&String::from_utf8_lossy(line)))
        .collect()
}

fn reported_mounts(
    mounts: impl IntoIterator<Item = MountInfo>,
    mount_filter: &Regex,
    type_filter: &Regex,
    dedupe_devices: bool,
) -> Vec<MountInfo> {
    let mut candidates: Vec<MountInfo> = mounts
        .into_iter()
        .map(|m| MountInfo {
            mount_point: unescape(&m.mount_point.to_string_lossy()).into(),
            mount_source: m.mount_source.as_deref().map(unescape),
            ..m
        })
        .filter(|m| !IGNORED_FS_TYPES.contains(&m.fs_type.as_str()))
        .filter(|m| type_filter.is_match(&m.fs_type))
        .filter(|m| {
            m.mount_point
                .to_str()
                .is_some_and(|s| mount_filter.is_match(s))
        })
        .collect();

    if dedupe_devices {
        let mut by_dev: HashMap<String, MountInfo> = HashMap::new();
        for m in candidates {
            match by_dev.get(&m.majmin) {
                Some(existing) if !is_more_canonical(&m, existing) => {}
                _ => {
                    by_dev.insert(m.majmin.clone(), m);
                }
            }
        }
        candidates = by_dev.into_values().collect();
    }

    candidates
}

/// Decodes the octal escapes, such as `\040` for a space, that the kernel
/// writes in the fields of `/proc/self/mountinfo` and procfs leaves in them.
fn unescape(field: &str) -> String {
    let mut decoded = String::with_capacity(field.len());
    let mut rest = field;
    while let Some(at) = rest.find('\\') {
        decoded.push_str(&rest[..at]);
        let code = rest
            .get(at + 1..at + 4)
            .and_then(|digits| u8::from_str_radix(digits, 8).ok())
            .filter(u8::is_ascii);
        match code {
            Some(byte) => {
                decoded.push(byte.into());
                rest = &rest[at + 4..];
            }
            None => {
                decoded.push('\\');
                rest = &rest[at + 1..];
            }
        }
    }
    decoded.push_str(rest);
    decoded
}

// Among mounts sharing a major:minor, the entry with root="/" is the actual
// filesystem mount and the others are bind mounts of subtrees. Ties (whole-fs
// binds, btrfs subvolumes) break by lexicographic mount_point so the choice
// is stable across runs regardless of mount ordering.
fn is_more_canonical(candidate: &MountInfo, current: &MountInfo) -> bool {
    let cand_root = candidate.root == "/";
    let curr_root = current.root == "/";
    match (cand_root, curr_root) {
        (true, false) => true,
        (false, true) => false,
        _ => candidate.mount_point < current.mount_point,
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Mutex;

    use tokio::sync::Notify;

    use super::*;
    use crate::collector::Collector;
    use crate::collector::families::{self, Family, NODE_LOAD1};
    use crate::collector::unix::{Source, SubCollector, UnixCollector};
    use crate::journal_log;

    fn reported(mountinfo: &str) -> Vec<MountInfo> {
        let mounts = mountinfo.lines().map(|l| MountInfo::from_line(l).unwrap());
        let all = Regex::new("").unwrap();
        let mut reported = reported_mounts(mounts, &all, &all, true);
        reported.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
        reported
    }

    #[test]
    fn leaves_out_read_only_images_and_selinuxfs() {
        let reported = reported(
            "29 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw
101 29 7:0 / /snap/core22/1 ro,nodev shared:2 - squashfs /dev/loop0 ro
102 29 7:1 / /mnt/image ro - erofs /dev/loop1 ro
103 29 11:0 / /media/cdrom ro - iso9660 /dev/sr0 ro
104 29 0:20 / /sys/fs/selinux rw - selinuxfs selinuxfs rw",
        );
        let types: Vec<&str> = reported.iter().map(|m| m.fs_type.as_str()).collect();
        assert_eq!(types, ["ext4"]);
    }

    #[test]
    fn decodes_the_mount_point_and_the_source() {
        let reported = reported(r"30 29 0:50 / /mnt/my\040disk rw - cifs //nas/shared\040files rw");
        assert_eq!(reported[0].mount_point.to_str(), Some("/mnt/my disk"));
        assert_eq!(
            reported[0].mount_source.as_deref(),
            Some("//nas/shared files")
        );
    }

    #[test]
    fn leaves_out_only_the_mounts_with_a_name_that_is_not_utf_8() {
        let table = b"29 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw
30 29 8:1 / /mnt/caf\xe9 rw - ext4 /dev/sda1 rw
31 29 8:2 / /mnt/caf\xc3\xa9 rw master:1 - ext4 /dev/sdb1 rw
32 29 0:50 / /mnt/share rw - cifs //nas/caf\xe9 rw
33 29 8:3 /caf\xe9 /srv rw - ext4 /dev/sdc1 rw
";
        let mounts = parse_mounts(table).unwrap();
        let mount_points: Vec<&str> = mounts
            .iter()
            .map(|mount| mount.mount_point.to_str().unwrap())
            .collect();
        assert_eq!(mount_points, ["/", "/mnt/caf\u{e9}", "/srv"]);

        let malformed = b"29 1 259:2 / / rw,relatime shared:1 - ext4 /dev/sda1 rw\n30 29\n";
        assert!(parse_mounts(malformed).is_err());
    }

    #[test]
    fn matches_the_mount_points_as_decoded() {
        let line = r"30 29 8:1 / /mnt/my\040disk rw - ext4 /dev/sda1 rw";
        let mounts = [MountInfo::from_line(line).unwrap()];
        let mount_filter = Regex::new("^/mnt/my disk$").unwrap();
        let all = Regex::new("").unwrap();
        assert_eq!(reported_mounts(mounts, &mount_filter, &all, true).len(), 1);
    }

    #[test]
    fn unescapes_each_escape_once() {
        assert_eq!(unescape(r"/a\011b\012c\134d\043"), "/a\tb\nc\\d#");
        assert_eq!(unescape(r"/a\134040b"), r"/a\040b");
        assert_eq!(unescape(r"/caf\é\04"), r"/caf\é\04");
        assert_eq!(unescape("/mnt/plain"), "/mnt/plain");
    }

    /// The time between two collections, and how long one takes at most.
    const INTERVAL: Duration = Duration::from_secs(15);
    const RUNTIME: Duration = Duration::from_secs(5);

    #[derive(Clone, Copy)]
    enum Answer {
        Usage,
        Error,
        Never,
        /// The usage, so many seconds after the call.
        After(u64),
        /// The usage, after the first number of seconds for every odd call
        /// and after the second for every even one.
        Alternates(u64, u64),
    }

    /// A stand-in for `statvfs` that gives the usage of every mount point
    /// that has no other answer in `answers`, and keeps the calls. The
    /// number of inodes is the number of the call for the mount point.
    #[derive(Default)]
    struct StandIn {
        answers: Mutex<HashMap<PathBuf, Answer>>,
        calls: Mutex<Vec<PathBuf>>,
        changed: Notify,
    }

    impl StandIn {
        async fn statvfs(&self, path: PathBuf) -> nix::Result<Usage> {
            let called = Instant::now();
            self.calls.lock().unwrap().push(path.clone());
            let call = self.calls_for(path.to_str().unwrap());
            loop {
                let changed = self.changed.notified();
                let answer = self.answers.lock().unwrap().get(&path).copied();
                let seconds = match answer.unwrap_or(Answer::Usage) {
                    Answer::Usage => break,
                    Answer::Error => return Err(nix::Error::EIO),
                    Answer::Never => {
                        changed.await;
                        continue;
                    }
                    Answer::After(seconds) => seconds,
                    Answer::Alternates(odd, even) => [even, odd][call % 2],
                };
                let returns = called + Duration::from_secs(seconds);
                if timeout_at(returns, changed).await.is_err() {
                    break;
                }
            }
            Ok(Usage {
                size: 4.0,
                free: 3.0,
                available: 2.0,
                files: call as f64,
                files_free: 0.0,
            })
        }

        fn calls_for(&self, mount_point: &str) -> usize {
            let calls = self.calls.lock().unwrap();
            let path = Path::new(mount_point);
            calls.iter().filter(|call| *call == path).count()
        }
    }

    fn mount(id: i32, fs_type: &str, source: &str, mount_point: &str) -> MountInfo {
        let line = format!("{id} 1 0:{id} / {mount_point} rw - {fs_type} {source} rw");
        MountInfo::from_line(&line).unwrap()
    }

    /// A host with the mounts in `mounts`, in a time that is paused.
    struct Host {
        mounts: Vec<MountInfo>,
        stand_in: Arc<StandIn>,
        calls: StatvfsCalls,
        /// How long the last collection took.
        took: Duration,
    }

    impl Host {
        /// A host with a mount of a server at each of `mount_points`.
        fn new(mount_points: &[&str]) -> Self {
            let mounts = (1..).zip(mount_points);
            Self::of(
                mounts
                    .map(|(id, mount_point)| mount(id, "nfs4", "nas:/", mount_point))
                    .collect(),
            )
        }

        fn of(mounts: Vec<MountInfo>) -> Self {
            let stand_in = Arc::new(StandIn::default());
            let mut calls = StatvfsCalls::new("system");
            calls.statvfs = {
                let stand_in = stand_in.clone();
                Arc::new(move |path| {
                    let stand_in = stand_in.clone();
                    Box::pin(async move { stand_in.statvfs(path).await })
                })
            };
            Self {
                mounts,
                stand_in,
                calls,
                took: Duration::ZERO,
            }
        }

        /// The filesystems of a collector on the host, which takes its calls.
        fn filesystems(&mut self) -> Filesystems {
            let mounts = self.mounts.clone();
            Filesystems {
                mounts: Reader::new(move || Ok(mounts.clone())),
                calls: std::mem::replace(&mut self.calls, StatvfsCalls::new("system")),
                cache: LabelCache::new(Labels::new()),
            }
        }

        /// Has every call for `mount_point` give `answer`, those in flight
        /// too, and lets the ones return that do.
        async fn answer(&self, mount_point: &str, answer: Answer) {
            let answers = &self.stand_in.answers;
            answers.lock().unwrap().insert(mount_point.into(), answer);
            self.stand_in.changed.notify_waiters();
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        fn calls_in_flight(&self) -> usize {
            let calls = self.calls.calls.values();
            calls.filter(|call| !call.reply.is_finished()).count()
        }

        /// The mount points whose usage a collection reports, each with the
        /// number of the call that gave it, once the next one is due.
        async fn usages(&mut self) -> Vec<(String, usize)> {
            let started = Instant::now();
            let collection = self.calls.usage(self.mounts.clone(), started + RUNTIME);
            let usages = collection.await;
            self.took = started.elapsed();
            assert!(
                self.took <= RUNTIME + Duration::from_millis(1),
                "takes {:?}",
                self.took
            );
            assert_eq!(usages.len(), self.mounts.len(), "mounts with or without");
            let mut usages: Vec<(String, usize)> = usages
                .into_iter()
                .filter_map(|(mount, usage)| {
                    let mount_point = mount.mount_point.to_str().unwrap();
                    Some((mount_point.into(), usage?.files as usize))
                })
                .collect();
            usages.sort();
            tokio::time::sleep_until(started + INTERVAL).await;
            usages
        }

        /// The mount points whose usage a collection reports.
        async fn collect(&mut self) -> Vec<String> {
            let usages = self.usages().await.into_iter();
            usages.map(|(mount_point, _)| mount_point).collect()
        }

        /// The call for `mount_point` whose usage each of `collections`
        /// reports, while each reports that of `/`.
        async fn calls_reported(
            &mut self,
            mount_point: &str,
            collections: usize,
        ) -> Vec<Option<usize>> {
            let mut reported = Vec::new();
            for _ in 0..collections {
                let usages: HashMap<String, usize> = self.usages().await.into_iter().collect();
                let root = self.stand_in.calls_for("/");
                assert_eq!(usages.get("/"), Some(&root), "the usage of /");
                reported.push(usages.get(mount_point).copied());
            }
            reported
        }
    }

    /// The lines of the log of `test` about the filesystems, without the
    /// module that each one names.
    fn log_of(test: impl Future<Output = ()>) -> Vec<String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let log = journal_log::logged(|| runtime.block_on(test));
        log.lines()
            .map(|line| line.replace("ferrometer::collector::unix::filesystem: ", ""))
            .collect()
    }

    fn doesnt_answer(mount_point: &str) -> String {
        format!(
            "<4>filesystem doesn't answer in time, not waited for until it does \
             collector=system mountpoint=\"{mount_point}\""
        )
    }

    fn answers_again(mount_point: &str) -> String {
        format!("<6>filesystem answers in time again collector=system mountpoint=\"{mount_point}\"")
    }

    #[test]
    fn leaves_out_a_mount_that_hangs_until_its_call_returns() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup", "/srv"]);
            assert_eq!(host.collect().await, ["/", "/mnt/backup", "/srv"]);

            host.answer("/mnt/backup", Answer::Never).await;
            assert_eq!(host.collect().await, ["/", "/srv"]);
            assert!(host.took >= RUNTIME, "doesn't wait: {:?}", host.took);
            for _ in 0..3 {
                assert_eq!(host.collect().await, ["/", "/srv"]);
                assert_eq!(host.took, Duration::ZERO, "waits for a mount that hangs");
            }

            host.answer("/mnt/backup", Answer::Usage).await;
            let calls = host.stand_in.calls_for("/mnt/backup");
            assert_eq!(calls, 2, "calls for the mount");
            for _ in 0..3 {
                assert_eq!(host.collect().await, ["/", "/mnt/backup", "/srv"]);
            }
        });
        let expected = [doesnt_answer("/mnt/backup"), answers_again("/mnt/backup")];
        assert_eq!(log, expected);
    }

    #[test]
    fn reports_a_mount_that_answers_after_the_end_one_collection_behind() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/slow", "/srv"]);
            host.answer("/mnt/slow", Answer::After(7)).await;
            assert_eq!(host.calls_reported("/mnt/slow", 1).await, [None]);
            for call in 1..5 {
                let reported = host.calls_reported("/mnt/slow", 1).await;
                assert_eq!(reported, [Some(call)]);
                assert_eq!(host.took, Duration::ZERO, "waits for a slow mount");
                let calls = host.stand_in.calls_for("/mnt/slow");
                assert_eq!(calls, call + 1, "calls for the mount");
            }
        });
        assert_eq!(log, [doesnt_answer("/mnt/slow")]);
    }

    #[test]
    fn reports_each_usage_of_a_mount_slower_than_the_interval_once() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/slow"]);
            host.answer("/mnt/slow", Answer::After(20)).await;
            assert_eq!(
                host.calls_reported("/mnt/slow", 7).await,
                [None, None, Some(1), None, Some(2), None, Some(3)]
            );
            assert_eq!(host.took, Duration::ZERO, "waits for a slow mount");
        });
        assert_eq!(log, [doesnt_answer("/mnt/slow")]);
    }

    /// At 3 seconds the mount answers before the end of a collection, but
    /// not by enough for one to wait for it again.
    #[test]
    fn waits_again_for_a_mount_once_it_is_fast() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/slow"]);
            for first in [1, 11] {
                host.answer("/mnt/slow", Answer::After(7)).await;
                let reported = host.calls_reported("/mnt/slow", 3).await;
                assert_eq!(reported, [None, Some(first), Some(first + 1)]);

                host.answer("/mnt/slow", Answer::After(3)).await;
                let reported = host.calls_reported("/mnt/slow", 4).await;
                assert_eq!(reported, [2, 3, 4, 5].map(|call| Some(first + call)));
                assert_eq!(host.took, Duration::ZERO, "waits for a slow mount");

                host.answer("/mnt/slow", Answer::After(2)).await;
                let reported = host.calls_reported("/mnt/slow", 3).await;
                assert_eq!(reported, [6, 8, 9].map(|call| Some(first + call)));
                assert_eq!(host.took.as_secs(), 2, "doesn't wait for a fast mount");
            }
        });
        let episode = [doesnt_answer("/mnt/slow"), answers_again("/mnt/slow")];
        assert_eq!(log, [episode.clone(), episode].concat());
    }

    #[test]
    fn waits_for_a_mount_that_answers_before_the_end() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/slow"]);
            host.answer("/mnt/slow", Answer::After(4)).await;
            assert_eq!(
                host.calls_reported("/mnt/slow", 3).await,
                [Some(1), Some(2), Some(3)]
            );
        });
        assert!(log.is_empty(), "{log:?}");
    }

    /// Each of the mounts answers in less than half the time of a collection,
    /// but the last one is asked when most of it is over.
    #[test]
    fn keeps_to_one_way_with_a_mount_that_is_asked_late() {
        let mount_points: Vec<String> = (10..43).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        let log = log_of(async {
            let mut host = Host::new(&mount_points);
            for mount_point in &mount_points {
                host.answer(mount_point, Answer::After(2)).await;
            }
            assert_eq!(host.collect().await, mount_points[..32]);
            for _ in 0..4 {
                assert_eq!(host.collect().await, mount_points);
                assert_eq!(host.took.as_secs(), 4, "waits for the last mount");
            }
        });
        assert_eq!(log, [doesnt_answer("/mnt/42")]);
    }

    /// The last mount is asked late in one collection alone.
    #[test]
    fn waits_again_for_a_mount_once_there_is_time_for_it() {
        let mount_points: Vec<String> = (10..27).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        let log = log_of(async {
            let mut host = Host::new(&mount_points);
            for mount_point in &mount_points[..16] {
                host.answer(mount_point, Answer::After(4)).await;
            }
            host.answer("/mnt/26", Answer::After(2)).await;
            assert_eq!(host.collect().await, mount_points[..16]);

            for mount_point in &mount_points[..16] {
                host.answer(mount_point, Answer::Usage).await;
            }
            for waits in [0, 2, 2] {
                assert_eq!(host.collect().await, mount_points);
                assert_eq!(host.took.as_secs(), waits, "waits for the last mount");
            }
        });
        assert_eq!(log, [doesnt_answer("/mnt/26"), answers_again("/mnt/26")]);
    }

    /// Every second call is fast, so a collection waits for the next one,
    /// which is slow.
    #[test]
    fn reports_a_fast_call_when_the_next_one_is_slow() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/slow"]);
            host.answer("/mnt/slow", Answer::Alternates(7, 1)).await;
            assert_eq!(
                host.calls_reported("/mnt/slow", 7).await,
                [None, Some(1), Some(2), Some(3), Some(4), Some(5), Some(6)]
            );
            assert_eq!(host.took, RUNTIME, "doesn't wait after a fast call");
        });
        assert_eq!(log, [doesnt_answer("/mnt/slow")]);
    }

    /// A collection waits for the mount after a fast call, and gets an error.
    #[test]
    fn reports_no_usage_when_the_next_call_fails() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::After(7)).await;
            let reported = host.calls_reported("/mnt/backup", 1).await;
            assert_eq!(reported, [None]);
            host.answer("/mnt/backup", Answer::Usage).await;
            let reported = host.calls_reported("/mnt/backup", 1).await;
            assert_eq!(reported, [Some(1)]);

            host.answer("/mnt/backup", Answer::Error).await;
            let reported = host.calls_reported("/mnt/backup", 2).await;
            assert_eq!(reported, [None, None]);

            host.answer("/mnt/backup", Answer::Usage).await;
            let reported = host.calls_reported("/mnt/backup", 3).await;
            assert_eq!(reported, [None, Some(7), Some(8)]);
        });
        let expected = [doesnt_answer("/mnt/backup"), answers_again("/mnt/backup")];
        assert_eq!(log, expected);
    }

    /// The last mount has answered fast, and 16 that hang keep a collection
    /// from asking it again.
    #[test]
    fn keeps_what_it_knows_of_a_fast_mount_that_is_not_asked() {
        let mount_points: Vec<String> = (10..27).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        let log = log_of(async {
            let mut host = Host::new(&mount_points);
            host.answer("/mnt/26", Answer::After(7)).await;
            assert_eq!(host.collect().await, mount_points[..16]);
            host.answer("/mnt/26", Answer::Usage).await;
            assert_eq!(host.collect().await, mount_points);

            for mount_point in &mount_points[..16] {
                host.answer(mount_point, Answer::Never).await;
            }
            for _ in 0..2 {
                assert_eq!(host.collect().await, ["/mnt/26"]);
            }
        });
        assert_eq!(log[0], doesnt_answer("/mnt/26"));
        assert_eq!(log[17..], [answers_again("/mnt/26")]);
    }

    #[test]
    fn leaves_out_a_mount_whose_call_fails_after_it_hung_until_one_succeeds() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            for _ in 0..2 {
                assert_eq!(host.collect().await, ["/"]);
            }

            host.answer("/mnt/backup", Answer::Error).await;
            host.answer("/mnt/backup", Answer::Never).await;
            for _ in 0..3 {
                assert_eq!(host.collect().await, ["/"]);
                assert_eq!(host.took, Duration::ZERO, "waits after an error");
            }

            host.answer("/mnt/backup", Answer::Usage).await;
            let calls = host.stand_in.calls_for("/mnt/backup");
            assert_eq!(calls, 2, "calls for the mount");
            for _ in 0..2 {
                assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
            }
        });
        let expected = [doesnt_answer("/mnt/backup"), answers_again("/mnt/backup")];
        assert_eq!(log, expected);
    }

    /// Every call fails between two collections.
    #[test]
    fn waits_for_no_mount_whose_call_failed_after_its_collection() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            assert_eq!(host.collect().await, ["/"]);
            for _ in 0..3 {
                host.answer("/mnt/backup", Answer::Error).await;
                host.answer("/mnt/backup", Answer::Never).await;
                assert_eq!(host.collect().await, ["/"]);
                assert_eq!(host.took, Duration::ZERO, "waits after an error");
            }
            host.answer("/mnt/backup", Answer::Usage).await;
            assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
        });
        assert_eq!(log, [doesnt_answer("/mnt/backup")]);
    }

    #[test]
    fn asks_a_new_mount_in_the_place_of_one_that_hangs() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            assert_eq!(host.collect().await, ["/"]);

            host.mounts[1].mnt_id = 3;
            assert_eq!(host.collect().await, ["/"]);
            let calls = host.stand_in.calls_for("/mnt/backup");
            assert_eq!(calls, 2, "calls for both mounts");

            host.answer("/mnt/backup", Answer::Usage).await;
            for _ in 0..2 {
                assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
            }
            assert_eq!(host.calls.calls.len(), 0, "calls kept after they returned");
        });
        let hangs = doesnt_answer("/mnt/backup");
        assert_eq!(log, [hangs.clone(), hangs, answers_again("/mnt/backup")]);
    }

    /// The new mount has the ID and the mount point of the one that is gone,
    /// whose call has returned.
    #[test]
    fn reports_no_usage_of_the_mount_that_was_there_before() {
        for new in [
            mount(2, "nfs4", "backup:/", "/mnt/slow"),
            mount(2, "cifs", "nas:/", "/mnt/slow"),
            MountInfo {
                majmin: "0:3".into(),
                ..mount(2, "nfs4", "nas:/", "/mnt/slow")
            },
        ] {
            let log = log_of(async {
                let mut host = Host::new(&["/", "/mnt/slow"]);
                host.answer("/mnt/slow", Answer::After(7)).await;
                assert_eq!(host.calls_reported("/mnt/slow", 1).await, [None]);

                host.mounts[1] = new.clone();
                host.answer("/mnt/slow", Answer::Usage).await;
                let reported = host.calls_reported("/mnt/slow", 2).await;
                assert_eq!(reported, [Some(2), Some(3)], "{new:?}");
            });
            assert_eq!(log, [doesnt_answer("/mnt/slow")], "{new:?}");
        }
    }

    #[test]
    fn starts_no_second_call_for_a_mount_that_is_back_while_it_hangs() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            assert_eq!(host.collect().await, ["/"]);

            let mount = host.mounts.pop().unwrap();
            assert_eq!(host.collect().await, ["/"]);
            host.mounts.push(mount);
            assert_eq!(host.collect().await, ["/"]);

            host.answer("/mnt/backup", Answer::Usage).await;
            let calls = host.stand_in.calls_for("/mnt/backup");
            assert_eq!(calls, 1, "calls for the mount");
            assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
        });
        assert_eq!(log, [doesnt_answer("/mnt/backup")]);
    }

    /// A collection that is dropped leaves its call behind, which is still
    /// out at the next one, has returned after a long time, or was fast.
    #[test]
    fn goes_on_after_a_collection_that_is_dropped() {
        let warning = [doesnt_answer("/mnt/slow")];
        for (seconds, expected, lines) in [
            (20, [None, Some(1), None], &warning[..]),
            (7, [Some(1), Some(2), Some(3)], &warning),
            (2, [Some(2), Some(3), Some(4)], &[]),
        ] {
            let log = log_of(async {
                let mut host = Host::new(&["/", "/mnt/slow"]);
                host.answer("/mnt/slow", Answer::After(seconds)).await;
                let collection = host.usages();
                let dropped = tokio::time::timeout(Duration::from_secs(1), collection).await;
                assert!(dropped.is_err());
                tokio::time::sleep(INTERVAL).await;
                let reported = host.calls_reported("/mnt/slow", 3).await;
                assert_eq!(reported, expected, "after {seconds} seconds");
            });
            assert_eq!(log, lines, "after {seconds} seconds");
        }
    }

    #[test]
    fn waits_for_no_more_than_16_calls_at_a_time() {
        let mount_points: Vec<String> = (10..50).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        log_of(async {
            let mut host = Host::new(&mount_points);
            assert_eq!(host.collect().await, mount_points);

            for mount_point in &mount_points {
                host.answer(mount_point, Answer::Never).await;
            }
            for in_flight in [16, 32, 40] {
                assert!(host.collect().await.is_empty());
                assert_eq!(host.calls_in_flight(), in_flight, "calls in flight");
            }

            for mount_point in &mount_points {
                host.answer(mount_point, Answer::Usage).await;
            }
            assert_eq!(host.collect().await, mount_points);
        });
    }

    #[test]
    fn asks_the_mounts_after_16_that_hang_in_the_next_collection() {
        let mount_points: Vec<String> = (10..27).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        let hanging = &mount_points[..16];
        let log = log_of(async {
            let mut host = Host::new(&mount_points);
            for mount_point in hanging {
                host.answer(mount_point, Answer::Never).await;
            }
            assert!(host.collect().await.is_empty());
            for _ in 0..2 {
                assert_eq!(host.collect().await, ["/mnt/26"]);
            }
        });
        let expected: Vec<String> = hanging.iter().map(|path| doesnt_answer(path)).collect();
        assert_eq!(log, expected);
    }

    #[test]
    fn loses_no_collection_to_the_mounts_of_one_server_among_many() {
        log_of(async {
            let mounts = (0..40).map(|n| {
                let (fs_type, source) = match n {
                    0 | 10 | 20 | 30 => ("nfs4", format!("backup:/{n}")),
                    _ if n % 2 == 0 => ("nfs4", format!("nas:/{n}")),
                    _ => ("ext4", format!("/dev/sd{n}")),
                };
                mount(n, fs_type, &source, &format!("/mnt/{n}"))
            });
            let mut host = Host::of(mounts.collect());
            for mount_point in ["/mnt/0", "/mnt/10", "/mnt/20", "/mnt/30"] {
                host.answer(mount_point, Answer::Never).await;
            }
            for _ in 0..2 {
                assert_eq!(host.collect().await.len(), 36);
            }
        });
    }

    /// The mounts of both servers are in turn in the table, and by their
    /// mount points.
    #[test]
    fn asks_the_mounts_of_a_server_side_by_side() {
        log_of(async {
            let mounts = (0..40).map(|n| {
                let server = if n % 2 == 0 { "nas" } else { "backup" };
                mount(n, "nfs4", &format!("{server}:/{n}"), &format!("/mnt/{n}"))
            });
            let mut host = Host::of(mounts.collect());
            for n in (0..40).step_by(2) {
                host.answer(&format!("/mnt/{n}"), Answer::Never).await;
            }
            assert_eq!(host.collect().await.len(), 20, "mounts that answer");
        });
    }

    async fn metrics_of(filesystems: &mut Filesystems) -> Vec<Metric> {
        let collection = filesystems.collect(Instant::now() + RUNTIME).await;
        collection.expect("no table of the mounts").unwrap()
    }

    #[tokio::test]
    async fn drops_the_labels_of_the_mounts_that_are_gone() {
        let mut host = Host::new(&[]);
        let mut id = 0;
        let mut filesystems = Filesystems {
            mounts: Reader::new(move || {
                id += 1;
                Ok(vec![mount(id, "ext4", "/dev/sda1", &format!("/mnt/{id}"))])
            }),
            calls: std::mem::replace(&mut host.calls, StatvfsCalls::new("system")),
            cache: LabelCache::new(Labels::new()),
        };
        for _ in 0..20 {
            assert_eq!(metrics_of(&mut filesystems).await.len(), 7);
        }
        let kept = filesystems.cache.len();
        assert!(kept <= 3, "{kept} label sets");
    }

    #[tokio::test(start_paused = true)]
    async fn tells_which_filesystems_are_read_only_or_give_no_usage() {
        let table = b"1 0 8:1 / / ro,relatime shared:1 - ext4 /dev/sda1 rw,errors=remount-ro
2 1 8:2 / /image ro - ext4 /dev/sda2 ro
3 1 8:3 / /failed rw - ext4 /dev/sda3 rw,emergency_ro
4 1 8:4 / /no-answer rw - ext4 /dev/sda4 rw
5 1 8:5 / /refused rw - ext4 /dev/sda5 ro,stripe=256
";
        let mut host = Host::of(parse_mounts(table).unwrap());
        host.answer("/refused", Answer::Error).await;
        host.answer("/no-answer", Answer::Never).await;
        let metrics = metrics_of(&mut host.filesystems()).await;

        let value = |family: &Family, mount_point: &str| {
            let mut series = metrics.iter().filter(|metric| {
                *metric.name == *family.name && metric.labels["mountpoint"] == mount_point
            });
            let value = series.next().map(|metric| metric.value);
            assert!(series.next().is_none(), "{} twice", family.name);
            value
        };
        for (mount_point, read_only, error, size) in [
            ("/", 0.0, 0.0, Some(4.0)),
            ("/image", 1.0, 0.0, Some(4.0)),
            ("/failed", 1.0, 0.0, Some(4.0)),
            ("/no-answer", 0.0, 1.0, None),
            ("/refused", 1.0, 1.0, None),
        ] {
            let reported = [
                value(&NODE_FILESYSTEM_READONLY, mount_point),
                value(&NODE_FILESYSTEM_DEVICE_ERROR, mount_point),
                value(&NODE_FILESYSTEM_SIZE_BYTES, mount_point),
            ];
            assert_eq!(
                reported,
                [Some(read_only), Some(error), size],
                "{mount_point}: read-only, error, size"
            );
        }
        assert_eq!(metrics.len(), 3 * 7 + 2 * 2);
        let families = families::of("filesystem");
        families::assert_of_families(&metrics, &families);
        families::assert_each_family(&metrics, &families);
    }

    fn collector(runtime: Duration, sub_collectors: Vec<SubCollector>) -> UnixCollector {
        UnixCollector {
            name: "system".into(),
            runtime,
            sub_collectors,
        }
    }

    fn loadavg() -> SubCollector {
        let collect = |_: &mut LabelCache| Ok(vec![NODE_LOAD1.sample(1.0, Labels::new().into())]);
        let source = Source::files(LabelCache::new(Labels::new()), collect);
        SubCollector::new("loadavg", source)
    }

    /// The collector has a filesystem on the host and one that hangs, among
    /// files that hang and files that don't. The time isn't paused, as it
    /// stands still while a thread reads files.
    #[test]
    fn leaves_the_rest_of_a_collection_when_a_mount_or_a_file_hangs() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let log = journal_log::logged(|| {
            runtime.block_on(async {
                let mut host = Host::new(&["/", "/mnt/backup"]);
                let (release, hangs) = std::sync::mpsc::channel::<()>();
                let hwmon = move |_: &mut LabelCache| {
                    let _ = hangs.recv();
                    Ok(Vec::new())
                };
                let hwmon = Source::files(LabelCache::new(Labels::new()), hwmon);
                let mut collector = collector(
                    Duration::from_secs(1),
                    vec![
                        SubCollector::new("hwmon", hwmon),
                        SubCollector::new("filesystem", Source::Filesystems(host.filesystems())),
                        loadavg(),
                    ],
                );
                let mut reported = Vec::new();
                host.answer("/mnt/backup", Answer::Never).await;
                for _ in 0..2 {
                    let collection = tokio::time::timeout(RUNTIME, collector.collect()).await;
                    let metrics = collection.expect("the collection never ends").unwrap();
                    reported.push(metrics.len());
                }
                drop(release);
                assert_eq!(reported, [7 + 2 + 1; 2]);
            });
        });
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(lines[0].contains("mountpoint=\"/mnt/backup\""), "{log}");
        assert!(lines[1].contains("sub_collector=\"hwmon\""), "{log}");
    }

    #[test]
    fn loses_no_collection_of_the_collector_to_a_slow_mount() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/slow"]);
            host.answer("/mnt/slow", Answer::After(7)).await;
            let filesystems = Source::Filesystems(host.filesystems());
            let filesystem = SubCollector::new("filesystem", filesystems);
            let mut collector = collector(RUNTIME, vec![filesystem, loadavg()]);
            let mut reported = Vec::new();
            for _ in 0..4 {
                let started = Instant::now();
                reported.push(collector.collect().await.unwrap().len());
                tokio::time::sleep_until(started + INTERVAL).await;
            }
            assert_eq!(reported, [7 + 2 + 1, 7 + 7 + 1, 7 + 7 + 1, 7 + 7 + 1]);
        });
        assert_eq!(log, [doesnt_answer("/mnt/slow")]);
    }
}
