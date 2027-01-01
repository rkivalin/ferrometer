use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use procfs::ProcResult;
use procfs::process::MountInfo;
use regex::Regex;
use tokio::task::JoinHandle;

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

fn statvfs(path: &Path) -> nix::Result<Usage> {
    let stat = nix::sys::statvfs::statvfs(path)?;
    let frsize = stat.fragment_size() as f64;
    Ok(Usage {
        size: stat.blocks() as f64 * frsize,
        free: stat.blocks_free() as f64 * frsize,
        available: stat.blocks_available() as f64 * frsize,
        files: stat.files() as f64,
        files_free: stat.files_free() as f64,
    })
}

type Statvfs = Arc<dyn Fn(&Path) -> nix::Result<Usage> + Send + Sync>;

/// A mount by its ID and its mount point. A call of `statvfs` that hangs
/// keeps the ID from being used again, so another mount that takes the place
/// of the one that hangs differs from it.
type MountKey = (i32, PathBuf);

fn key(mount: &MountInfo) -> MountKey {
    (mount.mnt_id, mount.mount_point.clone())
}

struct Call {
    usage: JoinHandle<nix::Result<Usage>>,
    /// Whether the mount is left out until a call succeeds.
    left_out: bool,
}

/// The calls of `statvfs` that a collector has in flight, one at most for
/// each mount, as one blocks for as long as the server of a network mount
/// doesn't answer. They outlive a collection that is dropped, so that the
/// threads they hold are at most one for each mount that hangs, and
/// `CALLS_AT_A_TIME` more during a collection.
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
            statvfs: Arc::new(statvfs),
            calls: HashMap::new(),
        }
    }

    /// Each of `mounts` with its usage, or without one if its `statvfs`
    /// fails. A mount whose call from an earlier collection hasn't returned
    /// has none, and gets no call of its own, until one succeeds.
    async fn usage(&mut self, mut mounts: Vec<MountInfo>) -> Vec<(MountInfo, Option<Usage>)> {
        let present: HashSet<MountKey> = mounts.iter().map(key).collect();
        self.calls
            .retain(|key, call| present.contains(key) || !call.usage.is_finished());

        // The mounts of one server are side by side, so that those that hang
        // with it fall into as few groups, and cost as few collections, as
        // they can.
        mounts.sort_by_cached_key(|mount| {
            let source = mount.mount_source.clone();
            (mount.fs_type.clone(), source, mount.mount_point.clone())
        });

        let mut asked = Vec::new();
        let mut usages = Vec::new();
        for mount in mounts {
            let key = key(&mount);
            if let Some(call) = self.calls.get_mut(&key)
                && !call.usage.is_finished()
            {
                if !call.left_out {
                    call.left_out = true;
                    tracing::warn!(
                        collector = %self.collector,
                        mountpoint = mount.mount_point.to_str(),
                        "filesystem doesn't answer, left out until it does"
                    );
                }
                usages.push((mount, None));
                continue;
            }
            if let Some(call) = self.calls.remove(&key) {
                // An error, such as that of a soft NFS mount after its
                // retries, doesn't tell that the next call returns, so no
                // collection waits for that one.
                if !matches!(call.usage.await, Ok(Ok(_))) {
                    self.start(&mount, call.left_out);
                    usages.push((mount, None));
                    continue;
                }
                if call.left_out {
                    tracing::info!(
                        collector = %self.collector,
                        mountpoint = mount.mount_point.to_str(),
                        "filesystem answers again"
                    );
                }
            }
            asked.push(mount);
        }

        for group in asked.chunks(CALLS_AT_A_TIME) {
            for mount in group {
                self.start(mount, false);
            }
            for mount in group {
                let key = key(mount);
                let Some(call) = self.calls.get_mut(&key) else {
                    continue;
                };
                let usage = (&mut call.usage).await;
                self.calls.remove(&key);
                let usage = usage.ok().and_then(nix::Result::ok);
                usages.push((mount.clone(), usage));
            }
        }
        usages
    }

    fn start(&mut self, mount: &MountInfo, left_out: bool) {
        let statvfs = self.statvfs.clone();
        let path = mount.mount_point.clone();
        let usage = tokio::task::spawn_blocking(move || statvfs(&path));
        self.calls.insert(key(mount), Call { usage, left_out });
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

    pub async fn collect(&mut self) -> Result<Vec<Metric>> {
        let mounts = self.mounts.read().await?;
        let mut metrics = Vec::new();
        for (mount, usage) in self.calls.usage(mounts).await {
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
        Ok(metrics)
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
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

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

    /// How long a test waits for what it expects before it fails.
    const LIMIT: Duration = Duration::from_secs(10);

    #[derive(Clone, Copy, PartialEq)]
    enum Answer {
        Usage,
        Error,
        Never,
    }

    /// A stand-in for `statvfs` that gives the usage of every mount point
    /// that has no other answer in `answers`, and keeps the calls.
    #[derive(Default)]
    struct StandIn {
        state: Mutex<State>,
        changed: Condvar,
    }

    #[derive(Default)]
    struct State {
        answers: HashMap<PathBuf, Answer>,
        calls: Vec<PathBuf>,
    }

    impl State {
        fn answer(&self, mount_point: &Path) -> Answer {
            *self.answers.get(mount_point).unwrap_or(&Answer::Usage)
        }
    }

    impl StandIn {
        fn statvfs(&self, path: &Path) -> nix::Result<Usage> {
            let mut state = self.state.lock().unwrap();
            state.calls.push(path.into());
            let state = self
                .changed
                .wait_while(state, |state| state.answer(path) == Answer::Never)
                .unwrap();
            if state.answer(path) == Answer::Error {
                return Err(nix::Error::EIO);
            }
            Ok(Usage {
                size: 4.0,
                free: 3.0,
                available: 2.0,
                files: 1.0,
                files_free: 0.0,
            })
        }

        fn calls_for(&self, mount_point: &str) -> usize {
            let state = self.state.lock().unwrap();
            let calls = state.calls.iter();
            calls.filter(|path| *path == Path::new(mount_point)).count()
        }
    }

    fn mount(id: i32, fs_type: &str, source: &str, mount_point: &str) -> MountInfo {
        let line = format!("{id} 1 0:{id} / {mount_point} rw - {fs_type} {source} rw");
        MountInfo::from_line(&line).unwrap()
    }

    /// A host with the mounts in `mounts`. Every call returns when it is
    /// dropped, as the runtime of a test waits for them.
    struct Host {
        mounts: Vec<MountInfo>,
        stand_in: Arc<StandIn>,
        calls: StatvfsCalls,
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
                Arc::new(move |path| stand_in.statvfs(path))
            };
            Self {
                mounts,
                stand_in,
                calls,
            }
        }

        /// Has every call for `mount_point` give `answer`, those in flight
        /// too, and waits for the ones that return.
        async fn answer(&self, mount_point: &str, answer: Answer) {
            {
                let mut state = self.stand_in.state.lock().unwrap();
                state.answers.insert(mount_point.into(), answer);
            }
            self.stand_in.changed.notify_all();
            self.settle().await;
        }

        async fn settle(&self) {
            let settled = |((_, mount_point), call): (&MountKey, &Call)| {
                let state = self.stand_in.state.lock().unwrap();
                state.answer(mount_point) == Answer::Never || call.usage.is_finished()
            };
            while !self.calls.calls.iter().all(settled) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        fn calls_in_flight(&self) -> usize {
            let calls = self.calls.calls.values();
            calls.filter(|call| !call.usage.is_finished()).count()
        }

        /// The mount points whose usage a collection reports.
        async fn collect(&mut self) -> Vec<String> {
            let collection = self.calls.usage(self.mounts.clone());
            let usages = tokio::time::timeout(LIMIT, collection).await;
            let usages = usages.expect("the collection waits for a mount that hangs");
            assert_eq!(usages.len(), self.mounts.len(), "mounts with or without");
            let mut mount_points: Vec<String> = usages
                .into_iter()
                .filter(|(_, usage)| usage.is_some())
                .map(|(mount, _)| mount.mount_point.to_str().unwrap().into())
                .collect();
            mount_points.sort();
            mount_points
        }

        /// Drops a collection once it has asked each of `hanging`, the mounts
        /// that hang in the group that it doesn't get past.
        async fn lose_a_collection(&mut self, hanging: &[&str]) {
            let stand_in = &self.stand_in;
            let calls = || hanging.iter().map(|path| stand_in.calls_for(path));
            let before: Vec<usize> = calls().collect();
            let asked = async {
                while calls().zip(&before).any(|(calls, before)| calls == *before) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            };
            tokio::select! {
                _ = self.calls.usage(self.mounts.clone()) => {
                    panic!("the collection waits for none of {hanging:?}")
                }
                asked = tokio::time::timeout(LIMIT, asked) => {
                    assert!(asked.is_ok(), "the collection doesn't ask all of {hanging:?}")
                }
            }
            self.settle().await;
        }
    }

    impl Drop for Host {
        fn drop(&mut self) {
            self.stand_in.state.lock().unwrap().answers.clear();
            self.stand_in.changed.notify_all();
        }
    }

    /// The lines of the log of `test` about the filesystems, without the
    /// module that each one names.
    fn log_of(test: impl Future<Output = ()>) -> Vec<String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let log = journal_log::logged(|| runtime.block_on(test));
        log.lines()
            .map(|line| line.replace("ferrometer::collector::unix::filesystem: ", ""))
            .collect()
    }

    fn doesnt_answer(mount_point: &str) -> String {
        format!(
            "<4>filesystem doesn't answer, left out until it does collector=system \
             mountpoint=\"{mount_point}\""
        )
    }

    fn answers_again(mount_point: &str) -> String {
        format!("<6>filesystem answers again collector=system mountpoint=\"{mount_point}\"")
    }

    #[test]
    fn leaves_out_a_mount_that_hangs_until_its_call_returns() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup", "/srv"]);
            assert_eq!(host.collect().await, ["/", "/mnt/backup", "/srv"]);

            host.answer("/mnt/backup", Answer::Never).await;
            host.lose_a_collection(&["/mnt/backup"]).await;
            for _ in 0..3 {
                assert_eq!(host.collect().await, ["/", "/srv"]);
            }

            host.answer("/mnt/backup", Answer::Usage).await;
            assert_eq!(
                host.stand_in.calls_for("/mnt/backup"),
                2,
                "calls for the mount"
            );
            for _ in 0..2 {
                assert_eq!(host.collect().await, ["/", "/mnt/backup", "/srv"]);
            }
        });
        let expected = [doesnt_answer("/mnt/backup"), answers_again("/mnt/backup")];
        assert_eq!(log, expected);
    }

    #[test]
    fn loses_one_collection_to_all_the_mounts_of_a_group_that_hang() {
        let log = log_of(async {
            let mut host = Host::new(&["/mnt/a", "/mnt/b", "/"]);
            host.answer("/mnt/a", Answer::Never).await;
            host.answer("/mnt/b", Answer::Never).await;
            host.lose_a_collection(&["/mnt/a", "/mnt/b"]).await;
            assert_eq!(host.collect().await, ["/"]);
        });
        assert_eq!(log, [doesnt_answer("/mnt/a"), doesnt_answer("/mnt/b")]);
    }

    #[test]
    fn leaves_out_a_mount_whose_call_fails_after_it_hung_until_one_succeeds() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            host.lose_a_collection(&["/mnt/backup"]).await;
            assert_eq!(host.collect().await, ["/"]);

            host.answer("/mnt/backup", Answer::Error).await;
            host.answer("/mnt/backup", Answer::Never).await;
            for _ in 0..3 {
                assert_eq!(host.collect().await, ["/"]);
            }

            host.answer("/mnt/backup", Answer::Usage).await;
            assert_eq!(
                host.stand_in.calls_for("/mnt/backup"),
                2,
                "calls for the mount"
            );
            assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
        });
        let expected = [doesnt_answer("/mnt/backup"), answers_again("/mnt/backup")];
        assert_eq!(log, expected);
    }

    /// The call fails between two collections, so none of them finds that the
    /// mount hangs.
    #[test]
    fn waits_for_no_mount_whose_call_failed_after_its_collection() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            for _ in 0..2 {
                host.answer("/mnt/backup", Answer::Never).await;
                host.lose_a_collection(&["/mnt/backup"]).await;
                for _ in 0..3 {
                    host.answer("/mnt/backup", Answer::Error).await;
                    host.answer("/mnt/backup", Answer::Never).await;
                    assert_eq!(host.collect().await, ["/"]);
                }
                host.answer("/mnt/backup", Answer::Usage).await;
                assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
            }
        });
        assert!(log.is_empty(), "{log:?}");
    }

    #[test]
    fn asks_a_new_mount_in_the_place_of_one_that_hangs() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            host.lose_a_collection(&["/mnt/backup"]).await;
            assert_eq!(host.collect().await, ["/"]);

            host.mounts[1].mnt_id = 3;
            host.lose_a_collection(&["/mnt/backup"]).await;

            host.answer("/mnt/backup", Answer::Usage).await;
            assert_eq!(
                host.stand_in.calls_for("/mnt/backup"),
                2,
                "calls for both mounts"
            );
            assert_eq!(host.collect().await, ["/", "/mnt/backup"]);
            assert_eq!(host.calls.calls.len(), 0, "calls kept after they returned");
        });
        assert_eq!(log, [doesnt_answer("/mnt/backup")]);
    }

    #[test]
    fn starts_no_second_call_for_a_mount_that_is_back_while_it_hangs() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            host.answer("/mnt/backup", Answer::Never).await;
            host.lose_a_collection(&["/mnt/backup"]).await;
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
        let expected = [doesnt_answer("/mnt/backup"), answers_again("/mnt/backup")];
        assert_eq!(log, expected);
    }

    #[test]
    fn waits_for_no_more_than_a_group_of_calls_at_a_time() {
        let mount_points: Vec<String> = (10..50).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        log_of(async {
            let mut host = Host::new(&mount_points);
            assert_eq!(host.collect().await, mount_points);

            for mount_point in &mount_points {
                host.answer(mount_point, Answer::Never).await;
            }
            let mut in_flight = 0;
            for group in mount_points.chunks(16) {
                host.lose_a_collection(group).await;
                in_flight += group.len();
                assert_eq!(host.calls_in_flight(), in_flight, "calls in flight");
            }

            for mount_point in &mount_points {
                host.answer(mount_point, Answer::Usage).await;
            }
            assert_eq!(host.collect().await, mount_points);
        });
    }

    #[test]
    fn loses_one_collection_to_the_mounts_of_one_server_among_many() {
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
            let hanging = ["/mnt/0", "/mnt/10", "/mnt/20", "/mnt/30"];
            for mount_point in hanging {
                host.answer(mount_point, Answer::Never).await;
            }
            host.lose_a_collection(&hanging).await;
            assert_eq!(host.collect().await.len(), 36);
        });
    }

    #[test]
    fn asks_a_mount_that_answers_again_after_a_group_that_hangs() {
        let mount_points: Vec<String> = (10..30).map(|n| format!("/mnt/{n}")).collect();
        let mount_points: Vec<&str> = mount_points.iter().map(String::as_str).collect();
        let log = log_of(async {
            let mut host = Host::new(&mount_points);
            host.answer("/mnt/29", Answer::Never).await;
            host.lose_a_collection(&["/mnt/29"]).await;
            assert_eq!(host.collect().await, mount_points[..19]);

            host.answer("/mnt/29", Answer::Usage).await;
            host.answer("/mnt/10", Answer::Never).await;
            host.lose_a_collection(&["/mnt/10"]).await;
            assert_eq!(host.collect().await, mount_points[1..]);
        });
        let expected = [
            doesnt_answer("/mnt/29"),
            answers_again("/mnt/29"),
            doesnt_answer("/mnt/10"),
        ];
        assert_eq!(log, expected);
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
            assert_eq!(filesystems.collect().await.unwrap().len(), 7);
        }
        let kept = filesystems.cache.len();
        assert!(kept <= 3, "{kept} label sets");
    }

    #[tokio::test]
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
        host.lose_a_collection(&["/no-answer"]).await;
        let mounts = host.mounts.clone();
        let mut filesystems = Filesystems {
            mounts: Reader::new(move || Ok(mounts.clone())),
            calls: std::mem::replace(&mut host.calls, StatvfsCalls::new("system")),
            cache: LabelCache::new(Labels::new()),
        };
        let metrics = filesystems.collect().await.unwrap();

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

    /// The collector has a filesystem on the host and one that hangs, among
    /// files that hang and files that don't.
    #[test]
    fn leaves_the_rest_of_a_collection_when_a_mount_or_a_file_hangs() {
        let log = log_of(async {
            let mut host = Host::new(&["/", "/mnt/backup"]);
            let (release, hangs) = std::sync::mpsc::channel::<()>();
            let loadavg =
                |_: &mut LabelCache| Ok(vec![NODE_LOAD1.sample(1.0, Labels::new().into())]);
            let mounts = host.mounts.clone();
            let filesystems = Filesystems {
                mounts: Reader::new(move || Ok(mounts.clone())),
                calls: std::mem::replace(&mut host.calls, StatvfsCalls::new("system")),
                cache: LabelCache::new(Labels::new()),
            };
            let cache = || LabelCache::new(Labels::new());
            let hwmon = move |_: &mut LabelCache| {
                let _ = hangs.recv();
                Ok(Vec::new())
            };
            let mut collector = UnixCollector {
                name: "system".into(),
                runtime: Duration::from_secs(1),
                sub_collectors: vec![
                    SubCollector::new("hwmon", Source::files(cache(), hwmon)),
                    SubCollector::new("filesystem", Source::Filesystems(filesystems)),
                    SubCollector::new("loadavg", Source::files(cache(), loadavg)),
                ],
            };
            let mut reported = Vec::new();
            for answer in [Answer::Usage, Answer::Never, Answer::Never] {
                host.answer("/mnt/backup", answer).await;
                let metrics = tokio::time::timeout(LIMIT, collector.collect()).await;
                let metrics = metrics.expect("the collection never ends").unwrap();
                reported.push(metrics.len());
            }
            drop(release);
            assert_eq!(reported, [7 + 7 + 1, 1, 7 + 2 + 1]);
        });
        let sub_collector = |message: &str, name: &str| {
            format!("{message} collector=\"system\" sub_collector=\"{name}\"")
                .replace("> ", ">ferrometer::collector::unix: ")
        };
        let hangs = "<4> sub-collector doesn't answer, left out until it does";
        assert_eq!(
            log,
            [
                sub_collector(hangs, "hwmon"),
                sub_collector(hangs, "filesystem"),
                doesnt_answer("/mnt/backup"),
                sub_collector("<6> sub-collector works again", "filesystem"),
            ]
        );
    }
}
