use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::collector::families::{
    NODE_MD_BLOCKS, NODE_MD_BLOCKS_SYNCED, NODE_MD_CHUNK_SIZE_BYTES, NODE_MD_DEGRADED,
    NODE_MD_DISK_BAD_BLOCKS, NODE_MD_DISK_ERRORS_TOTAL, NODE_MD_DISK_SIZE_BYTES, NODE_MD_DISK_SLOT,
    NODE_MD_DISK_STATE, NODE_MD_DISK_UNACKNOWLEDGED_BAD_BLOCKS, NODE_MD_DISKS,
    NODE_MD_DISKS_REQUIRED, NODE_MD_INFO, NODE_MD_LAST_SYNC_ACTION, NODE_MD_MISMATCH_CNT,
    NODE_MD_STATE, NODE_MD_SYNC_SPEED_BYTES,
};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

/// md (Linux software RAID) metrics, read from `/sys/block/md*/md/`.
///
/// Everything touched here is world-readable, so the collector works
/// unprivileged inside the systemd sandbox; `mdadm --detail` would need root
/// and a subprocess to report the same state. `/proc/mdstat` is consulted only
/// as an existence check — it is absent when the md module isn't loaded, which
/// is the common case, and the collector then costs a single `stat`.
///
/// Metric names follow node_exporter's mdadm collector where it has an
/// equivalent. `node_md_degraded`, `node_md_mismatch_cnt`,
/// `node_md_sync_speed_bytes`, `node_md_chunk_size_bytes`, `node_md_info` and
/// the `node_md_disk_*` family have none: node_exporter parses `/proc/mdstat`,
/// which doesn't carry them.
pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    if !Path::new("/proc/mdstat").exists() {
        return Ok(Vec::new());
    }

    let mut metrics = Vec::new();
    for (device, md) in arrays() {
        collect_array(cache, &device, &md, &mut metrics);
    }
    Ok(metrics)
}

/// The activity states node_exporter reports, plus `repair` and `reshape`
/// which sysfs distinguishes and `/proc/mdstat` does not.
const MD_STATES: &[&str] = &[
    "active",
    "inactive",
    "recovering",
    "resync",
    "check",
    "repair",
    "reshape",
];

fn collect_array(cache: &mut LabelCache, device: &str, md: &Path, out: &mut Vec<Metric>) {
    let labels = |extra: &[(&str, &str)]| {
        let mut l = Labels::new();
        l.insert("device".into(), device.to_string());
        for (k, v) in extra {
            l.insert((*k).into(), (*v).to_string());
        }
        l
    };

    // Identity, as a gauge of 1 with everything descriptive as labels. Only
    // attributes the array actually exposes are included — a container device
    // holding external metadata has no level or chunk size.
    let mut info = labels(&[]);
    for attr in ["level", "metadata_version", "uuid", "consistency_policy"] {
        if let Some(value) = read_string(&md.join(attr)) {
            info.insert(attr.into(), value);
        }
    }
    out.push(NODE_MD_INFO.sample(1.0, cache.intern(info)));

    for (attr, family) in [
        // Number of members missing or failed. 0 on a healthy array — this is
        // the series to alert on.
        ("degraded", &NODE_MD_DEGRADED),
        ("raid_disks", &NODE_MD_DISKS_REQUIRED),
        // Sectors that disagreed during the last check. Non-zero means the
        // mirrors/parity diverged; only meaningful once a scrub has run.
        ("mismatch_cnt", &NODE_MD_MISMATCH_CNT),
        ("chunk_size", &NODE_MD_CHUNK_SIZE_BYTES),
    ] {
        if let Some(value) = read_u64(&md.join(attr)) {
            out.push(family.sample(value as f64, cache.intern(labels(&[]))));
        }
    }

    // `/sys/block/<dev>/size` counts 512-byte sectors; node_md_blocks is in the
    // 1K blocks /proc/mdstat reports, which is what node_exporter exposes.
    let blocks = md
        .parent()
        .and_then(|dev| read_u64(&dev.join("size")))
        .map(|sectors| sectors / 2);
    if let Some(blocks) = blocks {
        out.push(NODE_MD_BLOCKS.sample(blocks as f64, cache.intern(labels(&[]))));
    }

    // While a sync runs, `sync_completed` is "<done> / <total>" in sectors;
    // otherwise it reads "none" or "delayed" and node_exporter reports
    // blocks_synced == blocks, so mirror that.
    let completed = read_string(&md.join("sync_completed"));
    let synced = completed
        .as_deref()
        .and_then(parse_sync_completed)
        .map(|(done, _)| done / 2)
        .or(blocks);
    if let Some(synced) = synced {
        out.push(NODE_MD_BLOCKS_SYNCED.sample(synced as f64, cache.intern(labels(&[]))));
    }

    // Also "none" when idle. Reported as 0 rather than dropped so a rebuild
    // rate panel doesn't gap between syncs. Kernel units are KiB/s.
    if let Some(raw) = read_string(&md.join("sync_speed")) {
        let kib = raw.parse::<u64>().unwrap_or(0);
        out.push(NODE_MD_SYNC_SPEED_BYTES.sample((kib * 1024) as f64, cache.intern(labels(&[]))));
    }

    let array_state = read_string(&md.join("array_state"));
    let sync_action = read_string(&md.join("sync_action"));
    if let Some(current) = activity_state(array_state.as_deref(), sync_action.as_deref()) {
        // Every state every tick with a 0/1 value, as node_exporter does, so
        // an alert rule never faces an absent series.
        for state in MD_STATES {
            let value = if *state == current { 1.0 } else { 0.0 };
            out.push(NODE_MD_STATE.sample(value, cache.intern(labels(&[("state", state)]))));
        }
    }

    // Whether the last scrub or rebuild ran to completion; "idle" until one
    // has finished since boot. Single series with the action as a label, as
    // the cpu collector does for the scaling governor.
    if let Some(action) = read_string(&md.join("last_sync_action")) {
        out.push(
            NODE_MD_LAST_SYNC_ACTION.sample(1.0, cache.intern(labels(&[("action", &action)]))),
        );
    }

    let mut tally = BTreeMap::from([("active", 0u64), ("failed", 0), ("spare", 0)]);
    for (disk, dir) in members(md) {
        let disk_labels = |extra: &[(&str, &str)]| {
            let mut l = Labels::new();
            l.insert("device".into(), device.to_string());
            l.insert("disk".into(), disk.clone());
            for (k, v) in extra {
                l.insert((*k).into(), (*v).to_string());
            }
            l
        };

        if let Some(state) = read_string(&dir.join("state")) {
            *tally.entry(disk_bucket(&state)).or_default() += 1;
            // The raw sysfs flags, one series each: in_sync, faulty, spare,
            // write_mostly, blocked, want_replacement, journal, ...
            for flag in state.split(',').map(str::trim).filter(|f| !f.is_empty()) {
                out.push(
                    NODE_MD_DISK_STATE.sample(1.0, cache.intern(disk_labels(&[("state", flag)]))),
                );
            }
        }

        // Read errors md corrected without evicting the device. A rising count
        // is an early warning that SMART often misses.
        if let Some(errors) = read_u64(&dir.join("errors")) {
            out.push(
                NODE_MD_DISK_ERRORS_TOTAL.sample(errors as f64, cache.intern(disk_labels(&[]))),
            );
        }

        if let Some(kib) = read_u64(&dir.join("size")) {
            out.push(
                NODE_MD_DISK_SIZE_BYTES.sample((kib * 1024) as f64, cache.intern(disk_labels(&[]))),
            );
        }

        // "none" for a spare holding no raid role; -1 keeps the series present
        // across a member going spare and back.
        if let Some(raw) = read_string(&dir.join("slot")) {
            let slot = raw.parse::<i64>().unwrap_or(-1);
            out.push(NODE_MD_DISK_SLOT.sample(slot as f64, cache.intern(disk_labels(&[]))));
        }

        // One line per bad range, empty on a healthy member.
        for (attr, family) in [
            ("bad_blocks", &NODE_MD_DISK_BAD_BLOCKS),
            (
                "unacknowledged_bad_blocks",
                &NODE_MD_DISK_UNACKNOWLEDGED_BAD_BLOCKS,
            ),
        ] {
            if let Some(content) = read_string(&dir.join(attr)) {
                let count = content.lines().filter(|l| !l.trim().is_empty()).count();
                out.push(family.sample(count as f64, cache.intern(disk_labels(&[]))));
            }
        }
    }

    // Emitted unconditionally, zeros included, so `node_md_disks{state="failed"}
    // > 0` sees a series while the array is still healthy.
    for (state, count) in tally {
        out.push(NODE_MD_DISKS.sample(count as f64, cache.intern(labels(&[("state", state)]))));
    }
}

/// Every `/sys/block/md*` that has an `md/` subdirectory, sorted for stable
/// emission order. The subdirectory is the real test — a name alone doesn't
/// prove the device is an array.
fn arrays() -> Vec<(String, PathBuf)> {
    let Ok(entries) = fs::read_dir("/sys/block") else {
        return Vec::new();
    };
    let mut found: Vec<(String, PathBuf)> = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            if !name.starts_with("md") {
                return None;
            }
            let md = entry.path().join("md");
            md.is_dir().then_some((name, md))
        })
        .collect();
    found.sort();
    found
}

/// Member devices of one array, from its `dev-<name>` subdirectories.
fn members(md: &Path) -> Vec<(String, PathBuf)> {
    let Ok(entries) = fs::read_dir(md) else {
        return Vec::new();
    };
    let mut found: Vec<(String, PathBuf)> = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let disk = name.strip_prefix("dev-")?.to_string();
            Some((disk, entry.path()))
        })
        .collect();
    found.sort();
    found
}

/// `sync_completed` holds "<done> / <total>" in sectors while a sync runs and
/// "none" or "delayed" otherwise.
fn parse_sync_completed(raw: &str) -> Option<(u64, u64)> {
    let (done, total) = raw.split_once('/')?;
    Some((done.trim().parse().ok()?, total.trim().parse().ok()?))
}

/// Bucket a member's comma-separated state flags into the active / failed /
/// spare tally node_exporter reports as `node_md_disks`.
fn disk_bucket(state: &str) -> &'static str {
    let has = |flag: &str| state.split(',').any(|f| f.trim() == flag);
    if has("faulty") {
        "failed"
    } else if has("in_sync") {
        "active"
    } else {
        "spare"
    }
}

/// Collapse `array_state` and `sync_action` into the single activity state
/// node_exporter derives from `/proc/mdstat`. An inactive array wins over
/// whatever `sync_action` says, since nothing is running on it.
fn activity_state(array_state: Option<&str>, sync_action: Option<&str>) -> Option<&'static str> {
    match (array_state, sync_action) {
        (Some("inactive"), _) => Some("inactive"),
        (_, Some("resync")) => Some("resync"),
        (_, Some("recover")) => Some("recovering"),
        (_, Some("check")) => Some("check"),
        (_, Some("repair")) => Some("repair"),
        (_, Some("reshape")) => Some("reshape"),
        (Some(_), _) => Some("active"),
        (None, _) => None,
    }
}

fn read_u64(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn read_string(path: &Path) -> Option<String> {
    Some(fs::read_to_string(path).ok()?.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collector::families;

    #[test]
    fn reports_each_family_of_md_with_its_labels() {
        let dir = std::env::temp_dir().join(format!("ferrometer-md-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let md = dir.join("md0/md");
        let member = md.join("dev-sda1");
        fs::create_dir_all(&member).unwrap();
        let files = [
            ("md0/size", "2097152"),
            ("md0/md/level", "raid1"),
            ("md0/md/metadata_version", "1.2"),
            ("md0/md/uuid", "00000000:00000000:00000000:00000000"),
            ("md0/md/consistency_policy", "bitmap"),
            ("md0/md/degraded", "0"),
            ("md0/md/raid_disks", "2"),
            ("md0/md/mismatch_cnt", "0"),
            ("md0/md/chunk_size", "0"),
            ("md0/md/sync_completed", "none"),
            ("md0/md/sync_speed", "none"),
            ("md0/md/array_state", "clean"),
            ("md0/md/sync_action", "idle"),
            ("md0/md/last_sync_action", "check"),
            ("md0/md/dev-sda1/state", "in_sync"),
            ("md0/md/dev-sda1/errors", "0"),
            ("md0/md/dev-sda1/size", "1048576"),
            ("md0/md/dev-sda1/slot", "0"),
            ("md0/md/dev-sda1/bad_blocks", ""),
            ("md0/md/dev-sda1/unacknowledged_bad_blocks", ""),
        ];
        for (file, content) in files {
            fs::write(dir.join(file), format!("{content}\n")).unwrap();
        }

        let mut metrics = Vec::new();
        collect_array(
            &mut LabelCache::new(Labels::new()),
            "md0",
            &md,
            &mut metrics,
        );
        fs::remove_dir_all(&dir).unwrap();

        let md = families::groups()
            .into_iter()
            .find(|(group, _)| *group == "md");
        let (_, md) = md.unwrap();
        families::assert_of_families(&metrics, &md);
        families::assert_each_family(&metrics, &md);
    }

    #[test]
    fn sync_completed_parsing() {
        assert_eq!(parse_sync_completed("1024 / 4096"), Some((1024, 4096)));
        assert_eq!(parse_sync_completed("0/8"), Some((0, 8)));
        assert_eq!(parse_sync_completed("none"), None);
        assert_eq!(parse_sync_completed("delayed"), None);
        assert_eq!(parse_sync_completed(""), None);
    }

    #[test]
    fn disk_state_buckets() {
        assert_eq!(disk_bucket("in_sync"), "active");
        assert_eq!(disk_bucket("in_sync,write_mostly"), "active");
        assert_eq!(disk_bucket("faulty"), "failed");
        assert_eq!(disk_bucket("faulty,in_sync"), "failed");
        assert_eq!(disk_bucket("spare"), "spare");
        assert_eq!(disk_bucket(""), "spare");
    }

    #[test]
    fn activity_states() {
        assert_eq!(activity_state(Some("clean"), Some("idle")), Some("active"));
        assert_eq!(activity_state(Some("active"), Some("check")), Some("check"));
        assert_eq!(
            activity_state(Some("active"), Some("recover")),
            Some("recovering")
        );
        assert_eq!(
            activity_state(Some("inactive"), Some("resync")),
            Some("inactive")
        );
        assert_eq!(activity_state(None, None), None);
    }
}
