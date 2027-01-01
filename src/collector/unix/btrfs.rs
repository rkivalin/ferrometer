use std::fs;
use std::path::{Path, PathBuf};

use crate::collector::families::NODE_BTRFS_DEVICE_ERRORS_TOTAL;
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

/// The types of errors that are reported, each of which has the line
/// `<type>_errs` in `error_stats`.
const TYPES: [&str; 5] = ["write", "read", "flush", "corruption", "generation"];

/// The errors of each device of the btrfs filesystems, which the kernel
/// shows in `/sys/fs/btrfs/<uuid>/devinfo/<devid>/error_stats` to every user.
pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    Ok(collect_from(Path::new("/sys/fs/btrfs"), cache))
}

/// The metrics of the filesystems in `dir`. A device whose counts the kernel
/// doesn't show, or doesn't know, gives none.
fn collect_from(dir: &Path, cache: &mut LabelCache) -> Vec<Metric> {
    let mut metrics = Vec::new();
    for (uuid, filesystem) in entries(dir) {
        for (devid, device) in entries(&filesystem.join("devinfo")) {
            let Ok(stats) = fs::read_to_string(device.join("error_stats")) else {
                continue;
            };
            for (kind, count) in stats.lines().filter_map(parse_count) {
                let labels = [("uuid", &*uuid), ("devid", &*devid), ("type", kind)];
                let labels: Labels = labels
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect();
                let labels = cache.intern(labels);
                metrics.push(NODE_BTRFS_DEVICE_ERRORS_TOTAL.sample(count as f64, labels));
            }
        }
    }
    metrics
}

/// What `dir` has, by name and in the order of the names, and nothing if it
/// can't be read.
fn entries(dir: &Path) -> Vec<(String, PathBuf)> {
    let mut entries: Vec<(String, PathBuf)> = fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| Some((entry.file_name().into_string().ok()?, entry.path())))
        .collect();
    entries.sort();
    entries
}

/// The type and the count of a line of `error_stats`, such as
/// `write_errs 0`.
fn parse_count(line: &str) -> Option<(&'static str, u64)> {
    let (name, count) = line.split_once(' ')?;
    let name = name.strip_suffix("_errs")?;
    let kind = TYPES.into_iter().find(|kind| *kind == name)?;
    Some((kind, count.trim().parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collector::families;

    #[test]
    fn reports_the_errors_of_each_device_that_has_counts() {
        let dir =
            std::env::temp_dir().join(format!("ferrometer-btrfs-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let collect = || collect_from(&dir, &mut LabelCache::new(Labels::new()));
        assert!(collect().is_empty(), "a host without btrfs");

        let first = "11111111-1111-1111-1111-111111111111";
        let second = "22222222-2222-2222-2222-222222222222";
        let stats = |first: u64| {
            let names = ["write", "read", "flush", "corruption", "generation"];
            let lines = names.iter().zip(first..);
            lines
                .map(|(name, count)| format!("{name}_errs {count}\n"))
                .collect::<String>()
        };
        for (file, content) in [
            ("features/supported_checksums".to_string(), "crc32c\n"),
            (format!("{first}/label"), "\n"),
            (format!("{first}/devinfo/1/error_stats"), &stats(0)),
            (format!("{first}/devinfo/2/error_stats"), &stats(10)),
            (format!("{first}/devinfo/3/error_stats"), "invalid\n"),
            (format!("{first}/devinfo/4/missing"), "1\n"),
            (format!("{second}/devinfo/1/error_stats"), &stats(20)),
        ] {
            let path = dir.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }
        let metrics = collect();
        fs::remove_dir_all(&dir).unwrap();

        families::assert_of_families(&metrics, &families::of("btrfs"));
        families::assert_each_family(&metrics, &families::of("btrfs"));
        let series: Vec<(&str, &str, &str, f64)> = metrics
            .iter()
            .map(|metric| {
                let label = |name: &str| metric.labels[name].as_str();
                (label("uuid"), label("devid"), label("type"), metric.value)
            })
            .collect();
        let mut expected = Vec::new();
        for (uuid, devid, counts) in [(first, "1", 0), (first, "2", 10), (second, "1", 20)] {
            for (kind, count) in TYPES.into_iter().zip(counts..) {
                expected.push((uuid, devid, kind, f64::from(count)));
            }
        }
        assert_eq!(series, expected);
    }
}
