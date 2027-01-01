use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::collector::families::{
    Family, NODE_CPU_CORE_THROTTLES_TOTAL, NODE_CPU_FREQUENCY_MAX_HERTZ,
    NODE_CPU_FREQUENCY_MIN_HERTZ, NODE_CPU_PACKAGE_THROTTLES_TOTAL,
    NODE_CPU_SCALING_FREQUENCY_HERTZ, NODE_CPU_SCALING_FREQUENCY_MAX_HERTZ,
    NODE_CPU_SCALING_FREQUENCY_MIN_HERTZ, NODE_CPU_SCALING_GOVERNOR, NODE_CPU_SECONDS_TOTAL,
};
use crate::collector::label_cache::LabelCache;
use crate::error::{Error, Result};
use crate::signal::{Labels, Metric};

/// The modes of a CPU in the order of their counts in `/proc/stat`.
const MODES: [&str; 8] = [
    "user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal",
];

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let stat =
        std::fs::read_to_string("/proc/stat").map_err(|e| Error::Collector(format!("cpu: {e}")))?;
    collect_from(&stat, Path::new("/sys/devices/system/cpu"), cache)
}

/// The metrics of the CPUs of `stat`, in the form of `/proc/stat`, and of
/// their directories in `cpus`.
fn collect_from(stat: &str, cpus: &Path, cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let tps = procfs::ticks_per_second() as f64;
    let mut metrics = Vec::new();

    for (cpu, ticks) in cpu_times(stat)? {
        // Per-mode CPU time counters (procfs).
        for (mode, ticks) in MODES.into_iter().zip(ticks) {
            let mut labels = Labels::new();
            labels.insert("cpu".into(), cpu.to_string());
            labels.insert("mode".into(), mode.into());
            metrics.push(NODE_CPU_SECONDS_TOTAL.sample(ticks as f64 / tps, cache.intern(labels)));
        }

        // Frequency metrics from /sys/devices/system/cpu/cpuN/cpufreq/*.
        // These don't exist on VMs / hypervisors that don't expose cpufreq,
        // so we skip silently on absence.
        let cpufreq_dir = cpus.join(format!("cpu{cpu}/cpufreq"));
        let freq_fields: &[(&str, &Family)] = &[
            ("scaling_cur_freq", &NODE_CPU_SCALING_FREQUENCY_HERTZ),
            ("scaling_min_freq", &NODE_CPU_SCALING_FREQUENCY_MIN_HERTZ),
            ("scaling_max_freq", &NODE_CPU_SCALING_FREQUENCY_MAX_HERTZ),
            ("cpuinfo_min_freq", &NODE_CPU_FREQUENCY_MIN_HERTZ),
            ("cpuinfo_max_freq", &NODE_CPU_FREQUENCY_MAX_HERTZ),
        ];
        for &(file, family) in freq_fields {
            if let Some(khz) = read_u64(cpufreq_dir.join(file)) {
                let mut labels = Labels::new();
                labels.insert("cpu".into(), cpu.to_string());
                // Values are in kHz; convert to Hz.
                metrics.push(family.sample(khz as f64 * 1000.0, cache.intern(labels)));
            }
        }

        // Governor: emitted as a gauge of 1 with the governor name as a
        // label, matching node_exporter's convention.
        if let Some(governor) = read_string(&cpufreq_dir.join("scaling_governor")) {
            let mut labels = Labels::new();
            labels.insert("cpu".into(), cpu.to_string());
            labels.insert("governor".into(), governor);
            metrics.push(NODE_CPU_SCALING_GOVERNOR.sample(1.0, cache.intern(labels)));
        }
    }

    metrics.extend(throttles(cpus, cache));
    Ok(metrics)
}

/// The number of each CPU of `stat`, as its line names it, and its ticks in
/// each of `MODES`. The kernel leaves out a CPU that is offline, and an old one
/// the last modes, which are 0 then.
fn cpu_times(stat: &str) -> Result<Vec<(u32, [u64; MODES.len()])>> {
    let lines = stat.lines().filter_map(|line| {
        let (number, counts) = line.strip_prefix("cpu")?.split_once(' ')?;
        (!number.is_empty()).then_some((line, number, counts))
    });
    lines
        .map(|(line, number, counts)| {
            let malformed =
                || Error::Collector(format!("cpu: malformed line in /proc/stat: {line}"));
            let number = number.parse().map_err(|_| malformed())?;
            let counts: Vec<u64> = counts
                .split_whitespace()
                .take(MODES.len())
                .map(str::parse)
                .collect::<std::result::Result<_, _>>()
                .map_err(|_| malformed())?;
            if counts.len() < 4 {
                return Err(malformed());
            }
            let mut ticks = [0; MODES.len()];
            ticks[..counts.len()].copy_from_slice(&counts);
            Ok((number, ticks))
        })
        .collect()
}

/// The thermal throttle counts (Intel) of the CPUs in the directory `cpus`,
/// once for each core and once for each package. Every thread of a core has
/// a count of the core, and every CPU of a package one of the package. As in
/// node_exporter, the count is that of the first CPU that has one, in the
/// order of the names of the CPUs' directories, and a CPU without its package
/// or its core in `topology` is left out.
fn throttles(cpus: &Path, cache: &mut LabelCache) -> Vec<Metric> {
    let mut cores: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut packages: BTreeMap<u64, u64> = BTreeMap::new();
    for cpu in cpu_dirs(cpus) {
        let read = |file: &str| read_u64(cpu.join(file));
        let (Some(package), Some(core)) = (
            read("topology/physical_package_id"),
            read("topology/core_id"),
        ) else {
            continue;
        };
        if !cores.contains_key(&(package, core))
            && let Some(count) = read("thermal_throttle/core_throttle_count")
        {
            cores.insert((package, core), count);
        }
        if !packages.contains_key(&package)
            && let Some(count) = read("thermal_throttle/package_throttle_count")
        {
            packages.insert(package, count);
        }
    }

    let mut metrics = Vec::new();
    for ((package, core), count) in cores {
        let mut labels = Labels::new();
        labels.insert("core".into(), core.to_string());
        labels.insert("package".into(), package.to_string());
        metrics.push(NODE_CPU_CORE_THROTTLES_TOTAL.sample(count as f64, cache.intern(labels)));
    }
    for (package, count) in packages {
        let mut labels = Labels::new();
        labels.insert("package".into(), package.to_string());
        metrics.push(NODE_CPU_PACKAGE_THROTTLES_TOTAL.sample(count as f64, cache.intern(labels)));
    }
    metrics
}

/// The directories of the CPUs in `cpus`, in the order of their names.
fn cpu_dirs(cpus: &Path) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(cpus)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            let number = name.to_str().and_then(|name| name.strip_prefix("cpu"));
            number.is_some_and(|number| number.starts_with(|c: char| c.is_ascii_digit()))
        })
        .map(|entry| entry.path())
        .collect();
    dirs.sort();
    dirs
}

fn read_u64(path: impl AsRef<Path>) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

fn read_string(path: &Path) -> Option<String> {
    Some(std::fs::read_to_string(path).ok()?.trim().to_string())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    /// CPU 1 is offline, so the kernel has no line for it, and its directory
    /// has no frequency.
    #[test]
    fn gives_each_cpu_the_number_that_its_line_names() {
        let dir = std::env::temp_dir().join(format!("ferrometer-stat-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        for (cpu, khz, governor) in [("cpu0", "100", "performance"), ("cpu2", "300", "powersave")] {
            let cpufreq = dir.join(cpu).join("cpufreq");
            fs::create_dir_all(&cpufreq).unwrap();
            fs::write(cpufreq.join("scaling_cur_freq"), format!("{khz}\n")).unwrap();
            fs::write(cpufreq.join("scaling_governor"), format!("{governor}\n")).unwrap();
        }
        let stat = "cpu  4 0 0 0 0 0 0 0 0 0\n\
                    cpu0 100 200 300 400 500 600 700 800 900 1000\n\
                    cpu2 1 2 3 4\n\
                    intr 5 0\n\
                    ctxt 6\n";
        let metrics = collect_from(stat, &dir, &mut LabelCache::new(Labels::new()));
        fs::remove_dir_all(&dir).unwrap();

        let tps = procfs::ticks_per_second() as f64;
        let mut expected = Vec::new();
        for (cpu, ticks, hertz, governor) in [
            (
                "0",
                [100, 200, 300, 400, 500, 600, 700, 800],
                1e5,
                "performance",
            ),
            ("2", [1, 2, 3, 4, 0, 0, 0, 0], 3e5, "powersave"),
        ] {
            for (mode, ticks) in MODES.iter().zip(ticks) {
                let name = format!("node_cpu_seconds_total cpu={cpu} mode={mode}");
                expected.push((name, f64::from(ticks) / tps));
            }
            expected.push((format!("node_cpu_scaling_frequency_hertz cpu={cpu}"), hertz));
            let name = format!("node_cpu_scaling_governor cpu={cpu} governor={governor}");
            expected.push((name, 1.0));
        }
        assert_eq!(series(&metrics.unwrap()), expected);
    }

    #[test]
    fn refuses_a_line_of_a_cpu_that_is_malformed() {
        for line in ["cpu0 1 2 3", "cpu0 1 2 x 4", "cpux 1 2 3 4"] {
            assert!(cpu_times(line).is_err(), "{line}");
        }
    }

    /// The name, the labels and the value of each metric.
    fn series(metrics: &[Metric]) -> Vec<(String, f64)> {
        metrics
            .iter()
            .map(|metric| {
                let labels: Vec<String> = metric
                    .labels
                    .iter()
                    .map(|(name, value)| format!("{name}={value}"))
                    .collect();
                (
                    format!("{} {}", metric.name, labels.join(" ")),
                    metric.value,
                )
            })
            .collect()
    }

    /// Two packages of two cores each. Each core of the first has two
    /// threads, whose counts can differ, and the numbers of the cores are
    /// the same in both packages.
    #[test]
    fn counts_the_throttles_of_each_core_and_each_package_once() {
        let dir = std::env::temp_dir().join(format!("ferrometer-cpu-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        // (the CPU, its package, its core, the count of the core, that of
        // the package)
        let cpus = [
            ("cpu0", "0", "0", Some("5"), None),
            ("cpu1", "0", "4", Some("7"), Some("9")),
            ("cpu2", "0", "0", Some("6"), Some("10")),
            ("cpu3", "0", "4", Some("7"), Some("9")),
            ("cpu4", "1", "0", None, Some("2")),
            ("cpu5", "1", "4", Some("3"), Some("3")),
            // Before cpu5 in the order of the names.
            ("cpu10", "1", "4", Some("4"), Some("4")),
            // A CPU that is offline has no topology.
            ("cpu11", "", "", Some("99"), Some("99")),
            ("cpufreq", "7", "7", Some("99"), Some("99")),
        ];
        for (cpu, package, core, core_count, package_count) in cpus {
            let write = |file: &str, content: &str| {
                let path = dir.join(cpu).join(file);
                fs::create_dir_all(path.parent().unwrap()).unwrap();
                fs::write(path, format!("{content}\n")).unwrap();
            };
            if !package.is_empty() {
                write("topology/physical_package_id", package);
                write("topology/core_id", core);
            }
            if let Some(count) = core_count {
                write("thermal_throttle/core_throttle_count", count);
            }
            if let Some(count) = package_count {
                write("thermal_throttle/package_throttle_count", count);
            }
        }

        let metrics = throttles(&dir, &mut LabelCache::new(Labels::new()));
        fs::remove_dir_all(&dir).unwrap();

        let expected = [
            ("node_cpu_core_throttles_total core=0 package=0", 5.0),
            ("node_cpu_core_throttles_total core=4 package=0", 7.0),
            ("node_cpu_core_throttles_total core=4 package=1", 4.0),
            ("node_cpu_package_throttles_total package=0", 9.0),
            ("node_cpu_package_throttles_total package=1", 4.0),
        ];
        assert_eq!(
            series(&metrics),
            expected.map(|(name, value)| (name.to_owned(), value))
        );
    }
}
