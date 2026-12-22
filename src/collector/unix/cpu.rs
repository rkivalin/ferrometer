use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use procfs::CurrentSI;

use crate::collector::families::{
    Family, NODE_CPU_CORE_THROTTLES_TOTAL, NODE_CPU_FREQUENCY_MAX_HERTZ,
    NODE_CPU_FREQUENCY_MIN_HERTZ, NODE_CPU_PACKAGE_THROTTLES_TOTAL,
    NODE_CPU_SCALING_FREQUENCY_HERTZ, NODE_CPU_SCALING_FREQUENCY_MAX_HERTZ,
    NODE_CPU_SCALING_FREQUENCY_MIN_HERTZ, NODE_CPU_SCALING_GOVERNOR, NODE_CPU_SECONDS_TOTAL,
};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let stats = procfs::KernelStats::current()
        .map_err(|e| crate::error::Error::Collector(format!("cpu: {e}")))?;
    let tps = procfs::ticks_per_second() as f64;
    let mut metrics = Vec::new();

    for (i, cpu) in stats.cpu_time.iter().enumerate() {
        let cpu_label = format!("{i}");

        // Per-mode CPU time counters (procfs).
        let modes: &[(&str, f64)] = &[
            ("user", cpu.user as f64 / tps),
            ("nice", cpu.nice as f64 / tps),
            ("system", cpu.system as f64 / tps),
            ("idle", cpu.idle as f64 / tps),
            ("iowait", cpu.iowait.unwrap_or(0) as f64 / tps),
            ("irq", cpu.irq.unwrap_or(0) as f64 / tps),
            ("softirq", cpu.softirq.unwrap_or(0) as f64 / tps),
            ("steal", cpu.steal.unwrap_or(0) as f64 / tps),
        ];
        for &(mode, value) in modes {
            let mut labels = Labels::new();
            labels.insert("cpu".into(), cpu_label.clone());
            labels.insert("mode".into(), mode.into());
            metrics.push(NODE_CPU_SECONDS_TOTAL.sample(value, cache.intern(labels)));
        }

        // Frequency metrics from /sys/devices/system/cpu/cpuN/cpufreq/*.
        // These don't exist on VMs / hypervisors that don't expose cpufreq,
        // so we skip silently on absence.
        let cpufreq_dir = format!("/sys/devices/system/cpu/cpu{i}/cpufreq");
        let freq_fields: &[(&str, &Family)] = &[
            ("scaling_cur_freq", &NODE_CPU_SCALING_FREQUENCY_HERTZ),
            ("scaling_min_freq", &NODE_CPU_SCALING_FREQUENCY_MIN_HERTZ),
            ("scaling_max_freq", &NODE_CPU_SCALING_FREQUENCY_MAX_HERTZ),
            ("cpuinfo_min_freq", &NODE_CPU_FREQUENCY_MIN_HERTZ),
            ("cpuinfo_max_freq", &NODE_CPU_FREQUENCY_MAX_HERTZ),
        ];
        for &(file, family) in freq_fields {
            if let Some(khz) = read_u64(format!("{cpufreq_dir}/{file}")) {
                let mut labels = Labels::new();
                labels.insert("cpu".into(), cpu_label.clone());
                // Values are in kHz; convert to Hz.
                metrics.push(family.sample(khz as f64 * 1000.0, cache.intern(labels)));
            }
        }

        // Governor: emitted as a gauge of 1 with the governor name as a
        // label, matching node_exporter's convention.
        if let Some(governor) = read_string(&format!("{cpufreq_dir}/scaling_governor")) {
            let mut labels = Labels::new();
            labels.insert("cpu".into(), cpu_label.clone());
            labels.insert("governor".into(), governor);
            metrics.push(NODE_CPU_SCALING_GOVERNOR.sample(1.0, cache.intern(labels)));
        }
    }

    metrics.extend(throttles(Path::new("/sys/devices/system/cpu"), cache));
    Ok(metrics)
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

fn read_string(path: &str) -> Option<String> {
    Some(std::fs::read_to_string(path).ok()?.trim().to_string())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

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

        let series: Vec<(String, f64)> = metrics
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
            .collect();
        let expected = [
            ("node_cpu_core_throttles_total core=0 package=0", 5.0),
            ("node_cpu_core_throttles_total core=4 package=0", 7.0),
            ("node_cpu_core_throttles_total core=4 package=1", 4.0),
            ("node_cpu_package_throttles_total package=0", 9.0),
            ("node_cpu_package_throttles_total package=1", 4.0),
        ];
        assert_eq!(
            series,
            expected.map(|(name, value)| (name.to_owned(), value))
        );
    }
}
