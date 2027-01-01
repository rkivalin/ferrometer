use std::path::Path;

use nix::sys::utsname::uname;

use crate::collector::families::{NODE_BOOT_TIME_SECONDS, NODE_UNAME_INFO};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    collect_from(Path::new("/proc/stat"), cache)
}

/// What `uname` gives, and when the host started, if `stat`, a file in the
/// form of `/proc/stat`, says it.
fn collect_from(stat: &Path, cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let info = uname().map_err(|e| crate::error::Error::Collector(format!("uname: {e}")))?;

    let mut labels = Labels::new();
    labels.insert("sysname".into(), info.sysname().to_string_lossy().into());
    labels.insert("release".into(), info.release().to_string_lossy().into());
    labels.insert("version".into(), info.version().to_string_lossy().into());
    labels.insert("machine".into(), info.machine().to_string_lossy().into());
    labels.insert("nodename".into(), info.nodename().to_string_lossy().into());

    let mut metrics = vec![NODE_UNAME_INFO.sample(1.0, cache.intern(labels))];
    if let Some(seconds) = boot_time(stat) {
        let labels = cache.intern(Labels::new());
        metrics.push(NODE_BOOT_TIME_SECONDS.sample(seconds as f64, labels));
    }
    Ok(metrics)
}

/// The line `btime` of `stat`, in seconds since 1970.
fn boot_time(stat: &Path) -> Option<u64> {
    let stat = std::fs::read_to_string(stat).ok()?;
    let seconds = stat.lines().find_map(|line| line.strip_prefix("btime "))?;
    seconds.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collector::families;

    #[test]
    fn reports_when_the_host_started_if_the_kernel_says_it() {
        let stat = std::env::temp_dir().join(format!("ferrometer-btime-{}", std::process::id()));
        let collect = || collect_from(&stat, &mut LabelCache::new(Labels::new())).unwrap();
        std::fs::write(
            &stat,
            "cpu  4 0 0 0\nctxt 6\nbtime 1700000000\nprocesses 7\n",
        )
        .unwrap();
        let metrics = collect();
        std::fs::remove_file(&stat).unwrap();
        let without_stat = collect();

        families::assert_of_families(&metrics, &families::of("uname"));
        families::assert_each_family(&metrics, &families::of("uname"));
        assert_eq!(metrics[1].value, 1_700_000_000.0);
        assert_eq!(without_stat.len(), 1);
        assert_eq!(&*without_stat[0].name, NODE_UNAME_INFO.name);
    }
}
