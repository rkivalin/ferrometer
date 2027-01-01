use crate::collector::families::{
    Family, NODE_VMSTAT_OOM_KILL, NODE_VMSTAT_PGMAJFAULT, NODE_VMSTAT_PSWPIN, NODE_VMSTAT_PSWPOUT,
};
use crate::collector::label_cache::LabelCache;
use crate::error::{Error, Result};
use crate::signal::{Labels, Metric};

/// The fields of `/proc/vmstat` that are reported.
const FIELDS: [(&str, &Family); 4] = [
    ("oom_kill", &NODE_VMSTAT_OOM_KILL),
    ("pgmajfault", &NODE_VMSTAT_PGMAJFAULT),
    ("pswpin", &NODE_VMSTAT_PSWPIN),
    ("pswpout", &NODE_VMSTAT_PSWPOUT),
];

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let vmstat = std::fs::read_to_string("/proc/vmstat")
        .map_err(|e| Error::Collector(format!("vmstat: {e}")))?;
    Ok(collect_from(&vmstat, cache))
}

/// The metrics of `vmstat`, in the form of `/proc/vmstat`. A field that the
/// kernel doesn't have gives none.
fn collect_from(vmstat: &str, cache: &mut LabelCache) -> Vec<Metric> {
    let labels = cache.intern(Labels::new());
    let fields = FIELDS.iter().filter_map(|(name, family)| {
        let value = vmstat.lines().find_map(|line| {
            let (field, value) = line.split_once(' ')?;
            (field == *name).then_some(value)
        });
        let value: u64 = value?.trim().parse().ok()?;
        Some(family.sample(value as f64, labels.clone()))
    });
    fields.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collector::families;

    #[test]
    fn reports_the_fields_that_the_kernel_has() {
        let series = |vmstat: &str| {
            let metrics = collect_from(vmstat, &mut LabelCache::new(Labels::new()));
            families::assert_of_families(&metrics, &families::of("vmstat"));
            let series = metrics.iter().map(|m| (m.name.to_string(), m.value));
            series.collect::<Vec<_>>()
        };
        let all = "nr_free_pages 9\npswpin 1\npswpout 2\npgfault 9\npgmajfault 3\n\
                   oom_kill 4\nzswpin 9\n";
        let expected = [
            ("node_vmstat_oom_kill".to_string(), 4.0),
            ("node_vmstat_pgmajfault".to_string(), 3.0),
            ("node_vmstat_pswpin".to_string(), 1.0),
            ("node_vmstat_pswpout".to_string(), 2.0),
        ];
        assert_eq!(series(all), expected);
        let without_swap = "pgfault 9\npgmajfault 3\noom_kill 4\n";
        assert_eq!(series(without_swap), expected[..2]);
    }
}
