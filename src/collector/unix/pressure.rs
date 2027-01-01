use std::io;
use std::path::Path;

use nix::errno::Errno;

use crate::collector::families::{
    Family, NODE_PRESSURE_CPU_WAITING_SECONDS_TOTAL, NODE_PRESSURE_IO_STALLED_SECONDS_TOTAL,
    NODE_PRESSURE_IO_WAITING_SECONDS_TOTAL, NODE_PRESSURE_IRQ_STALLED_SECONDS_TOTAL,
    NODE_PRESSURE_MEMORY_STALLED_SECONDS_TOTAL, NODE_PRESSURE_MEMORY_WAITING_SECONDS_TOTAL,
};
use crate::collector::label_cache::LabelCache;
use crate::error::{Error, Result};
use crate::signal::{Labels, Metric};

/// The files of `/proc/pressure`, and the family of each line that is
/// reported.
const FILES: [(&str, &[(&str, &Family)]); 4] = [
    ("cpu", &[("some", &NODE_PRESSURE_CPU_WAITING_SECONDS_TOTAL)]),
    (
        "io",
        &[
            ("some", &NODE_PRESSURE_IO_WAITING_SECONDS_TOTAL),
            ("full", &NODE_PRESSURE_IO_STALLED_SECONDS_TOTAL),
        ],
    ),
    (
        "memory",
        &[
            ("some", &NODE_PRESSURE_MEMORY_WAITING_SECONDS_TOTAL),
            ("full", &NODE_PRESSURE_MEMORY_STALLED_SECONDS_TOTAL),
        ],
    ),
    ("irq", &[("full", &NODE_PRESSURE_IRQ_STALLED_SECONDS_TOTAL)]),
];

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    collect_from(Path::new("/proc/pressure"), cache)
}

/// The metrics of the files in `dir`. One that the kernel doesn't have gives
/// none.
fn collect_from(dir: &Path, cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let labels = cache.intern(Labels::new());
    let mut metrics = Vec::new();
    for (file, lines) in FILES {
        let content = match std::fs::read_to_string(dir.join(file)) {
            Ok(content) => content,
            Err(e) if is_unsupported(&e) => continue,
            Err(e) => return Err(Error::Collector(format!("pressure: {file}: {e}"))),
        };
        for (kind, family) in lines {
            if let Some(microseconds) = total(&content, kind) {
                metrics.push(family.sample(microseconds as f64 / 1e6, labels.clone()));
            }
        }
    }
    Ok(metrics)
}

/// Whether a read failed as the kernel doesn't count the pressure: it has no
/// such file, or refuses to read it, as with `psi=0`.
fn is_unsupported(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound
        || error.raw_os_error() == Some(Errno::EOPNOTSUPP as i32)
}

/// The field `total` of the line of `content` that begins with `kind`, in
/// microseconds.
fn total(content: &str, kind: &str) -> Option<u64> {
    content.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        if fields.next() != Some(kind) {
            return None;
        }
        fields
            .find_map(|field| field.strip_prefix("total="))?
            .parse()
            .ok()
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::collector::families;

    #[test]
    fn reports_the_total_of_each_line_that_the_kernel_has() {
        let dir =
            std::env::temp_dir().join(format!("ferrometer-pressure-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let collect = || {
            let metrics = collect_from(&dir, &mut LabelCache::new(Labels::new())).unwrap();
            families::assert_of_families(&metrics, &families::of("pressure"));
            let series = metrics.iter().map(|m| (m.name.to_string(), m.value));
            series.collect::<Vec<_>>()
        };
        assert_eq!(collect(), [], "a kernel without the files");

        fs::create_dir_all(&dir).unwrap();
        for (file, some, full) in [
            ("cpu", 1_500_000, 9),
            ("io", 2_000_001, 3_000_000),
            ("memory", 4_000_000, 5_000_000),
        ] {
            let averages = "avg10=7.00 avg60=8.00 avg300=9.00";
            let content = format!("some {averages} total={some}\nfull {averages} total={full}\n");
            fs::write(dir.join(file), content).unwrap();
        }
        let mut expected = vec![
            ("node_pressure_cpu_waiting_seconds_total".to_string(), 1.5),
            (
                "node_pressure_io_waiting_seconds_total".to_string(),
                2.000001,
            ),
            ("node_pressure_io_stalled_seconds_total".to_string(), 3.0),
            (
                "node_pressure_memory_waiting_seconds_total".to_string(),
                4.0,
            ),
            (
                "node_pressure_memory_stalled_seconds_total".to_string(),
                5.0,
            ),
        ];
        assert_eq!(collect(), expected, "a kernel without `irq`");

        let irq = "full avg10=0.00 avg60=0.00 avg300=0.00 total=6000000\n";
        fs::write(dir.join("irq"), irq).unwrap();
        expected.push(("node_pressure_irq_stalled_seconds_total".to_string(), 6.0));
        assert_eq!(collect(), expected);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn takes_only_what_the_kernel_lacks_as_no_failure() {
        let unsupported = |errno: Errno| is_unsupported(&io::Error::from(errno));
        assert!(unsupported(Errno::ENOENT));
        assert!(unsupported(Errno::EOPNOTSUPP), "`psi=0`");
        assert!(!unsupported(Errno::EACCES));
    }
}
