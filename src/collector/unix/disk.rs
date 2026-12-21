use regex::Regex;

use crate::collector::families::{
    Family, NODE_DISK_DISCARD_TIME_SECONDS_TOTAL, NODE_DISK_DISCARDED_SECTORS_TOTAL,
    NODE_DISK_DISCARDS_COMPLETED_TOTAL, NODE_DISK_FLUSH_REQUESTS_TIME_SECONDS_TOTAL,
    NODE_DISK_FLUSH_REQUESTS_TOTAL, NODE_DISK_IO_NOW, NODE_DISK_IO_TIME_SECONDS_TOTAL,
    NODE_DISK_READ_BYTES_TOTAL, NODE_DISK_READ_TIME_SECONDS_TOTAL, NODE_DISK_READS_COMPLETED_TOTAL,
    NODE_DISK_WRITE_TIME_SECONDS_TOTAL, NODE_DISK_WRITES_COMPLETED_TOTAL,
    NODE_DISK_WRITTEN_BYTES_TOTAL,
};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

pub fn collect(cache: &mut LabelCache, filter: &Regex) -> Result<Vec<Metric>> {
    let stats =
        procfs::diskstats().map_err(|e| crate::error::Error::Collector(format!("disk: {e}")))?;
    let mut metrics = Vec::new();

    for disk in stats {
        if !filter.is_match(&disk.name) {
            continue;
        }

        let mut pairs: Vec<(&Family, f64)> = vec![
            (&NODE_DISK_READS_COMPLETED_TOTAL, disk.reads as f64),
            (
                &NODE_DISK_READ_BYTES_TOTAL,
                (disk.sectors_read * 512) as f64,
            ),
            (
                &NODE_DISK_READ_TIME_SECONDS_TOTAL,
                disk.time_reading as f64 / 1000.0,
            ),
            (&NODE_DISK_WRITES_COMPLETED_TOTAL, disk.writes as f64),
            (
                &NODE_DISK_WRITTEN_BYTES_TOTAL,
                (disk.sectors_written * 512) as f64,
            ),
            (
                &NODE_DISK_WRITE_TIME_SECONDS_TOTAL,
                disk.time_writing as f64 / 1000.0,
            ),
            (&NODE_DISK_IO_NOW, disk.in_progress as f64),
            (
                &NODE_DISK_IO_TIME_SECONDS_TOTAL,
                disk.time_in_progress as f64 / 1000.0,
            ),
        ];

        // Discards — available on kernels >= 4.18. Option since the fields
        // may be absent on older kernels.
        if let Some(discards) = disk.discards {
            pairs.push((&NODE_DISK_DISCARDS_COMPLETED_TOTAL, discards as f64));
        }
        if let Some(sectors) = disk.sectors_discarded {
            pairs.push((&NODE_DISK_DISCARDED_SECTORS_TOTAL, sectors as f64));
        }
        if let Some(time) = disk.time_discarding {
            pairs.push((&NODE_DISK_DISCARD_TIME_SECONDS_TOTAL, time as f64 / 1000.0));
        }

        // Flushes (fsyncs) — available on kernels >= 5.5.
        if let Some(flushes) = disk.flushes {
            pairs.push((&NODE_DISK_FLUSH_REQUESTS_TOTAL, flushes as f64));
        }
        if let Some(time) = disk.time_flushing {
            pairs.push((
                &NODE_DISK_FLUSH_REQUESTS_TIME_SECONDS_TOTAL,
                time as f64 / 1000.0,
            ));
        }

        let mut labels = Labels::new();
        labels.insert("device".into(), disk.name.clone());
        let labels = cache.intern(labels);

        for (family, value) in &pairs {
            metrics.push(family.sample(*value, labels.clone()));
        }
    }

    Ok(metrics)
}
