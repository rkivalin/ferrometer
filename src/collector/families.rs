//! The families of metrics that the collectors report: the name of each,
//! whether it is a counter or a gauge, its labels and its help. A collector
//! makes a metric from its family alone, so that the list here is all that
//! the collectors report, and the reference of the docs lists it.

use std::sync::Arc;
use std::time::SystemTime;

use crate::signal::{Labels, Metric, MetricType, intern_name};

/// The series of one name that a collector reports.
#[derive(Debug)]
pub struct Family {
    /// The name of the series.
    pub name: &'static str,
    /// Whether the series are counters or gauges.
    pub kind: MetricType,
    /// The names of the labels that a series can have, besides the static
    /// labels of its collector, in the order of their names, which is the
    /// order of the labels of a series.
    #[cfg(test)]
    pub labels: &'static [&'static str],
    /// What the series measure, for the reference.
    #[cfg(test)]
    pub help: &'static str,
}

impl Family {
    /// A metric of the family, with `value` and `labels`, read now.
    pub fn sample(&self, value: f64, labels: Arc<Labels>) -> Metric {
        Metric {
            name: intern_name(self.name),
            labels,
            value,
            timestamp: SystemTime::now(),
            metric_type: self.kind.clone(),
        }
    }
}

/// Declares a constant for each family of a group, which a build has where
/// `$condition` holds, and, in tests, the group as a list of them in their
/// order.
macro_rules! families {
    (
        $group:ident, $condition:meta,
        $($id:ident: $kind:ident $name:literal [$($label:literal),*] $help:literal,)*
    ) => {
        $(
            #[cfg($condition)]
            pub const $id: Family = Family {
                name: $name,
                kind: MetricType::$kind,
                #[cfg(test)]
                labels: &[$($label),*],
                #[cfg(test)]
                help: $help,
            };
        )*

        #[cfg(all(test, $condition))]
        const $group: &[&Family] = &[$(&$id),*];
    };
}

families! {
    CPU, feature = "collector-unix",
    NODE_CPU_SECONDS_TOTAL: Counter "node_cpu_seconds_total" ["cpu", "mode"]
        "Seconds the CPUs spent in each mode.",
    NODE_CPU_SCALING_FREQUENCY_HERTZ: Gauge "node_cpu_scaling_frequency_hertz" ["cpu"]
        "Current scaled CPU thread frequency in hertz.",
    NODE_CPU_SCALING_FREQUENCY_MIN_HERTZ: Gauge "node_cpu_scaling_frequency_min_hertz" ["cpu"]
        "Minimum scaled CPU thread frequency in hertz.",
    NODE_CPU_SCALING_FREQUENCY_MAX_HERTZ: Gauge "node_cpu_scaling_frequency_max_hertz" ["cpu"]
        "Maximum scaled CPU thread frequency in hertz.",
    NODE_CPU_FREQUENCY_MIN_HERTZ: Gauge "node_cpu_frequency_min_hertz" ["cpu"]
        "Minimum CPU thread frequency in hertz.",
    NODE_CPU_FREQUENCY_MAX_HERTZ: Gauge "node_cpu_frequency_max_hertz" ["cpu"]
        "Maximum CPU thread frequency in hertz.",
    NODE_CPU_SCALING_GOVERNOR: Gauge "node_cpu_scaling_governor" ["cpu", "governor"]
        "Current enabled CPU frequency governor.",
    NODE_CPU_CORE_THROTTLES_TOTAL: Counter "node_cpu_core_throttles_total" ["core", "package"]
        "Number of times this CPU core has been throttled.",
    NODE_CPU_PACKAGE_THROTTLES_TOTAL: Counter "node_cpu_package_throttles_total" ["package"]
        "Number of times this CPU package has been throttled.",
}

families! {
    MEMORY, feature = "collector-unix",
    NODE_MEMORY_MEMTOTAL_BYTES: Gauge "node_memory_MemTotal_bytes" []
        "Memory information field MemTotal_bytes.",
    NODE_MEMORY_MEMFREE_BYTES: Gauge "node_memory_MemFree_bytes" []
        "Memory information field MemFree_bytes.",
    NODE_MEMORY_MEMAVAILABLE_BYTES: Gauge "node_memory_MemAvailable_bytes" []
        "Memory information field MemAvailable_bytes.",
    NODE_MEMORY_BUFFERS_BYTES: Gauge "node_memory_Buffers_bytes" []
        "Memory information field Buffers_bytes.",
    NODE_MEMORY_CACHED_BYTES: Gauge "node_memory_Cached_bytes" []
        "Memory information field Cached_bytes.",
    NODE_MEMORY_DIRTY_BYTES: Gauge "node_memory_Dirty_bytes" []
        "Memory information field Dirty_bytes.",
    NODE_MEMORY_SWAPTOTAL_BYTES: Gauge "node_memory_SwapTotal_bytes" []
        "Memory information field SwapTotal_bytes.",
    NODE_MEMORY_SWAPFREE_BYTES: Gauge "node_memory_SwapFree_bytes" []
        "Memory information field SwapFree_bytes.",
    NODE_MEMORY_SWAPCACHED_BYTES: Gauge "node_memory_SwapCached_bytes" []
        "Memory information field SwapCached_bytes.",
    NODE_MEMORY_SHMEM_BYTES: Gauge "node_memory_Shmem_bytes" []
        "Memory information field Shmem_bytes.",
    NODE_MEMORY_SRECLAIMABLE_BYTES: Gauge "node_memory_SReclaimable_bytes" []
        "Memory information field SReclaimable_bytes.",
    NODE_MEMORY_SUNRECLAIM_BYTES: Gauge "node_memory_SUnreclaim_bytes" []
        "Memory information field SUnreclaim_bytes.",
}

families! {
    DISK, feature = "collector-unix",
    NODE_DISK_READS_COMPLETED_TOTAL: Counter "node_disk_reads_completed_total" ["device"]
        "The total number of reads completed successfully.",
    NODE_DISK_READ_BYTES_TOTAL: Counter "node_disk_read_bytes_total" ["device"]
        "The total number of bytes read successfully.",
    NODE_DISK_READ_TIME_SECONDS_TOTAL: Counter "node_disk_read_time_seconds_total" ["device"]
        "The total number of seconds spent by all reads.",
    NODE_DISK_WRITES_COMPLETED_TOTAL: Counter "node_disk_writes_completed_total" ["device"]
        "The total number of writes completed successfully.",
    NODE_DISK_WRITTEN_BYTES_TOTAL: Counter "node_disk_written_bytes_total" ["device"]
        "The total number of bytes written successfully.",
    NODE_DISK_WRITE_TIME_SECONDS_TOTAL: Counter "node_disk_write_time_seconds_total" ["device"]
        "This is the total number of seconds spent by all writes.",
    NODE_DISK_IO_NOW: Gauge "node_disk_io_now" ["device"]
        "The number of I/Os currently in progress.",
    NODE_DISK_IO_TIME_SECONDS_TOTAL: Counter "node_disk_io_time_seconds_total" ["device"]
        "Total seconds spent doing I/Os.",
    NODE_DISK_DISCARDS_COMPLETED_TOTAL: Counter "node_disk_discards_completed_total" ["device"]
        "The total number of discards completed successfully.",
    NODE_DISK_DISCARDED_SECTORS_TOTAL: Counter "node_disk_discarded_sectors_total" ["device"]
        "The total number of sectors discarded successfully.",
    NODE_DISK_DISCARD_TIME_SECONDS_TOTAL: Counter "node_disk_discard_time_seconds_total"
        ["device"]
        "This is the total number of seconds spent by all discards.",
    NODE_DISK_FLUSH_REQUESTS_TOTAL: Counter "node_disk_flush_requests_total" ["device"]
        "The total number of flush requests completed successfully",
    NODE_DISK_FLUSH_REQUESTS_TIME_SECONDS_TOTAL: Counter
        "node_disk_flush_requests_time_seconds_total" ["device"]
        "This is the total number of seconds spent by all flush requests.",
}

families! {
    FILESYSTEM, feature = "collector-unix",
    NODE_FILESYSTEM_SIZE_BYTES: Gauge "node_filesystem_size_bytes"
        ["device", "fstype", "mountpoint"]
        "Filesystem size in bytes.",
    NODE_FILESYSTEM_FREE_BYTES: Gauge "node_filesystem_free_bytes"
        ["device", "fstype", "mountpoint"]
        "Filesystem free space in bytes.",
    NODE_FILESYSTEM_AVAIL_BYTES: Gauge "node_filesystem_avail_bytes"
        ["device", "fstype", "mountpoint"]
        "Filesystem space available to non-root users in bytes.",
    NODE_FILESYSTEM_FILES: Gauge "node_filesystem_files" ["device", "fstype", "mountpoint"]
        "Filesystem total file nodes.",
    NODE_FILESYSTEM_FILES_FREE: Gauge "node_filesystem_files_free"
        ["device", "fstype", "mountpoint"]
        "Filesystem total free file nodes.",
    NODE_FILESYSTEM_READONLY: Gauge "node_filesystem_readonly"
        ["device", "fstype", "mountpoint"]
        "`1` if the filesystem is read-only, else `0`. A mount that is read-only of a \
         filesystem that isn't, such as a bind mount, is `0`.",
    NODE_FILESYSTEM_DEVICE_ERROR: Gauge "node_filesystem_device_error"
        ["device", "fstype", "mountpoint"]
        "`1` if `statvfs` failed for the filesystem or hasn't returned, so that its size and \
         its free space are missing, else `0`.",
}

families! {
    MD, feature = "collector-unix",
    NODE_MD_INFO: Gauge "node_md_info"
        ["consistency_policy", "device", "level", "metadata_version", "uuid"]
        "What the array is, as `1` with the labels that it has.",
    NODE_MD_DEGRADED: Gauge "node_md_degraded" ["device"]
        "Number of degraded disks on device.",
    NODE_MD_DISKS_REQUIRED: Gauge "node_md_disks_required" ["device"]
        "Total number of disks of device.",
    NODE_MD_MISMATCH_CNT: Gauge "node_md_mismatch_cnt" ["device"]
        "Sectors that disagreed at the last check of the array.",
    NODE_MD_CHUNK_SIZE_BYTES: Gauge "node_md_chunk_size_bytes" ["device"]
        "The size of a chunk of the array, in bytes.",
    NODE_MD_BLOCKS: Gauge "node_md_blocks" ["device"]
        "Total number of blocks on device.",
    NODE_MD_BLOCKS_SYNCED: Gauge "node_md_blocks_synced" ["device"]
        "Number of blocks synced on device.",
    NODE_MD_SYNC_SPEED_BYTES: Gauge "node_md_sync_speed_bytes" ["device"]
        "How fast a sync of the array goes, in bytes per second, `0` when none runs.",
    NODE_MD_STATE: Gauge "node_md_state" ["device", "state"]
        "Indicates the state of md-device.",
    NODE_MD_LAST_SYNC_ACTION: Gauge "node_md_last_sync_action" ["action", "device"]
        "The last sync that ran on the array, as `1`, with `idle` until one has run since \
         the host started.",
    NODE_MD_DISK_STATE: Gauge "node_md_disk_state" ["device", "disk", "state"]
        "A flag of a member of the array, as `1` for each, such as `in_sync` or `faulty`.",
    NODE_MD_DISK_ERRORS_TOTAL: Counter "node_md_disk_errors_total" ["device", "disk"]
        "Read errors that md corrected on a member without taking it out of the array.",
    NODE_MD_DISK_SIZE_BYTES: Gauge "node_md_disk_size_bytes" ["device", "disk"]
        "The size that the array uses of a member, in bytes.",
    NODE_MD_DISK_SLOT: Gauge "node_md_disk_slot" ["device", "disk"]
        "The slot of a member in the array, `-1` for a spare without one.",
    NODE_MD_DISK_BAD_BLOCKS: Gauge "node_md_disk_bad_blocks" ["device", "disk"]
        "Ranges of bad blocks recorded on a member.",
    NODE_MD_DISK_UNACKNOWLEDGED_BAD_BLOCKS: Gauge "node_md_disk_unacknowledged_bad_blocks"
        ["device", "disk"]
        "Ranges of bad blocks recorded on a member and not yet acknowledged.",
    NODE_MD_DISKS: Gauge "node_md_disks" ["device", "state"]
        "Number of active/failed/spare disks of device.",
}

families! {
    HWMON, feature = "collector-unix",
    NODE_HWMON_CHIP_NAMES: Gauge "node_hwmon_chip_names" ["chip", "chip_name", "disk"]
        "Annotation metric for human-readable chip names",
    NODE_HWMON_SENSOR_LABEL: Gauge "node_hwmon_sensor_label" ["chip", "disk", "label", "sensor"]
        "Label for given chip and sensor",
}

families! {
    NETDEV, feature = "collector-unix",
    NODE_NETWORK_RECEIVE_BYTES_TOTAL: Counter "node_network_receive_bytes_total" ["device"]
        "Network device statistic receive_bytes.",
    NODE_NETWORK_RECEIVE_PACKETS_TOTAL: Counter "node_network_receive_packets_total" ["device"]
        "Network device statistic receive_packets.",
    NODE_NETWORK_RECEIVE_ERRS_TOTAL: Counter "node_network_receive_errs_total" ["device"]
        "Network device statistic receive_errs.",
    NODE_NETWORK_RECEIVE_DROP_TOTAL: Counter "node_network_receive_drop_total" ["device"]
        "Network device statistic receive_drop.",
    NODE_NETWORK_RECEIVE_FIFO_TOTAL: Counter "node_network_receive_fifo_total" ["device"]
        "Network device statistic receive_fifo.",
    NODE_NETWORK_RECEIVE_FRAME_TOTAL: Counter "node_network_receive_frame_total" ["device"]
        "Network device statistic receive_frame.",
    NODE_NETWORK_TRANSMIT_BYTES_TOTAL: Counter "node_network_transmit_bytes_total" ["device"]
        "Network device statistic transmit_bytes.",
    NODE_NETWORK_TRANSMIT_PACKETS_TOTAL: Counter "node_network_transmit_packets_total"
        ["device"]
        "Network device statistic transmit_packets.",
    NODE_NETWORK_TRANSMIT_ERRS_TOTAL: Counter "node_network_transmit_errs_total" ["device"]
        "Network device statistic transmit_errs.",
    NODE_NETWORK_TRANSMIT_DROP_TOTAL: Counter "node_network_transmit_drop_total" ["device"]
        "Network device statistic transmit_drop.",
    NODE_NETWORK_TRANSMIT_FIFO_TOTAL: Counter "node_network_transmit_fifo_total" ["device"]
        "Network device statistic transmit_fifo.",
    NODE_NETWORK_TRANSMIT_COLLS_TOTAL: Counter "node_network_transmit_colls_total" ["device"]
        "Network device statistic transmit_colls.",
    NODE_NETWORK_TRANSMIT_CARRIER_TOTAL: Counter "node_network_transmit_carrier_total"
        ["device"]
        "Network device statistic transmit_carrier.",
}

families! {
    LOADAVG, feature = "collector-unix",
    NODE_LOAD1: Gauge "node_load1" [] "1m load average.",
    NODE_LOAD5: Gauge "node_load5" [] "5m load average.",
    NODE_LOAD15: Gauge "node_load15" [] "15m load average.",
}

families! {
    UNAME, feature = "collector-unix",
    NODE_UNAME_INFO: Gauge "node_uname_info"
        ["machine", "nodename", "release", "sysname", "version"]
        "Labeled system information as provided by the uname system call.",
    NODE_BOOT_TIME_SECONDS: Gauge "node_boot_time_seconds" []
        "Node boot time, in unixtime.",
}

families! {
    PRESSURE, feature = "collector-unix",
    NODE_PRESSURE_CPU_WAITING_SECONDS_TOTAL: Counter "node_pressure_cpu_waiting_seconds_total" []
        "Total time in seconds that processes have waited for CPU time",
    NODE_PRESSURE_IO_WAITING_SECONDS_TOTAL: Counter "node_pressure_io_waiting_seconds_total" []
        "Total time in seconds that processes have waited due to IO congestion",
    NODE_PRESSURE_IO_STALLED_SECONDS_TOTAL: Counter "node_pressure_io_stalled_seconds_total" []
        "Total time in seconds no process could make progress due to IO congestion",
    NODE_PRESSURE_MEMORY_WAITING_SECONDS_TOTAL: Counter
        "node_pressure_memory_waiting_seconds_total" []
        "Total time in seconds that processes have waited for memory",
    NODE_PRESSURE_MEMORY_STALLED_SECONDS_TOTAL: Counter
        "node_pressure_memory_stalled_seconds_total" []
        "Total time in seconds no process could make progress due to memory congestion",
    NODE_PRESSURE_IRQ_STALLED_SECONDS_TOTAL: Counter "node_pressure_irq_stalled_seconds_total" []
        "Total time in seconds no process could make progress due to IRQ congestion",
}

families! {
    VMSTAT, feature = "collector-unix",
    NODE_VMSTAT_OOM_KILL: Counter "node_vmstat_oom_kill" []
        "/proc/vmstat information field oom_kill.",
    NODE_VMSTAT_PGMAJFAULT: Counter "node_vmstat_pgmajfault" []
        "/proc/vmstat information field pgmajfault.",
    NODE_VMSTAT_PSWPIN: Counter "node_vmstat_pswpin" []
        "/proc/vmstat information field pswpin.",
    NODE_VMSTAT_PSWPOUT: Counter "node_vmstat_pswpout" []
        "/proc/vmstat information field pswpout.",
}

families! {
    BTRFS, feature = "collector-unix",
    NODE_BTRFS_DEVICE_ERRORS_TOTAL: Counter "node_btrfs_device_errors_total"
        ["devid", "type", "uuid"]
        "Errors reported for the device",
}

families! {
    SCRAPE, feature = "collector-prometheus",
    UP: Gauge "up" ["scraper"]
        "`1` if the last scrape of the endpoint worked, `0` if it failed.",
    SCRAPE_DURATION_SECONDS: Gauge "scrape_duration_seconds" ["scraper"]
        "How long the last scrape of the endpoint took, in seconds.",
    SCRAPE_SAMPLES_SCRAPED: Gauge "scrape_samples_scraped" ["scraper"]
        "The samples that ferrometer took from the endpoint in the last scrape, each bucket \
         of a histogram and each quantile of a summary counting as one.",
}

families! {
    INTERNAL, all(),
    FERROMETER_LOG_SHIPPER_LAG_SECONDS: Gauge "ferrometer_log_shipper_lag_seconds" ["shipper"]
        "The age of the oldest entry that the log shipper has read and its sink hasn't taken, \
         or whose place in the journal is still being saved, in seconds, `0` when there is none.",
    FERROMETER_FORWARDER_BUFFERED_METRICS: Gauge "ferrometer_forwarder_buffered_metrics" ["forwarder"]
        "The metrics that wait to be sent, those of a request in flight among them.",
    FERROMETER_FORWARDER_DROPPED_METRICS_TOTAL: Counter "ferrometer_forwarder_dropped_metrics_total" ["forwarder"]
        "The metrics that were lost because the buffer was full, or because the receiver refused \
         their request with `400`, `413` or `422`.",
    FERROMETER_FORWARDER_FAILED_REQUESTS_TOTAL: Counter "ferrometer_forwarder_failed_requests_total" ["forwarder"]
        "The requests that failed, for whatever reason.",
}

/// The families of each sub-collector of the system collector, by its name
/// in `collectors`, then those of the scraper, under `prometheus`, and of
/// ferrometer itself, under `internal`, in the order of the reference.
#[cfg(test)]
pub fn groups() -> Vec<(&'static str, Vec<&'static Family>)> {
    let list = |group: &'static [&'static Family]| group.to_vec();
    vec![
        #[cfg(feature = "collector-unix")]
        ("cpu", list(CPU)),
        #[cfg(feature = "collector-unix")]
        ("memory", list(MEMORY)),
        #[cfg(feature = "collector-unix")]
        ("disk", list(DISK)),
        #[cfg(feature = "collector-unix")]
        ("filesystem", list(FILESYSTEM)),
        #[cfg(feature = "collector-unix")]
        ("md", list(MD)),
        #[cfg(feature = "collector-unix")]
        (
            "hwmon",
            HWMON
                .iter()
                .copied()
                .chain(&*crate::collector::unix::HWMON_SENSOR_FAMILIES)
                .collect(),
        ),
        #[cfg(feature = "collector-unix")]
        ("netdev", list(NETDEV)),
        #[cfg(feature = "collector-unix")]
        ("loadavg", list(LOADAVG)),
        #[cfg(feature = "collector-unix")]
        ("uname", list(UNAME)),
        #[cfg(feature = "collector-unix")]
        ("pressure", list(PRESSURE)),
        #[cfg(feature = "collector-unix")]
        ("vmstat", list(VMSTAT)),
        #[cfg(feature = "collector-unix")]
        ("btrfs", list(BTRFS)),
        #[cfg(feature = "collector-prometheus")]
        ("prometheus", list(SCRAPE)),
        ("internal", list(INTERNAL)),
    ]
}

/// The families of `group`, one of `groups`.
#[cfg(all(test, feature = "collector-unix"))]
pub fn of(group: &str) -> Vec<&'static Family> {
    let found = groups().into_iter().find(|(name, _)| *name == group);
    found.unwrap_or_else(|| panic!("no group {group}")).1
}

/// Asserts that each of `metrics` is of one of `families`, of its type and
/// without a label that it doesn't list, but for those of `static_labels`.
#[cfg(test)]
pub fn assert_of_families(metrics: &[Metric], families: &[&Family]) {
    for metric in metrics {
        let name = &*metric.name;
        let family = families.iter().find(|family| family.name == name);
        let family = family.unwrap_or_else(|| panic!("{name} isn't one of the families"));
        assert_eq!(metric.metric_type, family.kind, "{name}");
        let unlisted: Vec<&String> = metric
            .labels
            .keys()
            .filter(|label| !family.labels.contains(&label.as_str()))
            .collect();
        assert!(
            unlisted.is_empty(),
            "{name} has the labels {unlisted:?}, which its family doesn't list"
        );
    }
}

/// Asserts that `metrics` have a series of each of `families`, and among
/// them each label that the family lists.
#[cfg(test)]
pub fn assert_each_family(metrics: &[Metric], families: &[&Family]) {
    for family in families {
        let series: Vec<&Metric> = metrics
            .iter()
            .filter(|metric| &*metric.name == family.name)
            .collect();
        assert!(!series.is_empty(), "no series of {}", family.name);
        for label in family.labels {
            assert!(
                series
                    .iter()
                    .any(|metric| metric.labels.contains_key(*label)),
                "no series of {} has the label {label}",
                family.name
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn each_family_has_a_name_of_its_own_and_its_labels_in_order() {
        let mut names = BTreeSet::new();
        for (group, families) in groups() {
            for family in families {
                let name = family.name;
                assert!(names.insert(name), "two families are named {name}");
                assert!(family.labels.is_sorted(), "{name} of {group}");
                assert!(!family.help.is_empty(), "{name} of {group} has no help");
            }
        }
    }
}
