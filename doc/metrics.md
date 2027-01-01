# Metrics

Collectors gather metrics, and forwarders send them to a receiver over
OTLP. The system collector reads the host from `/proc` and `/sys`, a
scraper reads an endpoint in the Prometheus text format, and a third kind of
collector reports ferrometer itself. Every forwarder gets the metrics of
every collector.

## How collection works

Each collector collects as soon as ferrometer starts, and then every
[`interval`](configuration.md#metricscollectorsnameinterval), 15 seconds by
default. A collection that takes longer than
[`max-runtime`](configuration.md#metricscollectorsnamemax-runtime) is
ended. A collector's
[`static-labels`](configuration.md#metricscollectorsnamestatic-labels) are
added to each of its metrics.

## Telling hosts apart

ferrometer adds no label of its own that names the host. To tell the
metrics of several hosts apart, give them a resource attribute, as the
OpenTelemetry conventions do:

```toml
[metrics.forwarders.victoriametrics.resource-attributes]
"service.name" = "ferrometer"
"service.instance.id" = "${instance.name}"
```

or a static label on each collector:

```toml
[metrics.collectors.system.static-labels]
instance = "web-1"
```

`node_uname_info` carries the name that the kernel has for the host, in
`nodename`, either way.

### Resource attributes

The [`resource-attributes`](configuration.md#metricsforwardersnameresource-attributes)
of a forwarder go with every request, apart from the labels of each metric.
VictoriaMetrics adds them to every series as labels, with their names as
they are, such as `service.instance.id`. Other receivers have rules of their
own.

## The system collector

A collector of `type = "unix"` reads the host: CPU, memory, disks,
filesystems, software RAID, btrfs, sensors, network interfaces, the load,
the pressure and the kernel. Its metrics have the names that
[node_exporter](https://github.com/prometheus/node_exporter) gives them where
it has them, so that queries and dashboards made for it work. The collector
needs no privileges.

It runs the sub-collectors that
[`collectors`](configuration.md#metricscollectorsnamecollectors) lists, all
twelve by default. A sub-collector that fails or doesn't answer is left out
until it works again, and the others go on
([ferrometer's own log](production.md#ferrometers-own-log)).

### cpu

From `/proc/stat` and `/sys/devices/system/cpu/`. `cpu` is the number of a
CPU, a thread of a core where the processor has several for each. `package`
is the number of a physical package, or socket, and `core` that of a core
in its package, which another package can have too.

| Metric | Type | Labels | What |
| ------ | ---- | ------ | ---- |
| `node_cpu_seconds_total` | counter | `cpu`, `mode` | seconds spent in each mode: `user`, `nice`, `system`, `idle`, `iowait`, `irq`, `softirq` and `steal` |
| `node_cpu_scaling_frequency_hertz` | gauge | `cpu` | the frequency now |
| `node_cpu_scaling_frequency_min_hertz`, `node_cpu_scaling_frequency_max_hertz` | gauge | `cpu` | the limits that the frequency governor keeps to |
| `node_cpu_frequency_min_hertz`, `node_cpu_frequency_max_hertz` | gauge | `cpu` | the limits of the hardware |
| `node_cpu_scaling_governor` | gauge, `1` | `cpu`, `governor` | the frequency governor |
| `node_cpu_core_throttles_total` | counter | `core`, `package` | times the core was slowed down for its temperature, once for all the threads of the core |
| `node_cpu_package_throttles_total` | counter | `package` | times the package was slowed down for its temperature |

The frequencies and the governor are missing where the kernel doesn't
expose them, as in many virtual machines, and the counts of throttling
where it doesn't count them, as on most processors that aren't Intel's. A
mode that the kernel doesn't count is `0`.

### memory

From `/proc/meminfo`, in bytes, as gauges without labels:
`node_memory_MemTotal_bytes`, `node_memory_MemFree_bytes`,
`node_memory_MemAvailable_bytes`, `node_memory_Buffers_bytes`,
`node_memory_Cached_bytes`, `node_memory_Dirty_bytes`,
`node_memory_SwapTotal_bytes`, `node_memory_SwapFree_bytes`,
`node_memory_SwapCached_bytes`, `node_memory_Shmem_bytes`,
`node_memory_SReclaimable_bytes` and `node_memory_SUnreclaim_bytes`. Each
has the field of the same name in `/proc/meminfo`, and those that the
kernel doesn't have are missing.

### disk

From `/proc/diskstats`, for the devices that
[`disk-devices`](configuration.md#metricscollectorsnamedisk-devices) takes,
whole disks by default. Each has the label `device`, the name of the
device, such as `nvme0n1` or `sda`.

| Metric | Type | What |
| ------ | ---- | ---- |
| `node_disk_reads_completed_total`, `node_disk_writes_completed_total` | counter | reads and writes completed |
| `node_disk_read_bytes_total`, `node_disk_written_bytes_total` | counter | bytes read and written |
| `node_disk_read_time_seconds_total`, `node_disk_write_time_seconds_total` | counter | seconds spent on reads and on writes |
| `node_disk_io_now` | gauge | requests in progress |
| `node_disk_io_time_seconds_total` | counter | seconds during which the device was busy |
| `node_disk_discards_completed_total` | counter | discards completed |
| `node_disk_discarded_sectors_total` | counter | sectors of 512 bytes discarded |
| `node_disk_discard_time_seconds_total` | counter | seconds spent on discards |
| `node_disk_flush_requests_total` | counter | flushes completed |
| `node_disk_flush_requests_time_seconds_total` | counter | seconds spent on flushes |

The discards need Linux 4.18 or later, and the flushes Linux 5.5.

### filesystem

From `/proc/self/mountinfo`, with the size and the free space of each
filesystem from `statvfs`. Each has the labels `device`, what is mounted,
such as `/dev/nvme0n1p2`, `mountpoint` and `fstype`.

| Metric | Type | What |
| ------ | ---- | ---- |
| `node_filesystem_size_bytes` | gauge | the size |
| `node_filesystem_free_bytes` | gauge | the free space, that reserved for root included |
| `node_filesystem_avail_bytes` | gauge | the free space that other users can use |
| `node_filesystem_files` | gauge | inodes |
| `node_filesystem_files_free` | gauge | free inodes |
| `node_filesystem_readonly` | gauge, `0` or `1` | `1` if the filesystem is read-only |
| `node_filesystem_device_error` | gauge, `0` or `1` | `1` if `statvfs` failed or hasn't returned |

Filesystems of these types are always left out: `sysfs`, `proc`,
`devtmpfs`, `devpts`, `tmpfs`, `securityfs`, `cgroup`, `cgroup2`, `pstore`,
`debugfs`, `hugetlbfs`, `mqueue`, `configfs`, `fusectl`, `tracefs`, `bpf`,
`nsfs`, `ramfs`, `rpc_pipefs`, `nfsd`, `efivarfs`, `autofs`, `binfmt_misc`,
`overlay`, `squashfs`, `erofs`, `iso9660` and `selinuxfs`. Of the others,
[`filesystem-fs-types`](configuration.md#metricscollectorsnamefilesystem-fs-types)
and [`filesystem-mount-points`](configuration.md#metricscollectorsnamefilesystem-mount-points)
take those whose type and mount point they match, all by default.

A device that is mounted several times, as with bind mounts, is reported
once, at the mount of its root, unless
[`filesystem-dedupe-devices`](configuration.md#metricscollectorsnamefilesystem-dedupe-devices)
is `false`. Network filesystems are reported too. One whose server stops
answering, and any other whose `statvfs` fails, has
`node_filesystem_device_error` at `1`, and its size, free space and inodes
are missing until it answers again.

In PromQL, this finds a filesystem that has become read-only, such as after
an error of its disk, or that doesn't answer:

```promql
node_filesystem_readonly == 1 or node_filesystem_device_error == 1
```

Leave out by their `mountpoint` those that are read-only on purpose, and
those that ferrometer can't reach, which is an error too: a mount below a
directory that only root may enter, such as the volume of a container, or one
that another mount hides. A mount that is read-only of a filesystem that
isn't, such as a bind mount, has `node_filesystem_readonly` at `0`, where
node_exporter gives `1`.

### md

The arrays of Linux software RAID, from `/sys/block/md*/md/`. Each has the
label `device`, the name of the array, such as `md0`, and the metrics of a
member have `disk` too, the name of the member, such as `sda1`.

| Metric | Type | Labels | What |
| ------ | ---- | ------ | ---- |
| `node_md_info` | gauge, `1` | `device`, `level`, `metadata_version`, `uuid`, `consistency_policy` | what the array is, with the labels that it has |
| `node_md_degraded` | gauge | `device` | members missing or failed: `0` on a healthy array, and the one to alert on |
| `node_md_disks_required` | gauge | `device` | members that the array is made of |
| `node_md_disks` | gauge | `device`, `state` | members that are `active`, `failed` or `spare`, all three every time |
| `node_md_state` | gauge, `0` or `1` | `device`, `state` | `1` for what the array does, of `active`, `inactive`, `recovering`, `resync`, `check`, `repair` and `reshape`, all seven every time |
| `node_md_blocks` | gauge | `device` | the size, in blocks of 1024 bytes |
| `node_md_blocks_synced` | gauge | `device` | blocks in sync, as many as `node_md_blocks` when no sync runs |
| `node_md_sync_speed_bytes` | gauge | `device` | how fast a sync goes, in bytes per second, `0` when none runs |
| `node_md_mismatch_cnt` | gauge | `device` | sectors that disagreed at the last check |
| `node_md_chunk_size_bytes` | gauge | `device` | the size of a chunk |
| `node_md_last_sync_action` | gauge, `1` | `device`, `action` | the last sync that ran, such as `check` or `resync`, and `idle` until one has run since the host started |
| `node_md_disk_state` | gauge, `1` | `device`, `disk`, `state` | one series for each flag of the member, such as `in_sync`, `faulty`, `spare` or `write_mostly` |
| `node_md_disk_errors_total` | counter | `device`, `disk` | read errors that md corrected without taking the member out |
| `node_md_disk_size_bytes` | gauge | `device`, `disk` | the size that the array uses of the member |
| `node_md_disk_slot` | gauge | `device`, `disk` | the slot of the member, `-1` for a spare without one |
| `node_md_disk_bad_blocks` | gauge | `device`, `disk` | ranges of bad blocks recorded |
| `node_md_disk_unacknowledged_bad_blocks` | gauge | `device`, `disk` | ranges of bad blocks recorded and not yet acknowledged |

An array's reads and writes aren't among them: `md0` is in
`/proc/diskstats`, so a
[`disk-devices`](configuration.md#metricscollectorsnamedisk-devices) that
takes it, such as `"^(nvme\\d+n\\d+|sd[a-z]+|vd[a-z]+|md\\d+)$"`, gets them
from the `disk` sub-collector.

### hwmon

The sensors of the host, from `/sys/class/hwmon`: temperatures, fans,
voltages, currents, power, energy and humidity, of whatever the drivers of
the host register, such as drives, processors, memory and graphics cards.
Drive temperatures need neither `hddtemp` nor `smartctl`.

- NVMe drives register their sensors on their own.
- SATA and SAS drives need the `drivetemp` module, which the kernel doesn't
  load by itself:

  ```sh
  sudo modprobe drivetemp
  printf 'drivetemp\n' | sudo tee /etc/modules-load.d/drivetemp.conf
  ```

- Disks attached over USB aren't reached either way.

Each series has the labels `chip`, the device that the sensors belong to,
such as `nvme_nvme0` or `platform_coretemp_0`, and `sensor`, such as
`temp1`. When the device is a drive with a single block device, the series
also has `disk`, the name of that device, such as `nvme0n1` or `sda`, so
that it can be matched with the metrics of `disk` and `md`.

| Sensor | Reading | Limits | Alarms |
| ------ | ------- | ------ | ------ |
| temperature | `node_hwmon_temp_celsius` | `node_hwmon_temp_min_celsius`, `node_hwmon_temp_max_celsius`, `node_hwmon_temp_crit_celsius` | `node_hwmon_temp_alarm`, `node_hwmon_temp_crit_alarm` |
| fan | `node_hwmon_fan_rpm` | `node_hwmon_fan_min_rpm`, `node_hwmon_fan_max_rpm`, `node_hwmon_fan_crit_rpm` | `node_hwmon_fan_alarm`, `node_hwmon_fan_crit_alarm` |
| voltage | `node_hwmon_in_volts` | `node_hwmon_in_min_volts`, `node_hwmon_in_max_volts`, `node_hwmon_in_crit_volts` | `node_hwmon_in_alarm`, `node_hwmon_in_crit_alarm` |
| current | `node_hwmon_curr_amps` | `node_hwmon_curr_min_amps`, `node_hwmon_curr_max_amps`, `node_hwmon_curr_crit_amps` | `node_hwmon_curr_alarm`, `node_hwmon_curr_crit_alarm` |
| power | `node_hwmon_power_watt` | `node_hwmon_power_min_watt`, `node_hwmon_power_max_watt`, `node_hwmon_power_crit_watt` | `node_hwmon_power_alarm`, `node_hwmon_power_crit_alarm` |
| energy | `node_hwmon_energy_joule_total`, a counter | `node_hwmon_energy_min_joule`, `node_hwmon_energy_max_joule`, `node_hwmon_energy_crit_joule` | `node_hwmon_energy_alarm`, `node_hwmon_energy_crit_alarm` |
| humidity | `node_hwmon_humidity` | `node_hwmon_humidity_min`, `node_hwmon_humidity_max`, `node_hwmon_humidity_crit` | `node_hwmon_humidity_alarm`, `node_hwmon_humidity_crit_alarm` |

All but the energy reading are gauges, and each is there only where the
driver has it. The readings and the limits are in degrees Celsius,
revolutions per minute, volts, amperes, watts and joules, and humidity is
as the kernel gives it, in thousandths of a percent. An alarm is `0` or
`1`.

Two series name things rather than measure them:

- `node_hwmon_sensor_label`, `1`, with `chip`, `sensor` and `label`, the
  name that the driver gives a sensor, such as `Composite` or `Core 0`.
- `node_hwmon_chip_names`, `1`, with `chip` and `chip_name`, the name of
  the driver, such as `nvme`, `coretemp` or `drivetemp`, to pick a kind of
  chip across hosts.

A processor with many cores gives a series for each of them: a `coretemp`
chip alone can be over a hundred.
[`hwmon-chips`](configuration.md#metricscollectorsnamehwmon-chips) keeps
the chips that matter, such as `"^nvme"` or `"drivetemp"` for the drives.

### netdev

From `/proc/net/dev`, for the interfaces that
[`net-devices`](configuration.md#metricscollectorsnamenet-devices) takes.
Each is a counter with the label `device`, the name of the interface:
`node_network_receive_bytes_total`, `node_network_receive_packets_total`,
`node_network_receive_errs_total`, `node_network_receive_drop_total`,
`node_network_receive_fifo_total`, `node_network_receive_frame_total`,
`node_network_transmit_bytes_total`, `node_network_transmit_packets_total`,
`node_network_transmit_errs_total`, `node_network_transmit_drop_total`,
`node_network_transmit_fifo_total`, `node_network_transmit_colls_total` and
`node_network_transmit_carrier_total`.

### loadavg

From `/proc/loadavg`, as gauges without labels: `node_load1`, `node_load5`
and `node_load15`, the load averaged over 1, 5 and 15 minutes.

### uname

`node_uname_info`, `1`, with the labels `sysname`, `release`, `version`,
`machine` and `nodename`, as `uname` gives them: the kernel, its release
and build, the architecture and the name of the host.

`node_boot_time_seconds`, a gauge without labels, is when the host started,
in seconds since 1970, from `/proc/stat`: `time() - node_boot_time_seconds`
is how long it has been up, and a low value shows a host that restarted.

### pressure

From `/proc/pressure/`, the pressure stall information of the kernel: for
how long tasks have waited for a resource that the host is short of. Each is
a counter in seconds, without labels:

| Metric | Seconds during which |
| ------ | -------------------- |
| `node_pressure_cpu_waiting_seconds_total` | some task waited for a CPU |
| `node_pressure_io_waiting_seconds_total` | some task waited for I/O |
| `node_pressure_io_stalled_seconds_total` | all tasks that had work waited for I/O |
| `node_pressure_memory_waiting_seconds_total` | some task waited for memory |
| `node_pressure_memory_stalled_seconds_total` | all tasks that had work waited for memory |
| `node_pressure_irq_stalled_seconds_total` | all tasks that had work waited for interrupts to be handled |

`rate(node_pressure_memory_waiting_seconds_total[5m])` is the share of the
time, from `0` to `1`, in which the host was short of memory. The metrics
are missing where the kernel doesn't count them: some distributions need
`psi=1` on its command line, and those of the interrupts need Linux 6.1.

### vmstat

From `/proc/vmstat`, as counters without labels since the host started:

| Metric | What |
| ------ | ---- |
| `node_vmstat_oom_kill` | processes that the kernel killed as memory ran out |
| `node_vmstat_pgmajfault` | page faults that had to read from a disk |
| `node_vmstat_pswpin`, `node_vmstat_pswpout` | pages read from swap and written to it |

`increase(node_vmstat_oom_kill[1h]) > 0` finds a host that ran out of
memory, or a service on it that reached its own limit.

### btrfs

From `/sys/fs/btrfs/`, which has the errors of each device of a btrfs
filesystem from Linux 5.14 on:

| Metric | Type | Labels | What |
| ------ | ---- | ------ | ---- |
| `node_btrfs_device_errors_total` | counter | `uuid`, `devid`, `type` | errors of the device, by `type`: `write`, `read`, `flush`, `corruption` and `generation` |

`uuid` is that of the filesystem and `devid` the number of the device in it:
`btrfs filesystem show` lists the devices of each filesystem with theirs.
node_exporter has the labels `btrfs_dev_uuid` and `device` instead, so a
query made for it needs a change.

btrfs keeps the counts over a restart of the host, until
`btrfs device stats --reset` sets them to zero. So this finds a device that
had an error, in PromQL, until someone has seen to it:

```promql
node_btrfs_device_errors_total > 0
```

## Scraping Prometheus endpoints

A collector of `type = "prometheus"` asks an endpoint for its metrics in
the Prometheus text format, every `interval`, with the authentication and
the TLS of its settings. For HAProxy, whose documentation serves its
Prometheus exporter on port 8405:

```toml
[metrics.collectors.haproxy]
type = "prometheus"
url = "http://127.0.0.1:8405/metrics"

[metrics.collectors.haproxy.static-labels]
job = "haproxy"
```

Counters, gauges, histograms and summaries go on with their labels. A query
that matches the label `le` of a histogram has to name the bound in its
shortest form: `le="1.0"` goes on as `le="1"`
([What a scrape becomes](#what-a-scrape-becomes)).

### Scrape health

Every scrape also gives three series, as Prometheus does for its targets:

| Metric | What |
| ------ | ---- |
| `up` | `1` if the scrape worked, `0` if it didn't |
| `scrape_duration_seconds` | how long the scrape took |
| `scrape_samples_scraped` | the samples that ferrometer took from the endpoint, each bucket of a histogram and each quantile of a summary counting as one |

They have the collector's static labels, and `scraper`, the name of its
table. A scrape fails when the endpoint can't be reached, answers with a
status other than 2xx, takes longer than
[`scrape-timeout`](configuration.md#metricscollectorsnamescrape-timeout), or
gives a body that can't be read or isn't metrics, such as a login page. It
then gives no samples of the endpoint, and `up` is `0`: alert on `up == 0`
rather than on a series that goes missing. ferrometer logs the reason, as
`scrape target down` at `warn`, when the endpoint goes down, and not again
for each scrape.

## ferrometer itself

A collector of `type = "internal"` reports how ferrometer itself does. There
is none unless the configuration has one:

```toml
[metrics.collectors.self]
type = "internal"
```

It gives these metrics:

| Metric | Type | Labels | What |
| ------ | ---- | ------ | ---- |
| `ferrometer_log_shipper_lag_seconds` | gauge | `shipper` | the age of the oldest entry that the log shipper has read and Loki hasn't taken, or whose place in the journal is still being saved, `0` when there is none |
| `ferrometer_forwarder_buffered_metrics` | gauge | `forwarder` | the metrics that wait to be sent, those of a request in flight among them |
| `ferrometer_forwarder_dropped_metrics_total` | counter | `forwarder` | the metrics that were lost because the buffer was full, or because the receiver refused their request with `400`, `413` or `422` |
| `ferrometer_forwarder_failed_requests_total` | counter | `forwarder` | the requests that failed, for whatever reason |

### The lag of a log shipper

There is a series for each [log shipper](logs.md), with the name of its
table in `shipper`. While Loki is down, never answers, or keeps refusing the
same batch, the lag grows by a second each second, and after a stop or an
outage it falls as the shipper catches up. So alert on a lag that stays high
for some minutes. In PromQL, this finds a shipper that has been more than
ten minutes behind for five minutes:

```promql
min_over_time(ferrometer_log_shipper_lag_seconds[5m]) > 600
```

[When the receiver is down](production.md#logs) says what to look for then.
The lag doesn't show a journal that can't be read, from which the shipper
gets no entries: that is `log source read failed` in [ferrometer's own
log](production.md#ferrometers-own-log).

### What a forwarder loses

There is a series for each forwarder, with the name of its table in
`forwarder`. In PromQL, this finds one that lost metrics in the last 15
minutes:

```promql
increase(ferrometer_forwarder_dropped_metrics_total[15m]) > 0
```

These series go to the receiver with all others, so during an outage they
arrive only once it is over. [When the receiver is
down](production.md#metrics) says what to do about the loss.

## Sending over OTLP

A forwarder of `type = "otlphttp"` sends the metrics as OTLP over HTTP, in
protobuf, compressed with gzip unless
[`compression`](configuration.md#metricsforwardersnamecompression) is
`"none"`, to the [`endpoint`](configuration.md#metricsforwardersnameendpoint)
with `/v1/metrics` added. VictoriaMetrics, Grafana Mimir and the
OpenTelemetry Collector are such receivers.

What a forwarder can't send waits in a buffer in memory ([When the receiver
is down](production.md#when-the-receiver-is-down)).

## Advanced

### What a scrape becomes

- Counters stay counters and gauges stay gauges. A sample without a type
  goes on as a counter.
- A histogram goes on as counters: `<name>_bucket` for each of its buckets,
  with the bucket's upper bound in the label `le`, `<name>_sum` and
  `<name>_count`.
- A summary goes on as a gauge `<name>` for each of its quantiles, with the
  quantile in the label `quantile`, and as the counters `<name>_sum` and
  `<name>_count`.
- The `le` of a histogram and the `quantile` of a summary are written as
  plain decimal numbers, in the shortest form and without an exponent:
  `le="1e+06"` goes on as `le="1000000"`. The last bucket of a histogram has
  `le="+Inf"`. A bucket or a quantile that the endpoint doesn't declare as
  such, in a `# TYPE` line, keeps its label as the endpoint writes it.
- A sample goes on only if its name consists of ASCII letters, digits and
  underscores and doesn't start with a digit. One whose name has a colon, as
  the recording rules of Prometheus name them, is left out.
- A sample keeps the time that the endpoint gives it, and otherwise gets
  the time of the scrape.

### Metrics in OTLP

A counter goes out as a monotonic, cumulative sum and a gauge as a gauge,
each value a floating-point number. The labels of a metric are the
attributes of its data point, and the resource has the forwarder's
[resource attributes](#resource-attributes) and nothing else.
