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
[`max-runtime`](configuration.md#metricscollectorsnamemax-runtime) is ended
and gives nothing, and a collector never runs two collections at once: one
that is due while the last still runs waits for it.

Collections that run at the same time go to the forwarders together: one
that has ended waits for the others until a second after it began. Each
forwarder joins what it gets into requests of up
to [`request-max-metrics`](configuration.md#metricsforwardersnamerequest-max-metrics)
metrics, and holds what it couldn't send yet in a buffer
([Sending over OTLP](#sending-over-otlp)).

A metric is a counter or a gauge, with a value, labels and the time it was
read at. A collector's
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
of a forwarder go with every request, once for all its metrics, apart from
the labels of each one. VictoriaMetrics adds them to every series as
labels, with their names as they are, such as `service.instance.id`. Other
receivers keep them apart or turn them into labels by rules of their own,
which their documentation gives.

## The system collector

A collector of `type = "unix"` reads the host: CPU, memory, disks,
filesystems, software RAID, sensors, network interfaces, the load and the
kernel. Its metrics have the names that
[node_exporter](https://github.com/prometheus/node_exporter) gives them where
it has them, so that queries and dashboards made for it work. Everything it
reads can be read without privileges, so the sandbox of the systemd unit
doesn't keep it from anything.

It runs the sub-collectors that
[`collectors`](configuration.md#metricscollectorsnamecollectors) lists, all
nine by default. If a sub-collector can't read a file that it needs, such
as `/proc/stat`, the whole collection fails: ferrometer logs `collect
failed` at `warn` and sends nothing of the collector for that time. `md`
and `hwmon` skip what they can't read instead.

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

Filesystems of these types are always left out: `sysfs`, `proc`,
`devtmpfs`, `devpts`, `tmpfs`, `securityfs`, `cgroup`, `cgroup2`, `pstore`,
`debugfs`, `hugetlbfs`, `mqueue`, `configfs`, `fusectl`, `tracefs`, `bpf`,
`nsfs`, `ramfs`, `rpc_pipefs`, `nfsd`, `efivarfs`, `autofs`, `binfmt_misc`
and `overlay`. Of the others,
[`filesystem-fs-types`](configuration.md#metricscollectorsnamefilesystem-fs-types)
and [`filesystem-mount-points`](configuration.md#metricscollectorsnamefilesystem-mount-points)
take those whose type and mount point they match, all by default.

A device that is mounted several times, as with bind mounts, is reported
once, at the mount of its root, unless
[`filesystem-dedupe-devices`](configuration.md#metricscollectorsnamefilesystem-dedupe-devices)
is `false`. A filesystem whose `statvfs` fails is left out. Network
filesystems are reported too, and one whose server doesn't answer can hold
the collection up until `max-runtime` ends it.

ferrometer sees the mounts as its process has them. Under the systemd unit,
`ProtectHome=read-only` keeps `/home` and `/root` as they are, so that
their sizes are those of their filesystems.

### md

The arrays of Linux software RAID, from `/sys/block/md*/md/`, which anyone
may read: no `mdadm` and no privileges. On a host without the md module,
where `/proc/mdstat` is missing, it costs a single check. Each has the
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
It needs no daemon and no privileges, and drive temperatures need neither
`hddtemp` nor `smartctl`.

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
`temp1`. `chip` names the device rather than its number under
`/sys/class/hwmon`, which can change at every start of the host. When the
device is a drive with a single block device, the series also has `disk`,
the name of that device, such as `nvme0n1` or `sda`, so that it can be matched with
the metrics of `disk` and `md`.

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
`1`. A temperature of -273.15 °C or 65261.85 °C is what NVMe drives report
for a limit that isn't set, and is left out.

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

What it gets goes on as follows:

- Counters stay counters and gauges stay gauges. A sample without a type
  goes on as a counter.
- A histogram goes on as counters: `<name>_bucket` for each of its buckets,
  with the bucket's upper bound in the label `le`, `<name>_sum` and
  `<name>_count`.
- A summary goes on as a gauge `<name>` for each of its quantiles, with the
  quantile in the label `quantile`, and as the counters `<name>_sum` and
  `<name>_count`.
- The `le` of a histogram and the `quantile` of a summary that the endpoint
  declares as such, in a `# TYPE` line, are written as plain decimal
  numbers, in the shortest form and without an exponent: `le="1.0"` goes on
  as `le="1"`, and `le="1e+06"` as `le="1000000"`. The last bucket of a
  histogram has `le="+Inf"`. A query that matches `le` has to name it in
  this form, as in `demo_seconds_bucket{le="1"}`. A bucket or a quantile
  that comes without that declaration is a sample like any other, and keeps
  its label as the endpoint writes it.
- A sample goes on only if its name consists of ASCII letters, digits and
  underscores and doesn't start with a digit. One whose name has a colon, as
  the recording rules of Prometheus name them, is left out, and so is one
  whose name needs quotes, such as `{"http.requests"}`.
- The labels of a sample stay, and the collector's
  [`static-labels`](configuration.md#metricscollectorsnamestatic-labels)
  are added, in place of a label of the same name.
- A sample keeps the time that the endpoint gives it, and otherwise gets
  the time of the scrape.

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
gives a body that can't be read. It then gives no samples of the endpoint,
rather than the last ones again, and `up` is `0`: alert on `up == 0` rather
than on a series that goes missing. A scrape that
[`max-runtime`](configuration.md#metricscollectorsnamemax-runtime) ends
gives nothing at all, `up` included.

ferrometer logs a failure when the endpoint goes down, `scrape target down`
at `warn`, and when it comes back, `scrape target recovered` at `info` with
the number of scrapes that failed in between. The failures in between are
logged at `debug`.

## ferrometer itself

A collector of `type = "internal"` reports how ferrometer itself does. There
is none unless the configuration has one:

```toml
[metrics.collectors.self]
type = "internal"
```

It takes `interval`, `max-runtime` and `static-labels`, as every collector
does, and gives one metric:

| Metric | Type | Labels | What |
| ------ | ---- | ------ | ---- |
| `ferrometer_log_shipper_lag_seconds` | gauge | `shipper` | the age of the oldest entry that the log shipper has read and Loki hasn't taken, `0` when there is none |

There is a series for each [log shipper](logs.md) from the start on, with
the name of its table in `shipper`, and none without log shippers, also
where the build leaves their features out ([Features](install.md#features)).

The age counts from the time that the journal recorded the entry at. It is
`0` while a shipper waits for entries or collects a batch, and a few seconds
while it sends one, as the first entry of the batch has waited up to
[`batch-wait`](configuration.md#logsshippersnamesourcebatch-wait) for the
others. After a stop or an outage it starts as high as the shipper is
behind, and falls as the shipper catches up. While Loki is down, never
answers, or keeps refusing the same batch, it grows by a second each second.
So alert on a lag that stays high for some minutes. In PromQL, this finds a
shipper that has been more than ten minutes behind for five minutes, which
is a quarter of an hour after it got stuck:

```promql
min_over_time(ferrometer_log_shipper_lag_seconds[5m]) > 600
```

[When Loki refuses a batch](logs.md#when-loki-refuses-a-batch) says what to
look for then. The lag doesn't show a journal that can't be read, from which
the shipper gets no entries: that is `log source read failed` in
[ferrometer's own log](production.md#ferrometers-own-log).

## Sending over OTLP

A forwarder of `type = "otlphttp"` sends the metrics as OTLP over HTTP, in
protobuf, compressed with gzip unless
[`compression`](configuration.md#metricsforwardersnamecompression) is
`"none"`, to the [`endpoint`](configuration.md#metricsforwardersnameendpoint)
with `/v1/metrics` added. VictoriaMetrics, Grafana Mimir and the
OpenTelemetry Collector are such receivers.

- A counter is a monotonic, cumulative sum, and a gauge a gauge, with the
  value as a floating-point number and the time it was read at.
- The labels of a metric are the attributes of its data point.
- The resource of each request has the forwarder's
  [resource attributes](#resource-attributes), and nothing else.

A forwarder keeps the batches that it hasn't sent yet in a buffer of up to
[`buffer-max-metrics`](configuration.md#metricsforwardersnamebuffer-max-metrics)
metrics, and sends them oldest first. A request that fails, whether the
receiver can't be reached or answers with a status other than 2xx, goes
back to the front of the buffer, and the forwarder tries again after a wait
that grows from
[`backoff-initial`](configuration.md#metricsforwardersnamebackoff-initial)
to [`backoff-max`](configuration.md#metricsforwardersnamebackoff-max). It
logs `forward failed` at `warn` for every request that fails. When the
buffer is full, the oldest batches are dropped. [When the receiver is
down](production.md#when-the-receiver-is-down) says what that means in an
outage.

## Intervals and timeouts

| What | Setting | Default |
| ---- | ------- | ------- |
| how often a collector collects | [`interval`](configuration.md#metricscollectorsnameinterval) | 15 s |
| how long a collection may take | [`max-runtime`](configuration.md#metricscollectorsnamemax-runtime) | 5 s for `unix` and `internal`, 15 s for `prometheus` |
| how long a scrape may take | [`scrape-timeout`](configuration.md#metricscollectorsnamescrape-timeout) | 10 s |
| how long a request to the receiver may take | [`timeout`](configuration.md#metricsforwardersnametimeout) | 30 s |
| the first and the longest wait after a failed request | [`backoff-initial`](configuration.md#metricsforwardersnamebackoff-initial), [`backoff-max`](configuration.md#metricsforwardersnamebackoff-max) | 1 s, 5 min |
| how long an ended collection waits for others that run at the same time | none | 1 s from its start |

A shorter interval gives more samples, and fills the buffer of a forwarder
sooner while the receiver is down.
