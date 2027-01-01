# ferrometer

A lightweight telemetry collector for Linux hosts, written in Rust. It reads
the metrics of the host from `/proc` and `/sys`, scrapes Prometheus
endpoints, and sends the metrics over OTLP to a receiver such as
VictoriaMetrics or Grafana Mimir. It ships the systemd journal to Grafana
Loki. A small alternative to Grafana Alloy and the OpenTelemetry Collector
for a host that needs only that: it runs in about 12 MB of memory.

## Features

- **System metrics** from `/proc` and `/sys`: CPU, with its frequencies, its
  governor and its throttling, memory, disks, with discards and flushes,
  filesystems, network interfaces, load, pressure, software RAID, the
  errors of btrfs devices, and sensors, such as the temperatures of drives,
  processors and memory, fans and voltages.
  They have the names that node_exporter gives them.
- **A Prometheus scraper** for any endpoint in the Prometheus text format,
  with the `up` series that Prometheus reports for a target.
- **The journal to Loki**, through Loki's protobuf push API with snappy,
  with stream labels and structured metadata from the fields of each entry.
  A cursor on the disk carries the shipping over a restart, and while Loki
  is down the journal is the buffer.
- **OTLP over HTTP**, compressed with gzip, with a buffer in memory and
  backoff to ride out an outage of the receiver.
- **Authentication and TLS** on every endpoint: Basic, a bearer token or an
  `Authorization` header of its own, mutual TLS and private authorities.
  Secrets come from files, the environment or systemd's credentials,
  encrypted or not.
- **A strict configuration**, in one TOML file with placeholders. A key
  that ferrometer doesn't know or a variable that isn't set stops it at its
  start.
- **A hardened systemd unit**, which runs it as a transient user in a
  locked-down sandbox.

## What it needs

- Linux on x86_64 or aarch64, with systemd.
- A receiver of OTLP over HTTP for the metrics, such as VictoriaMetrics,
  Grafana Mimir or the OpenTelemetry Collector.
- Grafana Loki for the logs, if they are to be shipped.

## Getting ferrometer

Each [release](https://github.com/rkivalin/ferrometer/releases) has `.deb`
and Arch packages and archives of the binary for x86_64 and aarch64 Linux.
On Debian and Ubuntu, with the number of the
[latest release](https://github.com/rkivalin/ferrometer/releases/latest) in
place of `<version>`:

```sh
curl -fLO https://github.com/rkivalin/ferrometer/releases/download/v<version>/ferrometer_<version>-1_amd64.deb
sudo apt install ./ferrometer_<version>-1_amd64.deb
```

[Installing ferrometer](doc/install.md) covers Arch Linux, the archives,
checking a download and building from source.

## A minimal configuration

`/etc/ferrometer/config.toml`, to send the metrics of the host to
VictoriaMetrics and its journal to Loki:

```toml
[instance]
name = "web-1"

[metrics.collectors.system]
type = "unix"

[metrics.forwarders.victoriametrics]
type = "otlphttp"
endpoint = "http://metrics.example.com:8428/opentelemetry"

[metrics.forwarders.victoriametrics.resource-attributes]
"service.name" = "ferrometer"
"service.instance.id" = "${instance.name}"

[logs.shippers.journal.source]
type = "journald"

[logs.shippers.journal.sink]
type = "loki"
endpoint = "http://loki.example.com:3100"
```

Check it, then start the unit:

```sh
ferrometer config-check
sudo systemctl enable --now ferrometer
```

## Documentation

- [Installing ferrometer](doc/install.md)
- [Configuration](doc/configuration.md)
- [Metrics](doc/metrics.md)
- [Logs](doc/logs.md)
- [Running in production](doc/production.md)
- [Upgrading](doc/upgrading.md)

The same pages are at <https://kivalin.dev/ferrometer/docs/>, as of the
latest release.

## Development

A build needs what
[Building from source](doc/install.md#building-from-source) lists. Before a
commit:

```sh
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo clippy --all-targets --locked --no-default-features -- -D warnings
cargo test --locked
```

The tests of the journal source read the journal of the host, and pass
without checking anything where there is none. [AGENTS.md](AGENTS.md)
describes the layout of the code and how to build, try and test it.

## Security

Report a vulnerability in private, as [SECURITY.md](SECURITY.md) says. Only
the newest release gets fixes.

## License

ferrometer is under the MIT license, in [LICENSE](LICENSE). The protocol
definitions under `proto/opentelemetry/` are from the OpenTelemetry project,
under the Apache License 2.0, in
[proto/opentelemetry/LICENSE](proto/opentelemetry/LICENSE).
