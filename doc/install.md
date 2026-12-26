# Installing ferrometer

This guide installs ferrometer on a Linux host with its systemd unit, and
goes as far as the first metrics and logs at their receivers.
[Running in production](production.md) covers what to know once others
depend on them.

## What ferrometer needs

- **Linux on x86_64 or aarch64, with systemd.** The packages and the binary
  need glibc 2.34 or later and libsystemd, which Debian 12, Ubuntu 22.04
  and their successors have.
- **A receiver of OTLP over HTTP**, for the metrics, such as VictoriaMetrics,
  Grafana Mimir or the OpenTelemetry Collector.
- **Grafana Loki**, for the logs, if they are to be shipped. ferrometer
  sends structured metadata by default, which Loki takes from version 3.0
  on, or with `allow_structured_metadata` set
  ([Structured metadata](logs.md#structured-metadata)).

ferrometer keeps nothing on the disk but the place in the journal that its
log shippers have reached. It takes about 12 MB of memory, more while a
receiver is down ([Memory](production.md#memory)).

## Getting ferrometer

Each [release](https://github.com/rkivalin/ferrometer/releases) has packages
for Debian, Ubuntu and Arch Linux, archives of the binary, and a
`SHA256SUMS` file signed by the maintainer.

<!-- github -->
Below, put the number of the
[latest release](https://github.com/rkivalin/ferrometer/releases/latest) in
place of `<version>`.
<!-- /github -->

### Debian and Ubuntu

```sh
curl -fLO https://github.com/rkivalin/ferrometer/releases/download/v<version>/ferrometer_<version>-1_amd64.deb
sudo apt install ./ferrometer_<version>-1_amd64.deb
```

On aarch64, the package is `ferrometer_<version>-1_arm64.deb`. It installs
the binary as `/usr/bin/ferrometer`, the systemd unit, and an example
configuration as `/etc/ferrometer/config.toml`. The unit stays disabled
until it is enabled, since the configuration has to be filled in first, and
an upgrade restarts it if it runs.

### Arch Linux

```sh
curl -fLO https://github.com/rkivalin/ferrometer/releases/download/v<version>/ferrometer-<version>-1-x86_64.pkg.tar.zst
sudo pacman -U ferrometer-<version>-1-x86_64.pkg.tar.zst
```

On aarch64, the package is `ferrometer-<version>-1-aarch64.pkg.tar.zst`. It
installs the same files as the `.deb`, and leaves the unit disabled too.

### The binary

`ferrometer-<version>-x86_64-linux.tar.gz` and
`ferrometer-<version>-aarch64-linux.tar.gz` hold a folder of their own
name, with the binary, the unit and the example configuration. The unit
runs `/usr/bin/ferrometer`:

```sh
curl -fLO https://github.com/rkivalin/ferrometer/releases/download/v<version>/ferrometer-<version>-x86_64-linux.tar.gz
tar -xzf ferrometer-<version>-x86_64-linux.tar.gz
cd ferrometer-<version>-x86_64-linux
sudo install -m 0755 ferrometer /usr/bin/ferrometer
sudo install -m 0644 ferrometer.service /etc/systemd/system/ferrometer.service
sudo install -d /etc/ferrometer
sudo install -m 0644 config.toml /etc/ferrometer/config.toml
sudo systemctl daemon-reload
```

### Checking a download

`SHA256SUMS` lists the checksums of every file of a release, and
`SHA256SUMS.asc` is its signature by the key that GitHub has for the
maintainer:

```sh
curl -fLO https://github.com/rkivalin/ferrometer/releases/download/v<version>/SHA256SUMS
curl -fLO https://github.com/rkivalin/ferrometer/releases/download/v<version>/SHA256SUMS.asc
curl -fsSL https://github.com/rkivalin.gpg | gpg --import
gpg --verify SHA256SUMS.asc SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS
```

The tags of the releases are signed with the same key.

## Configuring ferrometer

The configuration is `/etc/ferrometer/config.toml`. The example that the
packages install has the system collector and no forwarder, so ferrometer
doesn't start with it as it is: it needs somewhere to send the metrics. A
configuration that sends the metrics of the host to VictoriaMetrics and its
journal to Loki:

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

`instance.name` names the host: every log entry has it as the label
`instance`, and the resource attribute `service.instance.id` gives it to
the metrics ([Telling hosts apart](metrics.md#telling-hosts-apart)).
[Configuration](configuration.md) has all the settings. Check the file:

```sh
ferrometer config-check
```

which prints `Configuration is valid. 1 collector(s), 1 forwarder(s), 1 log
shipper(s) configured.`, or what is wrong. A receiver that needs
credentials or TLS takes a few more settings
([Authentication](production.md#authentication)).

## Starting ferrometer

### With systemd

```sh
sudo systemctl enable --now ferrometer
journalctl -u ferrometer -f
```

A started ferrometer logs:

```text
ferrometer::log::shipper: log shipper started source="journal" sink="journal"
ferrometer::pipeline: pipeline started collectors=1 forwarders=1
```

What goes wrong before that is logged as an error, and ferrometer exits: a
setting that the configuration doesn't have or can't take, a secret that
it can't read, a journal that it can't open. systemd starts it again 5
seconds later, until the cause is fixed
([Stopping and restarting](production.md#stopping-and-restarting)). A
receiver that can't be reached doesn't keep it from starting: it logs
`forward failed` or `log ship failed` at `warn`, and tries again.

### Seeing data arrive

The metrics arrive within one interval, 15 seconds by default: in
VictoriaMetrics, `node_load1` has a series with `service.instance.id` set to
`web-1`. The logs arrive within `batch-wait`, 5 seconds: in Loki,
`{instance="web-1"}` finds them. A new shipper begins at the end of the
journal, so only what is logged from then on arrives.

At `debug`, ferrometer's own log has a line for each request that a receiver
took, `forwarded metrics` or `shipped log batch`
([ferrometer's own log](production.md#ferrometers-own-log)).

### In the foreground

To try a configuration without the unit, as a user who may read the
journal, such as a member of `systemd-journal`:

```sh
ferrometer config-check --config config.toml
ferrometer run --config config.toml -v
```

Ctrl-C stops it. Outside the unit, `STATE_DIRECTORY` isn't set, so a log
shipper needs a
[`cursor-file`](configuration.md#logsshippersnamesourcecursor-file) of its
own, such as `cursor-file = "/var/tmp/ferrometer/journal.cursor"`.

## Building from source

A build needs Rust 1.88 or later, a C compiler, `protoc`, `pkg-config` and
the headers of libsystemd: on Debian and Ubuntu, the packages `gcc`,
`protobuf-compiler`, `pkg-config` and `libsystemd-dev`, and on Arch Linux
`gcc`, `protobuf`, `pkgconf` and `systemd-libs`.

```sh
git clone https://github.com/rkivalin/ferrometer
cd ferrometer
cargo build --release --locked
```

The binary is `target/release/ferrometer`, and `examples/` has the unit,
`ferrometer.service`, and the configuration, `config.toml`.

A build from source reports the version of `Cargo.toml`, unless
`FERROMETER_VERSION` in the environment of the build names another.

### Features

A build has five features, all of them by default:

| Feature | What it brings |
| ------- | -------------- |
| `collector-unix` | collectors of `type = "unix"`, the system metrics |
| `collector-prometheus` | collectors of `type = "prometheus"`, the scraper |
| `forwarder-otlphttp` | forwarders of `type = "otlphttp"`. Its build needs `protoc`. |
| `log-source-journald-systemd` | the `journald` source of log shippers. Its build needs `pkg-config` and the headers of libsystemd, and the host needs libsystemd. |
| `log-sink-loki` | the `loki` sink of log shippers |

A configuration with a collector or a forwarder of a type that the build
leaves out passes `ferrometer config-check`, and stops `ferrometer run` at
its start. Every configuration has a forwarder, so a build without
`forwarder-otlphttp` can only check one. Log shippers need both log
features: a build that lacks one of them runs, but ships no logs.

A build for a host without systemd leaves both out:

```sh
cargo build --release --locked --no-default-features \
  --features collector-unix,collector-prometheus,forwarder-otlphttp
```

## Next

- [Metrics](metrics.md): what the collectors give, and scraping
  Prometheus endpoints.
- [Logs](logs.md): labels, structured metadata and what happens when Loki
  refuses a batch.
- [Running in production](production.md): credentials, TLS, the sandbox,
  outages and ferrometer's own log.
