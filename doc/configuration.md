# Configuration

ferrometer reads its configuration from `/etc/ferrometer/config.toml`, or
from the file that `--config` names. The file is TOML.
[examples/config.toml](../examples/config.toml) has the settings, most of
them in comments and set to their defaults, and the packages install it as
`/etc/ferrometer/config.toml`. It is a template without a forwarder, which
`ferrometer config-check` refuses until one is filled in.

- A key that ferrometer doesn't know is an error, and so is a key in the
  wrong table, so that a typo can't pass for a setting.
- The configuration needs at least one collector and one forwarder. Log
  shippers are optional.
- The file is read once, at the start. A change takes a restart:
  `sudo systemctl restart ferrometer`.
- A file that a setting names is best given by its full path. A relative
  path is taken from the directory that ferrometer runs in, which is `/`
  under the systemd unit.
- `ferrometer config-check` reads the file and checks it as
  `ferrometer run` does, but leaves its placeholders as they are and
  doesn't look for the variables that they name
  ([Placeholders](#placeholders)).

A **duration** is a whole number of seconds, minutes or hours: `"30s"`,
`"5m"`, `"1h"`. Other units, fractions and combinations, such as `"1d"`,
`"500ms"`, `"1.5h"` or `"1h30m"`, are refused, and so is a number without
quotes. A duration of zero, such as `"0s"`, is refused too, except for
[`batch-wait`](#logsshippersnamesourcebatch-wait). The longest duration is
a year, `"8760h"`, `"525600m"` or `"31536000s"`, and a longer one is
refused.

A **size** is a whole number of bytes, or a string with a unit: `K` or
`kB`, `M` or `MB`, `G` or `GB` for powers of 1000, and `KiB`, `MiB` or `GiB`
for powers of 1024, in upper or lower case. `"1M"` is 1000000 bytes, and
`"4MiB"` is 4194304.

A **regular expression** has the syntax of Rust's
[regex](https://docs.rs/regex/latest/regex/#syntax) crate, and matches
anywhere in a name unless `^` and `$` tie it to the start and the end. An
empty one matches every name. In a TOML string between double quotes a
backslash is written twice, `"^md\\d+$"`, and between single quotes once,
`'^md\d+$'`.

A **table of names**, such as `static-labels`, can have a table of its own
or be written inline:

```toml
[metrics.collectors.haproxy.static-labels]
job = "haproxy"
```

```toml
[metrics.collectors.haproxy]
type = "prometheus"
url = "http://127.0.0.1:8405/metrics"
static-labels = { job = "haproxy" }
```

A minimal configuration, which sends the metrics of the host to
VictoriaMetrics:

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
```

## Placeholders

Some settings take placeholders, which `ferrometer run` replaces when it
reads the configuration:

| Placeholder        | Becomes                                                     |
| ------------------ | ----------------------------------------------------------- |
| `${instance.name}` | [`instance.name`](#instancename)                             |
| `${version}`       | the version of ferrometer, as `ferrometer --version` prints it |
| `${env:VAR}`       | the value of the variable `VAR` in ferrometer's environment |

They are taken by the settings of credentials and of files: `username`,
`password`, `password-file`, `bearer-token`, `bearer-token-file`,
`authorization`, `client-cert-file`, `client-key-file` and `ca-cert-file`
wherever they are, the values of
[`resource-attributes`](#metricsforwardersnameresource-attributes), and
[`cursor-file`](#logsshippersnamesourcecursor-file). Anywhere else, such as
in an endpoint or a label, `${…}` stays as it is written.

A placeholder that ferrometer doesn't know and one without its closing `}`
are refused, by `ferrometer config-check` too. A variable that isn't set
stops `ferrometer run` with an error, but `ferrometer config-check` doesn't
look for it: it doesn't replace placeholders, so that a configuration can be
checked from a shell that lacks the service's environment.

The systemd unit sets `STATE_DIRECTORY` to `/var/lib/ferrometer`, and
`CREDENTIALS_DIRECTORY` to the directory of the service's credentials when
it loads any ([Secrets](production.md#secrets)).

## `[instance]`

### `instance.name`

Required. The name of this host, as in `"web-1"`. It can't be empty. Every
log entry gets it as the label `instance` ([Labels](logs.md#labels)), and
`${instance.name}` puts it where the configuration names it. The metrics
don't carry it unless the configuration puts it there, as a resource
attribute or a static label
([Telling hosts apart](metrics.md#telling-hosts-apart)).

## `[metrics.collectors.<name>]`

A collector gathers metrics on an interval. Each one has a table of its own,
under a name that the configuration chooses, such as `system` or
`haproxy`, which ferrometer's log lines use for it. The configuration needs
at least one.

### `metrics.collectors.<name>.type`

Required. What the collector reads:

- `"unix"`: the host itself, from `/proc` and `/sys`
  ([The system collector](metrics.md#the-system-collector)).
- `"prometheus"`: an endpoint in the Prometheus text format
  ([Scraping Prometheus endpoints](metrics.md#scraping-prometheus-endpoints)).
- `"internal"`: ferrometer itself
  ([ferrometer itself](metrics.md#ferrometer-itself)). It has no settings
  but those that every collector has.

Any other type is refused. A type that the build of ferrometer leaves out
passes `ferrometer config-check`, and stops `ferrometer run` at its start
([Features](install.md#features)).

### `metrics.collectors.<name>.interval`

How often the collector collects, as a duration. Default: `"15s"`. It has
to be at least `"1s"`.

A collection that is still running when the next one is due delays it, so
the collections of one collector never overlap, and the ones that were due
meanwhile are skipped.

### `metrics.collectors.<name>.max-runtime`

How long a collection may take, as a duration. Default: `"5s"` with
`type = "unix"` or `"internal"`, and `"15s"` with `type = "prometheus"`. A
collection that takes longer is ended and gives no metrics, and ferrometer
logs `collector exceeded max_runtime, aborted` at `warn`. It has to be at
least `"1s"`.

The system collector reads files that answer at once, but asking for the
size of a network filesystem whose server doesn't answer can wait. The
collector of ferrometer itself waits for nothing. For a scraper, it has to
be longer than
[`scrape-timeout`](#metricscollectorsnamescrape-timeout), as a scrape that
`max-runtime` ends gives no `up` sample. A configuration where it isn't is
refused, also where one of the two is the default: a `scrape-timeout` of
`"15s"` or more needs a `max-runtime` of its own.

### `metrics.collectors.<name>.static-labels`

Labels that every metric of the collector gets, as a table of names and
values, such as `{ job = "haproxy", role = "edge" }`. Default: none. A
static label takes the place of a label of the same name that a metric
has, whether ferrometer made it or scraped it. ferrometer adds no label of
its own, such as the name of the host.

The settings below come with `type = "unix"`.

### `metrics.collectors.<name>.disk-devices`

The block devices that the `disk` sub-collector reports, as a regular
expression over their names in `/proc/diskstats`. Default:
`"^(nvme\\d+n\\d+|sd[a-z]+|vd[a-z]+)$"`, which takes whole NVMe, SCSI and
virtio disks and leaves out their partitions. Adding `md\\d+`, as in
`"^(nvme\\d+n\\d+|sd[a-z]+|vd[a-z]+|md\\d+)$"`, adds the arrays of software
RAID. An expression that isn't valid is refused.

### `metrics.collectors.<name>.net-devices`

The network interfaces that the `netdev` sub-collector reports, as a regular
expression over their names. Default: `"^(eth|en|wl|bond)"`, the names that
begin with `eth`, `en`, `wl` or `bond`, which leaves out `lo`, bridges and
the interfaces of containers. An expression that isn't valid is refused.

### `metrics.collectors.<name>.filesystem-mount-points`

The filesystems that the `filesystem` sub-collector reports, as a regular
expression over their mount points. Default: `""`, every mount point. It
applies after the types of filesystems that are always left out
([filesystem](metrics.md#filesystem)). An expression that isn't valid is
refused.

### `metrics.collectors.<name>.filesystem-fs-types`

The filesystems that the `filesystem` sub-collector reports, as a regular
expression over their types, such as `"^(ext4|xfs|btrfs)$"`. Default: `""`,
every type that isn't always left out. An expression that isn't valid is
refused.

### `metrics.collectors.<name>.filesystem-dedupe-devices`

Whether the `filesystem` sub-collector reports a device once however many
times it is mounted, as with bind mounts. Default: `true`. Of the mounts of a
device, the one that mounts its root, `/`, is reported, and among several,
the first of their mount points in sorted order. With `false`, every mount
point is reported.

### `metrics.collectors.<name>.hwmon-chips`

The chips that the `hwmon` sub-collector reports, as a regular expression
over their names, the value of the `chip` label. Default: `""`, every chip.
`"^nvme"` keeps the NVMe drives and `"drivetemp"` the SATA and SAS drives,
and `"^nvme|drivetemp"` both ([hwmon](metrics.md#hwmon)). An expression
that isn't valid is refused.

### `metrics.collectors.<name>.collectors`

The sub-collectors to run, as a list of their names: `"cpu"`, `"memory"`,
`"disk"`, `"filesystem"`, `"md"`, `"hwmon"`, `"netdev"`, `"loadavg"` and
`"uname"`. Default: all nine. A name that isn't one of them is refused. A
sub-collector that can't read a file it needs fails the whole collection,
which then gives no metrics ([The system
collector](metrics.md#the-system-collector)).

The settings below come with `type = "prometheus"`.

### `metrics.collectors.<name>.url`

Required with this type. The URL of the endpoint, `http` or `https`, as in
`"http://127.0.0.1:8405/metrics"`. It is used as it is written. An empty
URL is refused.

### `metrics.collectors.<name>.scrape-timeout`

How long a scrape may take, from the request to the end of the answer, as a
duration. Default: `"10s"`. A scrape that takes longer fails, and `up` is
`0` for it. It has to be at least `"1s"`, and shorter than
[`max-runtime`](#metricscollectorsnamemax-runtime).

### `metrics.collectors.<name>.username`

The user name for HTTP Basic authentication, with
[`password`](#metricscollectorsnamepassword) or
[`password-file`](#metricscollectorsnamepassword-file). It takes
placeholders.

A collector, a forwarder or a sink uses one way to authenticate at most:
Basic authentication, a bearer token, or an `Authorization` header of its
own. Settings of two of them together are refused, and so are a user name
without a password and a password without a user name. Without any,
requests carry no credentials ([Authentication](production.md#authentication)).

### `metrics.collectors.<name>.password`

The password for Basic authentication, written in the configuration, as in
`"${env:HAPROXY_PASSWORD}"`. It takes placeholders. It is refused together
with `password-file`.

### `metrics.collectors.<name>.password-file`

A file that holds the password for Basic authentication. White space at its
ends is left out. ferrometer reads it once, when it starts, and a file that
it can't read stops it. Under the systemd unit, the file is a credential,
as in `"${env:CREDENTIALS_DIRECTORY}/haproxy-password"`
([Secrets](production.md#secrets)). It takes placeholders.

### `metrics.collectors.<name>.bearer-token`

A token that requests carry as `Authorization: Bearer` and the token,
written in the configuration. It takes placeholders. It is refused together
with `bearer-token-file`.

### `metrics.collectors.<name>.bearer-token-file`

A file that holds the bearer token. White space at its ends is left out.
ferrometer reads it once, when it starts, and a file that it can't read
stops it. It takes placeholders.

### `metrics.collectors.<name>.authorization`

The whole value of the `Authorization` header, for a scheme that the other
settings don't cover, as in `"Token ${env:API_TOKEN}"`. It is sent as it is
written once its placeholders are replaced.

### `metrics.collectors.<name>.client-cert-file`

A file of the client certificate, with the certificates that its issuer
needs, in PEM, for mutual TLS. It holds the private key too, unless
[`client-key-file`](#metricscollectorsnameclient-key-file) names another
file. A file that ferrometer can't read, or a key that it can't use, stops
it when it starts ([TLS](production.md#tls)). It takes placeholders.

### `metrics.collectors.<name>.client-key-file`

A file of the private key of `client-cert-file`, in PEM. It is refused
without `client-cert-file`. It takes placeholders.

### `metrics.collectors.<name>.ca-cert-file`

A file of the certificates of authorities to trust on top of those that the
system trusts, in PEM: for an endpoint whose certificate a private
authority issued. It works with or without a client certificate. A file
that ferrometer can't read or parse stops it when it starts. It takes
placeholders.

## `[metrics.forwarders.<name>]`

A forwarder sends the metrics of every collector to a receiver. Each one has
a table of its own, under a name that the configuration chooses, such as
`victoriametrics`, which ferrometer's log lines use for it. The
configuration needs at least one. With several, each gets every metric and
keeps a buffer of its own ([Sending over OTLP](metrics.md#sending-over-otlp)).

### `metrics.forwarders.<name>.type`

Required. `"otlphttp"`, OTLP over HTTP. It is the only type, and the
settings below are its own.

### `metrics.forwarders.<name>.endpoint`

Required. The URL of the receiver's OTLP over HTTP, without
`/v1/metrics`, which ferrometer adds unless the URL ends with it. For
VictoriaMetrics, `"http://metrics.example.com:8428/opentelemetry"` sends to
`/opentelemetry/v1/metrics`. Slashes at its end are left out. An empty URL
is refused.

### `metrics.forwarders.<name>.username`

The user name for HTTP Basic authentication at the receiver, as
[`username`](#metricscollectorsnameusername) is for a scraper, with the
same rules.

### `metrics.forwarders.<name>.password`

The password for Basic authentication, written in the configuration, as
[`password`](#metricscollectorsnamepassword) is for a scraper.

### `metrics.forwarders.<name>.password-file`

A file that holds the password for Basic authentication, as
[`password-file`](#metricscollectorsnamepassword-file) is for a scraper.

### `metrics.forwarders.<name>.bearer-token`

A bearer token, written in the configuration, as
[`bearer-token`](#metricscollectorsnamebearer-token) is for a scraper.

### `metrics.forwarders.<name>.bearer-token-file`

A file that holds the bearer token, as
[`bearer-token-file`](#metricscollectorsnamebearer-token-file) is for a
scraper.

### `metrics.forwarders.<name>.authorization`

The whole value of the `Authorization` header, as
[`authorization`](#metricscollectorsnameauthorization) is for a scraper.

### `metrics.forwarders.<name>.client-cert-file`

A file of the client certificate for mutual TLS, as
[`client-cert-file`](#metricscollectorsnameclient-cert-file) is for a
scraper.

### `metrics.forwarders.<name>.client-key-file`

A file of the private key of `client-cert-file`, as
[`client-key-file`](#metricscollectorsnameclient-key-file) is for a scraper.

### `metrics.forwarders.<name>.ca-cert-file`

A file of the certificates of authorities to trust on top of the system's,
as [`ca-cert-file`](#metricscollectorsnameca-cert-file) is for a scraper.

### `metrics.forwarders.<name>.compression`

How the body of a request is compressed: `"gzip"` or `"none"`. Default:
`"gzip"`.

### `metrics.forwarders.<name>.timeout`

How long a request to the receiver may take, from connecting to the end of
the answer, as a duration. Default: `"30s"`. A request that takes longer
fails and is tried again. At a stop, a forwarder can take this twice
([Stopping and restarting](production.md#stopping-and-restarting)). It has
to be at least `"1s"`.

### `metrics.forwarders.<name>.buffer-max-metrics`

How many metrics the forwarder holds while they wait to be sent, as a
whole number above 0. Default: `100000`. Past it, the oldest batches are
dropped, without a log line. Each metric in the buffer takes about 60 bytes
([Memory](production.md#memory)).

### `metrics.forwarders.<name>.request-max-metrics`

The most metrics that one request carries, as a whole number above 0.
Default: `10000`. A request takes the batches that wait, oldest first, up to
this number, and a batch that is larger on its own goes in a request of its
own.

### `metrics.forwarders.<name>.backoff-initial`

How long the forwarder waits after a request fails before it sends again,
as a duration. Default: `"1s"`. The wait doubles with every failure in a
row, up to [`backoff-max`](#metricsforwardersnamebackoff-max), and a
request that succeeds ends it. It has to be at least `"1s"`, and is refused
if it is longer than `backoff-max`.

### `metrics.forwarders.<name>.backoff-max`

The longest wait between two requests that fail, as a duration. Default:
`"5m"`. It has to be at least `"1s"`.

### `metrics.forwarders.<name>.resource-attributes`

The attributes of the OTLP resource, which every request carries for all
its metrics, as a table of names and values. Default: none. Their values
take placeholders:

```toml
[metrics.forwarders.victoriametrics.resource-attributes]
"service.name" = "ferrometer"
"service.instance.id" = "${instance.name}"
"service.version" = "${version}"
```

A name with a dot is written in quotes. What a receiver does with them is
its own: VictoriaMetrics adds them to every series as labels
([Resource attributes](metrics.md#resource-attributes)).

## `[logs.shippers.<name>]`

A shipper reads log entries from a source and sends them to a sink. Each
one has a table of its own, under a name that the configuration chooses,
such as `journal`, which ferrometer's log lines use for it, with its source
and its sink in tables of their own below it. Shippers are optional, and
several can run side by side, each with a cursor file of its own
([Logs](logs.md)).

### `logs.shippers.<name>.backoff-initial`

How long the shipper waits after a request to the sink fails, or a read of
the journal fails, before it tries again, as a duration. Default: `"1s"`.
The wait doubles with every failure in a row, up to
[`backoff-max`](#logsshippersnamebackoff-max), and a request that the sink
takes ends it. It has to be at least `"1s"`, and is refused if it is longer
than `backoff-max`.

### `logs.shippers.<name>.backoff-max`

The longest wait between two attempts that fail, as a duration. Default:
`"5m"`. It has to be at least `"1s"`.

## `[logs.shippers.<name>.source]`

Where the shipper reads its entries.

### `logs.shippers.<name>.source.type`

Required. `"journald"`, the systemd journal of the host
([The journal](logs.md#the-journal)). It is the only type, and the settings
below are its own.

### `logs.shippers.<name>.source.batch-size`

The most entries in a batch, as a whole number above 0. Default: `1000`
([Batches](logs.md#batches)).

### `logs.shippers.<name>.source.batch-max-bytes`

About how large a batch may grow, as a size. Default: `"1M"`, 1000000
bytes. `0` sets no limit. A batch ends before an entry that would take it
past the limit, and an entry larger than the limit on its own goes in a
batch alone. The size is counted from the message, the labels and the
metadata of each entry, and comes out a little above that of the request.

### `logs.shippers.<name>.source.batch-wait`

How long a batch waits for more entries after its first one, as a duration.
Default: `"5s"`. A batch that reaches `batch-size` or `batch-max-bytes`
goes at once, and with `"0s"`, every batch goes with what the journal has by
then.

### `logs.shippers.<name>.source.cursor-file`

The file where the shipper keeps its place in the journal
([The cursor](logs.md#the-cursor)). Default:
`"${env:STATE_DIRECTORY}/journal.cursor"`, which is
`/var/lib/ferrometer/journal.cursor` under the systemd unit. It takes
placeholders, and its directory is created if it is missing. A file that
exists but can't be read stops ferrometer when it starts. Each shipper needs
a file of its own.

### `logs.shippers.<name>.source.runtime-only`

Whether to read only the journal in `/run/log/journal`, which lasts until
the host stops, rather than both it and the one in `/var/log/journal`.
Default: `false`.

### `logs.shippers.<name>.source.labels`

The labels that an entry takes from its fields, as a table of label names
and the fields whose values they take. Default:

```toml
[logs.shippers.journal.source.labels]
unit = "_SYSTEMD_UNIT"
priority = "PRIORITY"
```

A table in the configuration takes the place of the default as a whole,
and an empty one gives no labels from fields. An entry without the field
doesn't get the label. The name of a label has letters of ASCII, digits and
`_`, and doesn't begin with a digit: Loki takes no other, and a
configuration with one is refused ([Labels](logs.md#labels)).

### `logs.shippers.<name>.source.static-labels`

Labels that every entry gets, as a table of names and values, such as
`{ job = "journal" }`. Default: none. The label `instance`, from
[`instance.name`](#instancename), takes the place of a static label of the
same name, and a label from [`labels`](#logsshippersnamesourcelabels) takes
the place of both. The names follow the rule of those of `labels`.

### `logs.shippers.<name>.source.metadata`

The structured metadata that an entry takes from its fields, as a table of
names and the fields whose values they take. Default:

```toml
[logs.shippers.journal.source.metadata]
pid = "_PID"
syslog_identifier = "SYSLOG_IDENTIFIER"
syslog_facility = "SYSLOG_FACILITY"
transport = "_TRANSPORT"
hostname = "_HOSTNAME"
boot_id = "_BOOT_ID"
machine_id = "_MACHINE_ID"
cmdline = "_CMDLINE"
```

A table in the configuration takes the place of the default as a whole. An
empty one sends no structured metadata, which a Loki that doesn't accept
it needs. A name has at least one ASCII letter or digit: Loki takes no
other, and a configuration with one is refused ([Structured
metadata](logs.md#structured-metadata)).

## `[logs.shippers.<name>.sink]`

Where the shipper sends its entries.

### `logs.shippers.<name>.sink.type`

Required. `"loki"`, the push API of Grafana Loki
([Sending to Loki](logs.md#sending-to-loki)). It is the only type, and the
settings below are its own.

### `logs.shippers.<name>.sink.endpoint`

Required. The URL of Loki, without `/loki/api/v1/push`, which ferrometer
adds unless the URL ends with it, as in `"http://loki.example.com:3100"`.
Slashes at its end are left out.

### `logs.shippers.<name>.sink.username`

The user name for HTTP Basic authentication at Loki, as
[`username`](#metricscollectorsnameusername) is for a scraper, with the
same rules.

### `logs.shippers.<name>.sink.password`

The password for Basic authentication, written in the configuration, as
[`password`](#metricscollectorsnamepassword) is for a scraper.

### `logs.shippers.<name>.sink.password-file`

A file that holds the password for Basic authentication, as
[`password-file`](#metricscollectorsnamepassword-file) is for a scraper.

### `logs.shippers.<name>.sink.bearer-token`

A bearer token, written in the configuration, as
[`bearer-token`](#metricscollectorsnamebearer-token) is for a scraper.

### `logs.shippers.<name>.sink.bearer-token-file`

A file that holds the bearer token, as
[`bearer-token-file`](#metricscollectorsnamebearer-token-file) is for a
scraper.

### `logs.shippers.<name>.sink.authorization`

The whole value of the `Authorization` header, as
[`authorization`](#metricscollectorsnameauthorization) is for a scraper.

### `logs.shippers.<name>.sink.client-cert-file`

A file of the client certificate for mutual TLS, as
[`client-cert-file`](#metricscollectorsnameclient-cert-file) is for a
scraper.

### `logs.shippers.<name>.sink.client-key-file`

A file of the private key of `client-cert-file`, as
[`client-key-file`](#metricscollectorsnameclient-key-file) is for a scraper.

### `logs.shippers.<name>.sink.ca-cert-file`

A file of the certificates of authorities to trust on top of the system's,
as [`ca-cert-file`](#metricscollectorsnameca-cert-file) is for a scraper.

## The command line and the environment

```text
ferrometer run [--config FILE] [--verbose]
ferrometer config-check [--config FILE]
```

- `run` collects and sends until it gets `SIGTERM` or `SIGINT`
  ([Stopping and restarting](production.md#stopping-and-restarting)).
- `config-check` checks the configuration and prints what it has, as in
  `Configuration is valid. 1 collector(s), 1 forwarder(s), 0 log shipper(s)
  configured.`, or prints the error and exits with status 1.
- `--config FILE`, `-c FILE`: the configuration file. Default:
  `/etc/ferrometer/config.toml`.
- `--verbose`, `-v`: logs more. `-v` logs ferrometer's events at `debug`,
  `-vv` at `trace`, and `-vvv` the events of the libraries that it uses too.
  Without it, ferrometer logs its events at `info` and above.
- `--version` prints the version, and `--help` what the commands and their
  options are.

What a command prints as its result goes to standard output, and the log and
errors go to standard error.

`RUST_LOG` in the environment takes the place of `--verbose` and sets which
events are logged, as a level and levels for modules:
`RUST_LOG=ferrometer=debug` is the same as `-v`, and
`RUST_LOG=ferrometer=info,ferrometer::collector::prometheus=debug` adds
the details of the scrapers alone. systemd sets `JOURNAL_STREAM` for a
service whose output goes to the journal, and when ferrometer's standard
error is the stream that it names, ferrometer writes its log and the error
that it exits with for the journal ([ferrometer's own
log](production.md#ferrometers-own-log)). The log has colors on a terminal
alone, and `NO_COLOR`, set to anything but an empty string, leaves them out
there too.

The scrapers, the forwarders and the sinks reach their URLs through the
proxy that `HTTPS_PROXY` names for an `https` URL and `HTTP_PROXY` for an
`http` one, or `ALL_PROXY` for either where that one isn't set. They reach
the hosts of `NO_PROXY` directly: names, which take their subdomains too,
addresses and networks, separated by commas, as in
`127.0.0.1,192.0.2.0/24,example.com`, or `*` for all of them. Each of the
four is read in lower case too, as `https_proxy`, when it isn't set in upper
case. `SSL_CERT_FILE`, a file of certificates in PEM, and `SSL_CERT_DIR`,
directories separated by `:`, take the place of the authorities that the
system trusts, and a [`ca-cert-file`](#metricscollectorsnameca-cert-file)
adds to them. A secret comes from the environment through a placeholder
such as `${env:METRICS_PASSWORD}`, or from a file that a setting such as
`password-file` names ([Placeholders](#placeholders)).
