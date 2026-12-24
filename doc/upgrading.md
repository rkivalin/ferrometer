# Upgrading

## Versions

A version of ferrometer is `1.N`, where N counts the commits of
ferrometer, so versions only go up, though not one by one. The first number
goes up only when a host can't upgrade without changing its setup, such as
a setting that is renamed. [What an upgrade asks](#what-an-upgrade-asks)
lists what each release asks of an operator, newest first. A release that
isn't listed there asks nothing: installing it is the upgrade.

The releases before were numbered `0.1.0` to `0.6.0`.

## Upgrading a host

1. Read what the releases since the one that runs ask, below.
2. Check the configuration with the new version before it runs. From the
   archive of the new release, unpacked as in [The
   binary](install.md#the-binary), `./ferrometer config-check` checks
   `/etc/ferrometer/config.toml` without installing anything.
3. Install the new release:
   - Debian and Ubuntu: `sudo apt install ./ferrometer_<version>-1_amd64.deb`,
     which restarts the unit if it runs. An example configuration that
     changed doesn't replace the one in `/etc/ferrometer` that was edited:
     the package manager asks, and keeping the one that is there is the
     default answer. An upgrade that nobody can answer, such as one that a
     script runs, stops at the question with
     `end of file on stdin at conffile prompt`. It leaves the package
     unpacked and the unit running the old version. With
     `-o Dpkg::Options::=--force-confold` after `apt install`, the edited
     configuration stays without a question, and the new example goes next
     to it as `config.toml.dpkg-dist`.
     `sudo dpkg --force-confold --configure -a` finishes an upgrade that
     stopped at the question.
   - Arch Linux: `sudo pacman -U ferrometer-<version>-1-x86_64.pkg.tar.zst`,
     then `sudo systemctl restart ferrometer`. An edited configuration
     stays, and an example that changed goes next to it as
     `config.toml.pacnew`.
   - The binary: replace `/usr/bin/ferrometer`, then
     `sudo systemctl restart ferrometer`.
4. `journalctl -u ferrometer` shows `pipeline started` once the new version
   runs.

A restart sends the metrics that a forwarder holds, up to a request's
worth, and the log shippers go on from their cursors
([Stopping and restarting](production.md#stopping-and-restarting)).

Going back is installing the older version. The cursor files stay valid,
as they hold the journal's own cursors, but an older version refuses the
settings that it doesn't know.

## What an upgrade asks

### After 1.98

An upgrade from `1.98` or older:

- **A scraper forwards histograms and summaries in full**: each bucket of a
  histogram and each quantile of a summary, where it forwarded their `_sum`
  and `_count` alone ([Scraping Prometheus
  endpoints](metrics.md#scraping-prometheus-endpoints)). A target with
  histograms gives many more series, and no setting leaves them out. A
  scrape gives about one metric for each line of the endpoint's answer that
  isn't a comment: `curl -s http://127.0.0.1:8405/metrics | grep -vc '^#'`
  counts them before the upgrade, and `scrape_samples_scraped` has the
  number of each target after it. Three things have to take that many
  series:
  - The receiver.
  - The memory of ferrometer. It keeps the labels of each series for as long
    as it runs, which takes about 1 to 2 kB a series, by the number of its
    labels: with a target of 18 000 lines of histograms that have two labels
    beside `le` it took 30 MB, where it took 13 MB before. Raise a
    `MemoryMax` of the unit that is below what it needs now
    ([Memory](production.md#memory)).
  - [`buffer-max-metrics`](configuration.md#metricsforwardersnamebuffer-max-metrics)
    of each forwarder. The buffer covers a shorter outage of the receiver,
    as every collection fills more of it ([When the receiver is
    down](production.md#when-the-receiver-is-down)). And it has to hold what
    the collectors give at one time, which goes into it as one batch: a
    batch of more metrics than `buffer-max-metrics`, 100 000 by default, is
    dropped whole, without a log line, together with what waits in the
    buffer, and nothing of it reaches the receiver.
- **A scraper reads the labels of a sample as the text format defines
  them.** The value of a label goes on whole, and the escapes `\\`, `\"` and
  `\n` in it as the backslash, the quote and the line feed that they stand
  for. Before, a value was cut at a comma, a label whose value has an equals
  sign was dropped, the escapes went on as they are written, and a space
  after the comma between two labels became a part of the second label's
  name. The series of such a sample ends with the upgrade, and one with the
  right labels begins: change the queries, dashboards and rules that match
  the old label or value.
- **A scraper leaves out more of the lines that the text format doesn't
  allow**, without a log line, where the samples of most of them went on
  before. Among them are a line with an OpenMetrics exemplar after its
  value, with a timestamp that isn't a whole number or with anything after
  the timestamp, with a metric name that starts with a digit, with a label
  name outside quotes that has anything but ASCII letters, digits and
  underscores or starts with a digit, with a label name that is there twice,
  with a label value that isn't in double quotes, or with an escape other
  than those three in a label value. An endpoint that answers in the
  OpenMetrics format whatever the request asks for can have exemplars: a
  counter with one stops, and a bucket with one is missing from its
  histogram, so that a quantile computed from the histogram is wrong. The
  `scrape_samples_scraped` of a target with such lines is less than the
  count of its lines above.
- **A certificate under one of eight intermediate authorities of emSign is
  refused.** The private keys of these authorities are known
  (RUSTSEC-2026-0382), and rustls-webpki, which verifies the certificate of
  an `https` endpoint, has refused every chain with one of their public keys
  since its version 0.103.16. Its source names them `EMDVTLSCAG3`,
  `EMEVTLSCAG3`, `EMOVTLSCAG3` and `EMOVCSCAG3`, each with `B` and with `C`.
  An endpoint with one of them in its chain fails, also where `ca-cert-file`
  names its authority: it needs a certificate from another authority.
- **The `.deb` asks about an edited configuration.** The comments of the
  example configuration changed, so the package manager asks whether to
  replace an `/etc/ferrometer/config.toml` that was edited: keep the one
  that is there, which is the default answer. [Upgrading a
  host](#upgrading-a-host) says how an upgrade that nobody can answer gets
  past the question.

### The first 1.x release

The release after `0.6.0` is the first of the versions `1.N`:

- **Signed releases.** `SHA256SUMS` comes with its signature,
  `SHA256SUMS.asc`, and the tags are signed
  ([Checking a download](install.md#checking-a-download)).
- **The archives have new names and more in them.** The `0.x` releases had
  `ferrometer-amd64.tar.gz` and `ferrometer-arm64.tar.gz`, with the binary
  alone. From now on they are
  `ferrometer-<version>-x86_64-linux.tar.gz` and
  `ferrometer-<version>-aarch64-linux.tar.gz`, with the binary, the unit
  and the example configuration in a directory of the same name.
- **Arch Linux on aarch64.** There is a package for it,
  `ferrometer-<version>-1-aarch64.pkg.tar.zst`, next to the one for
  x86_64. The `.deb` packages keep their names.
- **The `.deb` leaves a new unit alone.** A first install neither enables
  nor starts the unit, where the `0.x` packages did both: enable it once
  the configuration is filled in
  ([With systemd](install.md#with-systemd)). An upgrade keeps the unit
  enabled or disabled as it was, and restarts it only if it runs.
- **The `.deb` asks about an edited configuration.** The example
  configuration changed since `0.6.0`, so the package manager asks whether
  to replace `/etc/ferrometer/config.toml`: keep the one that is there,
  which is the default answer.
- **The `.deb` names what it depends on**: glibc 2.34 or later, libgcc and
  libsystemd, rather than the `systemd` package. Debian 12, Ubuntu 22.04
  and their successors have them.
- **`${version}` has the new form.** In a configuration it gives `1.N`,
  where it gave `0.6.0`: a `service.version` attribute that is set from it
  changes with the upgrade.
- **`ferrometer validate` is now `ferrometer config-check`.** The old name
  is gone, and fails as an unknown command: write `config-check` where a
  script or a unit has `validate`.
- **The log goes to standard error.** It went to standard output, where
  `ferrometer run > ferrometer.log` and `ferrometer run | grep WARN` no
  longer catch it: write `ferrometer run 2> ferrometer.log` and
  `ferrometer run 2>&1 | grep WARN`. In a unit or a drop-in that sets
  `StandardOutput=` and `StandardError=` to different places, set
  `StandardError=` to where the log goes. Under the unit of the packages the
  journal has the log as before, and the error that ferrometer exits with has
  the priority `err` there, where it had `info`
  ([ferrometer's own log](production.md#ferrometers-own-log)).
- **`node_cpu_core_throttles_total` counts cores.** It has a series for each
  core, with the labels `package` and `core`, where it had one for each CPU,
  with `package` and `cpu`. In a dashboard or a rule that selects or groups
  this metric by `cpu`, write `core`, together with `package` on a host with
  several processors. A sum over it no longer counts a core once for each of
  its threads.
- **More settings are refused.** `ferrometer run` stops at its start with
  one of these. Run `ferrometer config-check` with the new version before
  the upgrade: its message names the table and the setting.
  - A duration of zero, such as `interval = "0s"`, in `interval`,
    `max-runtime`, `scrape-timeout`, `timeout`, `backoff-initial` and
    `backoff-max`: write `"1s"` or more, or leave the setting out for its
    default. `batch-wait = "0s"` still works.
  - A duration of more than a year, such as `interval = "10000h"`, in any
    setting: write `"8760h"` or less.
  - `batch-size = 0`, which shipped nothing: write `1` or more, or leave it
    out for the default.
  - A `max-runtime` of a scraper that isn't longer than its
    `scrape-timeout`, also where one of them is the default, `"15s"` and
    `"10s"`: raise
    [`max-runtime`](configuration.md#metricscollectorsnamemax-runtime) above
    `scrape-timeout`, or lower `scrape-timeout`.
  - A name in [`labels`](configuration.md#logsshippersnamesourcelabels) or
    `static-labels` of a log shipper with anything but ASCII letters, digits
    and `_`, or with a digit first. Loki refused every entry with such a
    label: write a name such as `app_name` in place of `app.name`.
  - A name in [`metadata`](configuration.md#logsshippersnamesourcemetadata)
    of a log shipper without an ASCII letter or digit, such as `""` or
    `"_"`. Loki answered every request that had it with `500`, and the
    shipper got no further: give it a name such as `pid`, or remove it.
- **The source has no `PKGBUILD` and no `debian` folder any more**, and no
  `CHANGELOG.md`: the notes of a release are in its tag and on its page on
  GitHub. Where `makepkg -si` built the package from a checkout, install
  the package of the release.

A script that downloads releases by name needs the new names. The unit file
stays as it was, and so does a configuration without the settings above.

### 0.6.0

An upgrade from `0.5.0` or older: ferrometer refuses a key that it doesn't
know, and a key in the wrong table. Such a key used to be ignored, leaving
its setting at its default. `batch-max-bytes` under
`[logs.shippers.<name>]` rather than `[logs.shippers.<name>.source]` is
one. Now `ferrometer run` and `ferrometer validate` stop with `unknown
field`, which names the key and its table. Check the configuration with the
new version first, and move or remove each key that it names. A key that
moves to its table takes effect, which can change what ferrometer does.

### 0.5.0

An upgrade from `0.4.0` or older: two sub-collectors of the system
collector are new, and on by default: `md`, for software RAID, and `hwmon`,
for sensors ([The system collector](metrics.md#the-system-collector)). A
host with many sensors gives many more series: a `coretemp` chip of a
processor with many cores is over a hundred on its own. To keep them out,
list the others in
[`collectors`](configuration.md#metricscollectorsnamecollectors), or keep
the chips that matter with
[`hwmon-chips`](configuration.md#metricscollectorsnamehwmon-chips).

### 0.3.0

An upgrade from `0.2.0` or older:

- **Certificates.** ferrometer checks the certificates of `https` endpoints
  against those that the system trusts, rather than against a set built
  into it. An endpoint whose authority the system doesn't trust fails: add
  the authority to the system's, or name it in the `ca-cert-file` of the
  endpoint ([TLS](production.md#tls)).
- **Filesystems.** A device that is mounted several times, as with bind
  mounts, is reported once, and the series of its other mount points stop.
  [`filesystem-dedupe-devices = false`](configuration.md#metricscollectorsnamefilesystem-dedupe-devices)
  reports each mount point, as before.
