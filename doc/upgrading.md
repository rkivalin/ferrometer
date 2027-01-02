# Upgrading

## Versions

A version of ferrometer is `1.N`, where N counts the commits of
ferrometer, so versions only go up, though not one by one. The first number
goes up only when a host can't upgrade without changing its setup, such as
a setting that is renamed. [What an upgrade asks](#what-an-upgrade-asks)
lists what each release asks of an operator, newest first. A release that
isn't listed there asks nothing: installing it is the upgrade.

## Upgrading a host

1. Read what the releases since the one that runs ask, below.
2. Check the configuration with the new version before it runs. From the
   archive of the new release, unpacked as in [The
   binary](install.md#the-binary), `./ferrometer config-check` checks
   `/etc/ferrometer/config.toml` without installing anything.
3. Install the new release:
   - Debian and Ubuntu: `sudo apt install ./ferrometer_<version>-1_amd64.deb`,
     which restarts the unit if it runs. Where `/etc/ferrometer/config.toml`
     was edited, and the example configuration changed, the package manager
     asks which one to keep: the default answer keeps the edited one. A
     script can't answer, and its upgrade stops there with the old version
     still running, so give it `-o Dpkg::Options::=--force-confold` after
     `apt install`, which keeps the edited one without a question.
   - Arch Linux: `sudo pacman -U ferrometer-<version>-1-x86_64.pkg.tar.zst`,
     then `sudo systemctl restart ferrometer`. An edited configuration
     stays.
   - The binary: replace `/usr/bin/ferrometer`, then
     `sudo systemctl restart ferrometer`.
4. `journalctl -u ferrometer` shows `pipeline started` once the new version
   runs.

A restart loses the metrics that wait in the buffer of a forwarder, but for
one last request, and the log shippers go on from where they were
([Stopping and restarting](production.md#stopping-and-restarting)).

Going back is installing the older version. The cursor files stay valid,
but an older version refuses the settings that it doesn't know.

## What an upgrade asks

### After 1.151

An upgrade from `1.151` or older:

- **A `ca-cert-file` that holds no certificate stops ferrometer when it
  starts**, where it was taken as no authority at all. `config-check`
  doesn't read the file, so before the upgrade look at each file that a
  `ca-cert-file` names: it has a `-----BEGIN CERTIFICATE-----` line, or the
  setting is taken out.

### After 1.143

An upgrade from `1.143` or older:

- **A part of the system collector that takes longer than `max-runtime` is
  left out**, such as `hwmon` with slow sensors, whose metrics arrived late
  before. If the log of the new version has `sub-collector doesn't answer,
  left out until it does` and nothing on the host is failing, raise
  [`max-runtime`](configuration.md#metricscollectorsnamemax-runtime) until
  the line no longer comes after a restart.
- **A filesystem that can't be read has `node_filesystem_device_error` at
  `1`**, where it was left out before. If an alert on it begins to fire for a
  mount that ferrometer can't reach, leave that mount out of the alert by its
  `mountpoint` ([filesystem](metrics.md#filesystem)).
- **A scrape target that answers with something other than metrics is down**,
  with `up` at `0`, where it was up without a sample. If an alert on `up`
  begins to fire, correct the `url` of that collector.
- **The log has new lines for what is lost.** Where a rule on the log looks
  for `collect failed` or `collector exceeded max_runtime, aborted` of the
  system collector, have it look for `sub-collector failed` and
  `sub-collector doesn't answer`, which come once and not at every
  collection. Where one looks for `forward failed` with `HTTP 400`, `413` or
  `422`, have it look for `receiver refused metrics`.

### After 1.109

An upgrade from `1.109` or older:

- **The values of static labels take placeholders**, of a collector and of a
  journal source alike. A label with `${instance.name}`, `${version}` or
  `${env:VAR}` gets what it stands for, where it was sent as it is written:
  change a query, dashboard or rule that matches the old value. Set each such
  variable for the service: one that isn't set stops `ferrometer run`, and
  `ferrometer config-check` doesn't see it. A label with any other `${…}` is
  refused, and `config-check` of the new version names it.
- **A URL that no request can go to is refused**, such as one without
  `http://` or `https://`, and so is a bearer token or an `authorization` of
  several lines. An older version starts with one and sends nothing there: if
  its log has `builder error`, run `ferrometer config-check` of the new
  version and correct the URL that it names. If it names none, correct the
  token: `config-check` doesn't look into it, and `ferrometer run` of the new
  version stops at it.
- **Two log shippers with the same `cursor-file` are refused**, and so are
  two that leave it out, as they have the same default. Give each shipper a
  [`cursor-file`](configuration.md#logsshippersnamesourcecursor-file) of its
  own, until `ferrometer config-check` of the new version passes. A shipper
  that gets a new file begins at the end of the journal.
- **A forwarder and a log sink no longer follow a redirect.** Where an
  `endpoint` redirects, such as from `http` to `https`, give it the URL that
  the redirect leads to before the upgrade. One that is left logs
  `forward failed` or `log ship failed` with the status, such as `HTTP 308`,
  and that URL, and delivers nothing.
- **A password or a token in a URL was in the log.** An older version could
  log the URL of a scraper, a forwarder or a log sink with the password or
  the token in it, and a log shipper sent those lines on to Loki. Where a URL
  holds one, change it after the upgrade if others can read the journal or
  Loki.

### After 1.98

An upgrade from `1.98` or older:

- **A scraper forwards histograms and summaries in full**: each bucket of a
  histogram and each quantile of a summary, where it forwarded their `_sum`
  and `_count` alone. No setting leaves them out. Before the upgrade, count
  the series that each target gives, about one for each line that isn't a
  comment: `curl -s http://127.0.0.1:8405/metrics | grep -vc '^#'`. Three
  things have to take that many:
  - The receiver.
  - The memory of ferrometer, at about 1 to 2 kB a series. Raise a
    `MemoryMax` of the unit that is below what it needs now
    ([Memory](production.md#memory)).
  - [`buffer-max-metrics`](configuration.md#metricsforwardersnamebuffer-max-metrics)
    of each forwarder, 100 000 by default. Where it is less than what the
    collectors give at one time, a request that fails is soon lost, as the
    buffer then holds the last collection alone. The buffer also covers a
    shorter outage now.
- **A scraper reads the labels of a sample as the text format defines
  them.** Before, a value with a comma was cut, a label with an equals sign
  in its value was dropped, the escapes `\\`, `\"` and `\n` weren't
  replaced, and a space after the comma between two labels went into a
  label's name. Such a series ends with the upgrade, and one with the right
  labels begins: change the queries, dashboards and rules that match the old
  one.
- **A scraper leaves out more of the lines that the text format doesn't
  allow**, such as one with an OpenMetrics exemplar after its value. The
  `scrape_samples_scraped` of a target that has such lines is less than the
  count above.
- **A certificate under one of eight intermediate authorities of emSign is
  refused**, as their private keys are known (RUSTSEC-2026-0382), also where
  `ca-cert-file` names the authority: before the upgrade, give an `https`
  endpoint that has one a certificate from another authority.

### The first 1.x release

The release after `0.6.0` is the first of the versions `1.N`:

- **More settings are refused**, and `ferrometer run` stops at its start
  with one: a duration of zero, but for `batch-wait`, or of more than a
  year, `batch-size = 0`, a `max-runtime` of a scraper that isn't longer
  than its `scrape-timeout`, and names of labels and of structured metadata
  that Loki doesn't take. Before the upgrade, run `ferrometer config-check`
  with the new version and correct the setting that its message names. It
  names only the first, so run it again until it passes.
- **`ferrometer validate` is now `ferrometer config-check`.** Write
  `config-check` where a script or a unit has `validate`, which fails as an
  unknown command.
- **The archives have new names**,
  `ferrometer-<version>-x86_64-linux.tar.gz` and
  `ferrometer-<version>-aarch64-linux.tar.gz`, and hold the binary in a
  directory of the same name. Change a script that downloads
  `ferrometer-amd64.tar.gz` or `ferrometer-arm64.tar.gz`.
- **The `.deb` leaves a new unit alone.** A first install neither enables
  nor starts the unit, where the `0.x` packages did both: a script that
  sets up a host has to run `systemctl enable --now ferrometer` once the
  configuration is filled in.
- **The log goes to standard error**, not to standard output: write
  `ferrometer run 2> ferrometer.log` and `ferrometer run 2>&1 | grep WARN`.
  In a unit or a drop-in that sets `StandardOutput=` and `StandardError=` to
  different places, set `StandardError=` to where the log goes. Under the
  unit of the packages the journal has the log as before.
- **A shipper that keeps failing logs another line.** From the tenth
  failure in a row on, it logs `log ship keeps failing` at `error` in place
  of `log ship failed` at `warn`: a rule that matches the old text has to
  match both.
- **`node_cpu_core_throttles_total` counts cores.** It has a series for each
  core, with the labels `package` and `core`, where it had one for each CPU,
  with `package` and `cpu`. In a dashboard or a rule that selects or groups
  this metric by `cpu`, write `core`, together with `package` on a host with
  several processors.
- **The source has no `PKGBUILD` and no `debian` folder any more.** Install
  the package of the release where one was built from a checkout.

### 0.6.0

An upgrade from `0.5.0` or older: ferrometer refuses a key that it doesn't
know, and a key in the wrong table. Such a key used to be ignored, leaving
its setting at its default. `batch-max-bytes` under
`[logs.shippers.<name>]` rather than `[logs.shippers.<name>.source]` is
one. Now `ferrometer run` and `ferrometer validate` stop with `unknown
field`, which names the key and says where it is. Check the configuration
with the new version first, and move or remove each key that it names. A key
that moves to its table takes effect, which can change what ferrometer does.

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
