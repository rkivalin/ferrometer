# Running in production

[Installing ferrometer](install.md) gets it running. This page covers what
to know once others depend on what it sends: credentials, TLS, the
sandbox of its unit, memory, outages, stops and its own log.

## Authentication

Each scraper, forwarder and sink authenticates on its own, in one of three
ways:

- **Basic authentication**, with `username`, and `password` or
  `password-file`.
- **A bearer token**, with `bearer-token` or `bearer-token-file`, sent as
  `Authorization: Bearer` and the token.
- **An `Authorization` header** of its own, with `authorization`, for a
  scheme that the others don't cover.

Settings of two of them together are refused. A forwarder with a password
in a file that systemd hands over as a credential:

```toml
[metrics.forwarders.victoriametrics]
type = "otlphttp"
endpoint = "https://metrics.example.com/opentelemetry"
username = "web-1"
password-file = "${env:CREDENTIALS_DIRECTORY}/otlp-password"
```

Credentials go as they are with every request, so the endpoints that take
them should be `https`.

## TLS

ferrometer checks the certificate of an `https` endpoint against the
certificates that the system trusts. To trust a private authority:

- for every program of the host, add its certificate to the system's: on
  Debian and Ubuntu, copy it as a `.crt` file into
  `/usr/local/share/ca-certificates` and run `sudo update-ca-certificates`,
  and on Arch Linux, run `sudo trust anchor --store` with it. Restart
  ferrometer after.
- for one endpoint, name it in its
  [`ca-cert-file`](configuration.md#metricsforwardersnameca-cert-file),
  which adds to the certificates that the system trusts.

For mutual TLS, `client-cert-file` names the client certificate in PEM,
with the certificates that its issuer needs, and `client-key-file` its
private key, unless the key is in the same file. It goes with any way to
authenticate, or with none:

```toml
[logs.shippers.journal.sink]
type = "loki"
endpoint = "https://loki.example.com"
client-cert-file = "/etc/ferrometer/client.pem"
client-key-file = "${env:CREDENTIALS_DIRECTORY}/client.key"
ca-cert-file = "/etc/ferrometer/internal-ca.pem"
```

The certificates can stay in `/etc/ferrometer` for anyone to read, and the
key is a credential ([Secrets](#secrets)). ferrometer reads these files
once, when it starts, so a renewed certificate takes a restart.

## Secrets

The systemd unit runs ferrometer as a user that exists only while it runs,
and can read only what anyone may read, so a file that only root may read
is out of its reach. systemd hands such a file over as a credential: a copy
that only the service can read, in `/run/credentials/ferrometer.service/`,
for as long as it runs. `CREDENTIALS_DIRECTORY` names that directory, and
the configuration names the file in it:

```toml
password-file = "${env:CREDENTIALS_DIRECTORY}/otlp-password"
```

The unit loads no credentials of its own. A drop-in, which
`sudo systemctl edit ferrometer` opens, loads each one, and stays when the
package is upgraded. For a file that only root may read:

```sh
sudo install -m 0600 /dev/null /etc/ferrometer/otlp-password
sudoedit /etc/ferrometer/otlp-password
```

```ini
[Service]
LoadCredential=otlp-password:/etc/ferrometer/otlp-password
```

To keep a secret encrypted on the disk, with a key of the host,
`systemd-creds` encrypts it, and has to be given the name of the
credential, which systemd checks when it decrypts it:

```sh
sudo install -d -m 0700 /etc/credstore.encrypted
sudo systemd-creds encrypt --name=otlp-password - /etc/credstore.encrypted/ferrometer-otlp-password
```

It reads the secret from its input, up to Ctrl-D. The drop-in then has:

```ini
[Service]
LoadCredentialEncrypted=otlp-password:/etc/credstore.encrypted/ferrometer-otlp-password
```

Each secret, such as the password of Loki, a bearer token or the key of a
client certificate, has a line of its own. Restart ferrometer for a new
line, or for a secret that changed, to take effect. A secret in the
environment, through `${env:VAR}` and `Environment=` in a drop-in, works
too, but every user of the host can read the environment of a unit with
`systemctl show`, so keep secrets in credentials.

## The systemd unit

The unit, `ferrometer.service`, runs `/usr/bin/ferrometer run` with the
configuration in `/etc/ferrometer/config.toml`, after the network is up,
and with as few privileges as it can:

- **A user of its own.** `DynamicUser=yes` makes a user and a group named
  `ferrometer` when it starts and removes them when it stops.
- **Its state.** `StateDirectory=ferrometer` gives it
  `/var/lib/ferrometer`, which only it may read, for the cursor of the
  journal, and `STATE_DIRECTORY` names it.
- **The journal.** `SupplementaryGroups=systemd-journal` lets it read the
  system journal.
- **Nothing else to write.** `ProtectSystem=strict` makes every other
  directory read-only for it. A
  [`cursor-file`](configuration.md#logsshippersnamesourcecursor-file)
  elsewhere needs `ReadWritePaths=` in a drop-in.
- **No privileges.** It has no capabilities and can't gain any.
- **Restarts.** `Restart=on-failure` starts it again 5 seconds after it
  exits with an error ([Stopping and restarting](#stopping-and-restarting)).

Change the unit with a drop-in rather than in its file, which an upgrade
replaces. A drop-in that names another configuration file sets
`ExecStart=` twice, the first time to nothing:

```ini
[Service]
ExecStart=
ExecStart=/usr/bin/ferrometer run --config /etc/ferrometer/edge.toml
```

## Memory

In a test on a host with about 900 series every 15 seconds, a scraper and
the journal shipped to Loki, ferrometer took about 12 MB of memory. What
adds to it:

- **The buffer of each forwarder.** A metric in it takes about 60 bytes, so
  a full buffer of the default 100 000 metrics takes about 6 MB.
- **Series.** ferrometer keeps the labels of each series from one collection
  to the next, which takes about 1 to 2 kB a series. A scrape target with many
  histograms adds the most: with one of 18 000 series, ferrometer took
  30 MB in a test.
- **The batch of each shipper**, up to
  [`batch-max-bytes`](configuration.md#logsshippersnamesourcebatch-max-bytes)
  of entries, 1 MB by default. Beyond it, the journal holds the logs.

The unit sets no limit. A drop-in can, such as 64 MiB:

```ini
[Service]
MemoryMax=64M
```

## When the receiver is down

### Metrics

The collectors go on, and each forwarder keeps what it can't send in its
buffer, up to
[`buffer-max-metrics`](configuration.md#metricsforwardersnamebuffer-max-metrics).
How long that lasts depends on how many metrics the host gives: with 900
series every 15 seconds, 3600 a minute, the default 100 000 last about 28
minutes. `ferrometer run -v` logs how many each collection gives, as
`collected collector=system count=873`.

Once the buffer is full, the oldest metrics are dropped to make room: what
is kept is the end of the outage. The log says so once when it begins, and
once when it is over, with how many were lost. The forwarder tries again
after a wait that grows to
[`backoff-max`](configuration.md#metricsforwardersnamebackoff-max), 5
minutes by default, so it can take that long to notice that the receiver is
back. Then it sends the buffer, oldest first.

A receiver that answers `400`, `413` or `422` refuses a request for what it
holds, such as samples older than it takes. The forwarder drops the metrics
of that request, logs `receiver refused metrics, dropping them` at `error`,
and goes on with the next one. After every other answer than 2xx, such as
`401` for a wrong password, it sends the same request again later.

### Logs

The journal is the buffer: a shipper sends its batch again until Loki takes
it, after a wait that grows to
[`backoff-max`](configuration.md#logsshippersnamebackoff-max), 5 minutes by
default, and then goes on through what was logged meanwhile. Two things
limit that:

- The journal keeps entries as long as its own limits allow, which
  `journald.conf` sets. What it removes before the shipper gets to it is
  lost, and ferrometer logs that only when it starts
  ([The cursor](logs.md#the-cursor)).
- Loki refuses entries that are older than it takes, with `400`, and
  ferrometer drops those ([When Loki refuses a
  batch](logs.md#when-loki-refuses-a-batch)).

A shipper logs each failure as `log ship failed` at `warn`, and from the
tenth in a row on, about eight and a half minutes into an outage by default,
as `log ship keeps failing` at `error`. While other shippers and hosts still
reach Loki, it isn't an outage: Loki answers some requests that it will
never take with `500`, and the shipper ships nothing newer until what Loki
has against the batch is dealt with. The `error` in the line has Loki's
answer, and `sink` the name of the shipper:

```sh
journalctl -u ferrometer -p err --grep 'log ship keeps failing'
```

A collector of `type = "internal"` gives a metric to alert on,
`ferrometer_log_shipper_lag_seconds`, which grows for each shipper as long
as Loki doesn't take its batch
([ferrometer itself](metrics.md#ferrometer-itself)).

## Stopping and restarting

ferrometer stops on `SIGTERM`, which `systemctl stop` and
`systemctl restart`, an upgrade of the package and the shutdown of the host
send, and on Ctrl-C:

- Each forwarder makes one last request, with the oldest metrics of its
  buffer, up to
  [`request-max-metrics`](configuration.md#metricsforwardersnamerequest-max-metrics).
  The rest of its buffer is lost, and so is that request if it fails. The
  log says how many, as `metrics not sent before the stop are lost` at
  `warn`.
- Each shipper goes on after the restart from where it was, and sends a
  batch again that Loki hadn't taken ([The cursor](logs.md#the-cursor)).

There is no reload: a change of the configuration takes a restart.

When ferrometer can't start, as with a configuration that it refuses or a
file of a secret that it can't read, it logs the error and exits with
status 1. Under the unit, systemd starts it again 5 seconds later, and
again, until the cause is fixed. Once it runs, trouble doesn't stop it: it
logs it and tries again.

## ferrometer's own log

Under systemd, the journal has ferrometer's log, each line with its level as
the priority. So this shows what went wrong:

```sh
journalctl -u ferrometer -p warning
```

ferrometer logs at `info` and above by default. `--verbose`, or `RUST_LOG`
in the environment, logs more ([The command line and the
environment](configuration.md#the-command-line-and-the-environment)). Under
the unit, a drop-in, which `sudo systemctl edit ferrometer` opens, sets it
until it is removed again:

```ini
[Service]
Environment=RUST_LOG=ferrometer=debug
```

Restart ferrometer for it to take effect.

A log shipper that falls behind and a forwarder that loses metrics show in
metrics too, with a collector of `type = "internal"` ([ferrometer
itself](metrics.md#ferrometer-itself)). The lines to watch:

| The log says | Level | What to do |
| ------------ | ----- | ---------- |
| `forward failed` | `warn` | The request is sent again. If the line keeps coming, bring the receiver back before the buffer is full, or correct what its answer in `error` names, such as a wrong password ([Metrics](#metrics)). |
| `receiver refused metrics, dropping them` | `error` | The metrics of that request are lost, as many as `metrics` says. Correct what the receiver's answer in `error` names, such as a limit of the receiver. For `413`, lower [`request-max-metrics`](configuration.md#metricsforwardersnamerequest-max-metrics), or raise the size of a request that the receiver, or a proxy in front of it, takes. |
| `buffer is full, dropping the oldest metrics` | `warn` | Bring the receiver back. `buffer stopped dropping metrics` at `warn` says how many were lost, once it is over or ferrometer stops. To cover a longer outage, raise [`buffer-max-metrics`](configuration.md#metricsforwardersnamebuffer-max-metrics). |
| `log ship failed` | `warn` | Nothing, unless it goes on: the batch is sent again. |
| `log ship keeps failing` | `error` | See what Loki's answer says. The shipper ships nothing newer until Loki takes the batch ([Logs](#logs)). `log shipper recovered` at `info` says that it is over. |
| `sink rejected entries as invalid; dropping them (valid entries in the request were still ingested)` | `error` | The entries that Loki refused with `400` are lost. Correct what its message names, such as a limit of Loki or the shipper's labels ([When Loki refuses a batch](logs.md#when-loki-refuses-a-batch)). |
| `dropping log entry: sink rejects it as too large on its own` | `error` | The entry is lost. Raise the size of a request that Loki, or a proxy in front of it, takes. |
| `log source read failed` | `warn` | The shipper tries again. If the line keeps coming, see what is wrong with the journal, as no logs are shipped. |
| `journald: cursor write failed, …` | `warn` | Make room on the disk, or make the directory of the cursor file writable. The shipping goes on, but a restart before that sends again what was shipped since. |
| `journald: cursor write has not ended, …` | `warn` | See why the disk of the cursor file doesn't answer. The shipper ships nothing until it does. `journald: cursor write has ended` at `info` says that it is over. |
| `journald: saved cursor is no longer in the journal, …` | `warn` | The entries that the journal removed before they were shipped are lost. Raise its limits in `journald.conf` to cover a longer stop or outage. If the line comes after each reboot, keep the journal on the disk with `Storage=persistent` there, and restart ferrometer once it is. |
| `sub-collector failed, left out until it works again` | `warn` | The metrics of the sub-collector of the system collector that `sub_collector` names are missing. See to what `error` says, or leave the sub-collector out of [`collectors`](configuration.md#metricscollectorsnamecollectors). `sub-collector works again` at `info` says that it is over. |
| `sub-collector doesn't answer, left out until it does` | `warn` | The metrics of the sub-collector are missing, as it takes longer than [`max-runtime`](configuration.md#metricscollectorsnamemax-runtime). For `hwmon`, look for a sensor or a disk that is failing, or raise `max-runtime` if it is only slow. `sub-collector works again` at `info` says that it is over. |
| `filesystem doesn't answer in time, not waited for until it does` | `warn` | Look at the server of the filesystem that `mountpoint` names. Its size and free space are missing if it doesn't answer, and one collection old if it is only slow. To leave network filesystems out, take only the types of the local ones with [`filesystem-fs-types`](configuration.md#metricscollectorsnamefilesystem-fs-types). `filesystem answers in time again` at `info` says that it is over. |
| `scrape target down` | `warn` | Look at the endpoint. `scrape target recovered` at `info` says that it answers again. |

## Advanced

### How long a stop takes

With receivers that answer, a stop takes milliseconds. Against one that has
stopped answering, a forwarder can take its
[`timeout`](configuration.md#metricsforwardersnametimeout) twice, for the
request in flight and for the last one. 45 seconds after the signal,
ferrometer exits without waiting any longer, within the 90 seconds that
systemd gives a service to stop by default.

### The form of the log

The log goes to standard error. When that is the stream to the journal that
systemd names in `JOURNAL_STREAM`, a line has no time and no level of its
own, and its entry has the priority `err` for `error`, `warning` for `warn`,
`info` for `info`, and `debug` for `debug` and `trace`. A message of several
lines is several entries of that priority. The error that ferrometer exits
with has `err`.

Everywhere else a line has the time and the level, and on a terminal it has
colors, unless `NO_COLOR` is set. Standard output has only what a command
prints as its result, so to keep the log of a run in a shell, redirect
standard error, as in `ferrometer run 2> ferrometer.log`.
