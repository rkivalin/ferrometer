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

ferrometer reads the files of secrets once, when it starts, and leaves out
the white space at their ends. A new secret takes a restart, and a file
that it can't read stops it at the start with `failed to read` and the
path. Credentials go as they are with every request, so the endpoints that
take them should be `https`.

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

ferrometer speaks TLS 1.3 and 1.2. In TLS 1.3 it offers a post-quantum key
exchange, `X25519MLKEM768`, and agrees on a classical one with an endpoint
that doesn't know it.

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
once, when it starts, and a file that it can't read, or a key that doesn't
fit, stops it.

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
line to take effect. A secret in the environment, through `${env:VAR}` and
`Environment=` in a drop-in, works too, but every user of the host can read
the environment of a unit with `systemctl show`, so keep secrets in
credentials.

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
- **The filesystems as they are.** `ProtectHome=read-only` rather than
  `yes` keeps `/home` and `/root` visible, so that their sizes are those of
  their filesystems. `ProtectProc=invisible` hides the other processes, and
  the unit doesn't set `ProcSubset=pid`, which would hide the files of
  `/proc` that the system collector reads.
- **No privileges.** It has no capabilities, can't gain any, can't load
  kernel modules, and opens only sockets of IPv4, IPv6, netlink and local
  ones. Its system calls are those of a common service, without
  those that need privileges or change limits.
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
the journal shipped to Loki, ferrometer took about 12 MB of resident
memory, or 8 MB with the shared libraries counted in proportion (its PSS).
What adds to it:

- **The buffer of each forwarder.** A metric in it takes about 60 bytes,
  since the names and the labels of a series are kept once for all its
  samples. A full buffer of the default 100 000 metrics takes about 6 MB.
- **Series.** Each set of labels is kept once, for as long as ferrometer
  runs, so a host with many disks, interfaces or sensors takes a little
  more ([hwmon](metrics.md#hwmon)).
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
`collected collector=system count=873`. Each 100 000 more metrics of buffer
take about 6 MB.

- Once the buffer is full, the oldest batches are dropped to make room,
  without a log line: what is kept is the end of the outage.
- The forwarder tries again after 1 second, then 2, 4 and so on up to
  [`backoff-max`](configuration.md#metricsforwardersnamebackoff-max), 5
  minutes by default, and logs `forward failed` at `warn` each time. So it
  notices that the receiver is back at its next attempt, up to 5 minutes
  later.
- Then it sends the buffer, oldest first, in requests of up to
  [`request-max-metrics`](configuration.md#metricsforwardersnamerequest-max-metrics)
  metrics, one after the other until it is empty.

A forwarder treats every answer other than 2xx alike, as a reason to send
the same request again later. A receiver that refuses a request for what
it holds, with a 4xx status, such as samples older than it takes, gets it
again and again, and the requests behind it wait, until the buffer
overflows and drops it. `forward failed` with `HTTP 4` in its error is the
sign of it.

### Logs

The journal is the buffer: ferrometer holds the batch that it is trying to
send and nothing more, and sends it again after a wait that grows to
[`backoff-max`](configuration.md#logsshippersnamebackoff-max) of the
shipper, 5 minutes by default, logging `log ship failed` at `warn` each
time. Once Loki takes it, the shipper goes on through what was logged
meanwhile. Two things limit that:

- The journal keeps entries as long as its own limits allow, which
  `journald.conf` sets. What it removes before the shipper gets to it is
  lost, and ferrometer logs it when it starts
  ([The cursor](logs.md#the-cursor)).
- Loki refuses entries that are older than it takes, with `400`, and
  ferrometer drops those ([When Loki refuses a
  batch](logs.md#when-loki-refuses-a-batch)).

From the tenth failure in a row on, about eight and a half minutes into an
outage by default, a shipper logs `log ship keeps failing` at `error`
instead, and once Loki takes a batch again, `log shipper recovered` at
`info`. While other shippers and hosts still reach Loki, it isn't an outage:
Loki answers some requests that it will never take with `500`, and the
shipper gets no further until what Loki has against the batch is dealt with.
The `error` in the line has Loki's answer, and `sink` the name of the
shipper:

```sh
journalctl -u ferrometer -p err --grep 'log ship keeps failing'
```

A collector of `type = "internal"` gives a metric to alert on,
`ferrometer_log_shipper_lag_seconds`, which grows for each shipper as long
as Loki doesn't take its batch
([ferrometer itself](metrics.md#ferrometer-itself)).

## Stopping and restarting

On `SIGTERM`, which `systemctl stop` and `systemctl restart`, an upgrade of
the package and the shutdown of the host send, or on `SIGINT`, Ctrl-C,
ferrometer stops in order:

- The collections in flight are ended, and what has been collected goes to
  the forwarders.
- Each forwarder finishes the request in flight, then makes a last one,
  with the oldest metrics of its buffer, up to `request-max-metrics`. What
  is left in its buffer after that is lost.
- Each shipper stops where it is, without waiting for its request. The
  batch that Loki hasn't taken is sent again after the restart, and the
  source makes a last attempt at a cursor file that it couldn't write.
- ferrometer logs `received shutdown signal`, with the name of the signal,
  `shutdown complete` and `log shipper stopped`, and exits with status 0.

With receivers that answer, that takes milliseconds. Against one that has
stopped answering, a forwarder can take its
[`timeout`](configuration.md#metricsforwardersnametimeout) twice, for the
request in flight and for the last one. 45 seconds after the signal,
ferrometer stops waiting, logs `tasks still running after the shutdown
grace period, exiting without them` at `warn`, and exits. That is within
the 90 seconds that systemd gives a service to stop by default, so the unit
needs no stop timeout or signal of its own.

There is no reload: a change of the configuration or of a secret takes a
restart.

ferrometer exits with status 1 when it can't start: a configuration that
it refuses, a placeholder whose variable isn't set, a file of a secret or a
certificate that it can't read, a journal that it can't open, a cursor file
that it can't read, or a type of collector that its build leaves out. Under
the unit, systemd starts it again 5 seconds later, and again, and each
start logs the error once more. Once it runs, trouble doesn't stop it: it
logs it and tries again.

## ferrometer's own log

ferrometer logs to standard error, which the journal keeps under systemd:

```sh
journalctl -u ferrometer
```

When its standard error is the stream to the journal that systemd names
in `JOURNAL_STREAM`, ferrometer writes each line with no time of its own
and with its level as the syslog priority, which the journal takes for the
entry's own: `error` is `err`, `warn` is `warning`, `info` is `info`, and
`debug` and `trace` are `debug`. So this shows what went wrong:

```sh
journalctl -u ferrometer -p warning
```

The message of an entry reads:

```text
ferrometer::pipeline: pipeline started collectors=1 forwarders=1
```

The journal makes an entry of each line, so a message of several lines,
such as a `forward failed` with the page that a proxy answered, is several
entries, all with the priority of the message.

Everywhere else a line has the time and the level, also when a service
sends the standard error of ferrometer to a file or a pipe. On a terminal it
has colors too, unless `NO_COLOR` is set:

```text
2026-12-20T22:36:06.884137Z  INFO ferrometer::pipeline: pipeline started collectors=1 forwarders=1
```

The error that ferrometer exits with, such as when it can't start, goes to
standard error too, without a time or a level: `Error: config error: at
least one forwarder must be configured`. In the journal each of its lines
has the priority `err`, so `journalctl -u ferrometer -p err` shows it.

Standard output has only what a command prints as its result, such as the
line of `ferrometer config-check`, and stays empty in a run. To keep the log
of a run in a shell, redirect standard error:

```sh
ferrometer run 2> ferrometer.log
```

ferrometer logs at `info` and above by default. `--verbose`, or `RUST_LOG`
in the environment, logs more ([The command line and the
environment](configuration.md#the-command-line-and-the-environment)). Under
the unit, a drop-in sets it:

```ini
[Service]
Environment=RUST_LOG=ferrometer=debug
```

What goes wrong shows in the log, and in the receiver as series that stop.
A log shipper that falls behind shows in a metric too, with a collector of
`type = "internal"` ([ferrometer itself](metrics.md#ferrometer-itself)). The
lines to watch:

| The log says | Level | What happened |
| ------------ | ----- | ------------- |
| `forward failed` | `warn` | A request to the receiver failed, and will be sent again. |
| `log ship failed` | `warn` | A request to Loki failed, and will be sent again. |
| `log ship keeps failing`, `log shipper recovered` | `error`, `info` | Ten requests of a shipper to Loki or more failed in a row, and Loki answered again ([When Loki refuses a batch](logs.md#when-loki-refuses-a-batch)). |
| `sink rejected entries as invalid; dropping them (valid entries in the request were still ingested)` | `error` | Loki refused entries with `400`, and they are lost. |
| `sink rejected batch as too large, splitting` | `warn` | Loki refused a request as too large, and gets it in parts. |
| `dropping log entry: sink rejects it as too large on its own` | `error` | Loki refused an entry as too large, and it is lost. |
| `log source read failed` | `warn` | A read of the journal failed, and will be tried again. |
| `journald: cursor write failed, …` | `warn` | The cursor file can't be written ([The cursor](logs.md#the-cursor)). |
| `journald: saved cursor is no longer in the journal, …` | `warn` | The journal removed entries before they were shipped. |
| `collect failed` | `warn` | A sub-collector of the system collector couldn't read what it needs. |
| `collector exceeded max_runtime, aborted` | `warn` | A collection took longer than its `max-runtime`. |
| `scrape target down`, `scrape target recovered` | `warn`, `info` | A scraped endpoint stopped and started answering. |
| `log shippers configured but log-source-journald-systemd + log-sink-loki features are not compiled in; log shipping disabled` | `warn` | The build leaves out a feature that the shippers need ([Features](install.md#features)). |
| `tasks still running after the shutdown grace period, exiting without them` | `warn` | A stop took longer than 45 seconds. |
