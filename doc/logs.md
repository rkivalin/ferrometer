# Logs

A log shipper reads the systemd journal of the host and sends its entries
to Grafana Loki. Each shipper has a table of its own, with a source and a
sink:

```toml
[logs.shippers.journal.source]
type = "journald"

[logs.shippers.journal.sink]
type = "loki"
endpoint = "http://loki.example.com:3100"
```

Shippers are optional, and several can run side by side, such as one for
each of two Lokis. Each needs a cursor file of its own:

```toml
[logs.shippers.copy.source]
type = "journald"
cursor-file = "${env:STATE_DIRECTORY}/copy.cursor"

[logs.shippers.copy.sink]
type = "loki"
endpoint = "http://loki.example.net:3100"
```

A build of ferrometer needs both its log features for shippers to run
([Features](install.md#features)).

## The journal

A shipper reads the system journal of the host: the entries of its system
services and of the kernel, from `/var/log/journal` and `/run/log/journal`,
or from `/run/log/journal` alone with
[`runtime-only`](configuration.md#logsshippersnamesourceruntime-only). It
doesn't read the journals of users' sessions, nor those of other machines
that the host keeps.

Reading the system journal takes root, or a group that may read it, such
as `systemd-journal`, which the systemd unit gives ferrometer ([The systemd
unit](production.md#the-systemd-unit)).

Each entry goes to Loki with its `MESSAGE` as the line, and the time that the
journal recorded it at as its time. The other fields of the entry go along
only as the configuration says: as [labels](#labels), or as [structured
metadata](#structured-metadata).

At its first start, without a cursor, a shipper begins at the end of the
journal: it ships what is logged from then on, and nothing from before.
After that, it goes on from where it was ([The cursor](#the-cursor)).

## Labels

Each set of labels is a stream in Loki, which keeps an index of them, so
labels are for the few things that a query picks entries by, with few
values each. An entry gets:

- the labels that [`labels`](configuration.md#logsshippersnamesourcelabels)
  takes from its fields: by default `unit`, from `_SYSTEMD_UNIT`, such as
  `ssh.service`, and `priority`, from `PRIORITY`, a number from `0` for
  `emerg` to `7` for `debug`. An entry without the field, such as a message
  of the kernel without a unit, doesn't get the label.
- `instance`, the [`instance.name`](configuration.md#instancename) of the
  configuration.
- the [`static-labels`](configuration.md#logsshippersnamesourcestatic-labels)
  of the source.

A label from `labels` takes the place of `instance` or of a static label of
the same name, and `instance` that of a static label. With the defaults,
the entries of a service whose errors and worse are wanted are
`{instance="web-1", unit="ssh.service", priority=~"[0-3]"}` in LogQL.

A field with many values, such as `_PID`, makes a stream for each and
belongs in structured metadata instead. Loki takes label names of ASCII
letters, digits and `_` that don't begin with a digit, and refuses entries
with other names, so ferrometer refuses a configuration that has one.

## Structured metadata

Structured metadata goes with each entry without making streams, and a
query can still filter on it. By default,
[`metadata`](configuration.md#logsshippersnamesourcemetadata) sends:

| Name | Field |
| ---- | ----- |
| `pid` | `_PID` |
| `syslog_identifier` | `SYSLOG_IDENTIFIER` |
| `syslog_facility` | `SYSLOG_FACILITY` |
| `transport` | `_TRANSPORT` |
| `hostname` | `_HOSTNAME` |
| `boot_id` | `_BOOT_ID` |
| `machine_id` | `_MACHINE_ID` |
| `cmdline` | `_CMDLINE` |

and `{instance="web-1"} | syslog_identifier="sshd"` finds the entries of
`sshd`. An entry without a field doesn't get its name.

Unlike the name of a label, a name here can have any character, as in
`app.name`, which Loki keeps as `app_name`. But it needs an ASCII letter or
digit: Loki answers a request with any other name, such as an empty one,
with `500`, and would get it again and again, so ferrometer refuses a
configuration that has one.

Loki keeps structured metadata when `allow_structured_metadata` allows it,
which is the default from Loki 3.0 on, with a `tsdb` index and schema `v13`.
A Loki that doesn't allow it refuses every entry that has some, and
ferrometer drops them as it does what Loki refuses. For such a Loki, send
none:

```toml
[logs.shippers.journal.source]
type = "journald"
metadata = {}
```

## Sending to Loki

The sink posts each batch to the
[`endpoint`](configuration.md#logsshippersnamesinkendpoint) with
`/loki/api/v1/push` added, in the protobuf format of Loki's push API,
compressed with snappy, with the entries of each set of labels as a stream.
It authenticates and uses TLS as its settings say
([Authentication](production.md#authentication)). ferrometer sends no
header but `Authorization`, so a Loki that needs its tenant in
`X-Scope-OrgID` needs a proxy in front of it that sets the tenant.

A request to Loki has no time limit of its own: a Loki that takes the
connection and never answers holds the shipper up until it does. Nothing
fails then, so nothing is logged, but the shipper's lag grows
([ferrometer itself](metrics.md#ferrometer-itself)).

## Batches

A batch begins with the first entry that the journal has after the last
batch, and ends when it has
[`batch-size`](configuration.md#logsshippersnamesourcebatch-size) entries,
1000 by default, when it would grow past
[`batch-max-bytes`](configuration.md#logsshippersnamesourcebatch-max-bytes),
1 MB by default, or when
[`batch-wait`](configuration.md#logsshippersnamesourcebatch-wait), 5 seconds
by default, has passed since its first entry. On a busy host, or after a
stop, batches go as soon as they are full. On a quiet one, an entry waits up
to `batch-wait` for others.

The limit in bytes keeps a request under what Loki takes: by default, Loki
takes gRPC messages of up to 4 MiB between its parts. The size of a batch
is counted from the message, the labels and the metadata of its entries,
and comes out a little larger than the request.

## When Loki refuses a batch

- **Too large.** Loki answers `413`, or an error whose body says that the
  request is too large, such as Loki's `received message larger than max`.
  The shipper sends the batch again at once in two halves, and halves them
  again as long as Loki refuses them. An entry that Loki refuses on its own
  is dropped, and ferrometer logs `dropping log entry: sink rejects it as
  too large on its own` at `error`, with its labels and the start of its
  message. Once the rest is delivered, it logs `batch delivered after
  splitting/dropping` at `info`.
- **Invalid.** Loki answers `400`: it refused entries for what they are,
  such as too old, a line too long or labels that it doesn't take, and kept
  the others. Sending them again can't help, so ferrometer logs `sink
  rejected entries as invalid; dropping them (valid entries in the request
  were still ingested)` at `error`, with Loki's message, and goes on with
  the next batch.
- **Anything else.** Loki can't be reached, or answers with another status,
  such as `429` or `500`. ferrometer logs `log ship failed` at `warn`, with
  the status and the start of the answer, and sends the same batch again
  after a wait that grows from
  [`backoff-initial`](configuration.md#logsshippersnamebackoff-initial) to
  [`backoff-max`](configuration.md#logsshippersnamebackoff-max). The batch
  takes the entries that came meanwhile, up to its limits.

From the tenth such failure of a shipper in a row on, ferrometer logs `log
ship keeps failing` at `error` in place of `log ship failed`, with the
number of failures as `failures` and the seconds since the first of them as
`failing_secs`. With the default backoff the tenth comes 511 seconds, about
eight and a half minutes, after the first, and later by the time that the
requests take. The shipper still sends the batch until Loki takes it, and
loses nothing meanwhile that the journal keeps. That is right for an outage,
but Loki also answers some requests that it will never take with `500`, and
then the shipper ships nothing newer until someone looks into it: the
answer in the line says what Loki has against the batch ([When the receiver
is down](production.md#logs)). A collector of `type = "internal"` gives the
age of the oldest entry that a shipper hasn't delivered as a metric, to
alert on ([ferrometer itself](metrics.md#ferrometer-itself)).

An answer that ends the row, which is any that takes the batch or refuses it
as too large or invalid, starts the count again. After ten failures or more,
ferrometer then logs `log shipper recovered` at `info`, with how many there
were and for how long.

While Loki is down, the journal keeps the entries, and ferrometer holds
nothing but the batch that it is trying to send. Once Loki takes it, the
shipper goes on from its cursor through what was logged meanwhile, as fast
as Loki takes it. What the journal no longer has by then is lost
([The cursor](#the-cursor)).

## The cursor

Once Loki has taken a batch, the shipper writes the cursor of its last
entry, the journal's name for the place of an entry, to
[`cursor-file`](configuration.md#logsshippersnamesourcecursor-file):
`/var/lib/ferrometer/journal.cursor` under the systemd unit. It writes a
file next to it and renames that over it, so that the file always holds a
whole cursor.

When ferrometer starts, the shipper goes on with the entry after the one
that the cursor names, so that a restart skips nothing:

- A batch that Loki hadn't taken when ferrometer stopped is sent again.
  Its entries have the same labels, time and line as before, and Loki
  usually keeps each only once.
- If the journal no longer has the entry, because ferrometer was stopped
  for longer than the journal keeps entries, the shipper goes on with the
  oldest entry after it that the journal still has, and logs `journald:
  saved cursor is no longer in the journal, resuming with the oldest entry
  after it; anything logged in between is lost` at `warn`.
- If the journal can't find the cursor at all, the shipper logs `saved
  cursor not found in journal, seeking to tail` at `warn` and begins at the
  end of the journal.
- Without a file, or with an empty one, the shipper begins at the end of
  the journal. A file that exists but can't be read stops ferrometer.

A cursor file that can't be written, such as on a full disk, doesn't stop
the shipping. The shipper goes on from the cursor in memory, and logs
`journald: cursor write failed, shipping continues from the in-memory
cursor; a restart before this recovers re-sends entries shipped since` at
`warn`. It writes the file again after every batch, and every 30 seconds
while the journal is quiet, and logs `journald: cursor file is up to date
again` at `info` once it can. A stop makes a last attempt, and logs a
`warn` if the file is still behind. A restart before the file catches up
sends again what was shipped since it was last written.

## Reading the journal

A read of the journal that fails is logged as `log source read failed` at
`warn`, and tried again after the same wait as a failed request. The
entries of a batch that were read before the failure are sent all the same,
with `journald: read failed mid-batch, shipping the entries read so far`
at `warn`.

At a stop, a shipper stops where it is, without waiting for a request in
flight, and its batch is sent again after the restart
([Stopping and restarting](production.md#stopping-and-restarting)).
