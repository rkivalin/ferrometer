# AGENTS.md

## Project

ferrometer is a telemetry collector for a Linux host. It reads the metrics
of the host from `/proc` and `/sys`, scrapes Prometheus endpoints, sends the
metrics over OTLP/HTTP to a receiver such as VictoriaMetrics, and ships the
systemd journal to Grafana Loki. It runs on each host that it watches, as a
systemd service under a transient user in a sandbox, and keeps nothing on
the disk but the place in the journal that each log shipper has reached.
Its configuration is one TOML file, `/etc/ferrometer/config.toml`.

It is a single Rust binary (tokio, reqwest with rustls on aws-lc-rs, prost,
and libsystemd through the `systemd` crate), and each of its sources and
destinations is a cargo feature. There is no design document: `doc/` is the
documentation for operators, and a change that they see, such as a setting,
a metric, a message of the log that the docs quote or what a command does,
changes it in the same commit, by the rules of
[Documentation](#documentation). A change that they have to act on when
upgrading also goes into "What an upgrade asks" in `doc/upgrading.md`.
`doc/reference.json` is made from the code and changes with it, as
[The reference](#the-reference) says.

## Layout

- `src/main.rs` is the command line. It sets up ferrometer's own log, which
  goes to standard error, loads the configuration, and runs the metrics
  pipeline and each log shipper as tasks on tokio's single-threaded
  runtime, in a `LocalSet`, as the journal source isn't `Send`. A task that
  fails ends the process with an error, for systemd to restart it, and
  after a request to stop, the tasks have `SHUTDOWN_GRACE` to finish.
  `cli.rs` has the arguments, `shutdown.rs` turns SIGTERM and SIGINT into
  the request to stop that every task waits for, and `journal_log.rs`
  writes the log in the journal's form, each line with its priority as
  `<N>`, when standard error is the stream that `JOURNAL_STREAM` names.
  The error that ends the process has that form there too, and so has the
  message of a panic, by a panic hook that `main` sets there alone.
  Standard output is for what a command prints as its result.
  There is no library crate: the tests in `tests/` run the binary.
  `reference.rs` and `reference_data.rs` are built in the tests alone, as
  [The reference](#the-reference) says, and so is `stand_in.rs`, a server
  on `127.0.0.1` for the tests of the HTTP clients, and an address there
  that refuses connections.
- `config.rs` reads the configuration: its tables as types, with their
  defaults and their checks, durations, sizes, and the placeholders
  `${instance.name}`, `${version}`, which is the build's `crate::VERSION`,
  and `${env:VAR}`, which `run` replaces. `config-check` checks their names
  and leaves them as they are. A key that no type takes is an error: where
  a type flattens in the settings of authentication and TLS, and serde
  can't deny unknown fields, its last field, a `DenyUnknownFields`, does.
  The types derive the JSON Schema of the file too, with schemars: their
  doc comments are the descriptions of the settings in the reference, and
  `#[schemars(...)]` says what serde's attributes don't, such as a
  duration's text. `auth.rs` makes the `Authorization` header from those
  settings, and `tls.rs` adds the client certificate and the authorities to
  trust, for every HTTP client. `http.rs` has the rest of what those
  clients share.
- `pipeline.rs` runs each collector of `collector/` every `interval`, for
  no longer than its `max-runtime`, joins the collections that run at the
  same time into one batch, and hands each batch to every forwarder of
  `forwarder/`. `signal.rs` has the metric that goes between them, with
  a name, labels, a value, a time and whether it is a counter or a gauge:
  it has nothing to do with Unix signals. `collector/unix/` is the system
  collector, with a file for each sub-collector that its `collectors`
  setting can name and `reader.rs`, whose `Reader` calls them on a thread
  off the runtime, as a read of `/proc` or `/sys` can hang, and
  `collector/prometheus.rs` is the scraper, which adds the series `up`,
  `scrape_duration_seconds` and `scrape_samples_scraped` of its target.
  `collector/internal.rs` reports ferrometer itself, in every build: the
  lag of each log shipper, which the shipper publishes in a `Lag` of
  `lag.rs`, and what each forwarder buffers, drops and fails to send, which
  it publishes in a `ForwarderStats` of `forwarder/stats.rs`.
  `collector/families.rs` is the table of the metrics that the collectors
  make, each with its name, type, labels and help: a collector makes a
  metric only from a row of it, with `Family::sample`.
  `collector/label_cache.rs` lets the metrics of a collector share their
  label sets from one collection to the next. `forwarder/otlphttp.rs` keeps
  the batches in a buffer, sends them as OTLP over HTTP, retries with
  backoff, and drops what the receiver refuses for good.
- `log/` has the log shippers, which only a build with both log features
  has. `shipper.rs` moves batches from a source to a sink, as `source.rs`
  and `sink.rs` define them: it retries with backoff, splits a batch that
  the sink refuses as too large, logs and acks one that the sink rejects as
  invalid, logs at `error` from the tenth other failure in a row on, and
  acks the cursor of a batch to the source once it is delivered.
  `source/journald.rs` reads the journal through libsystemd and keeps the
  cursor file, and `sink/loki.rs` posts to Loki's push API, with its
  protobuf types written by hand. `error.rs` has the errors of every part,
  and the errors of a sink tell the shipper what to do.
- `proto/` holds the protobuf files of OTLP's metrics, from
  OpenTelemetry, which `build.rs` compiles with `protoc` in a build with
  `forwarder-otlphttp`, and `src/proto/mod.rs` includes what that makes.
  They are under the Apache License 2.0, whose text is
  `proto/opentelemetry/LICENSE`, and the rest is under the MIT license, in
  `LICENSE`.
- `tests/shutdown.rs` runs the binary and stops it with SIGTERM and with
  SIGINT, and `tests/log.rs` runs it with its log going to each kind of
  stream, as below.
- `examples/` holds what a package installs beside the binary: the systemd
  unit, `ferrometer.service`, and the configuration, `config.toml`, with
  the settings and their defaults in its comments. A test in `config.rs`
  parses that configuration, so a key in it that ferrometer doesn't know
  fails, and the tests of the reference check it against the schema, with
  the settings of its comments too.
- `Dockerfile` builds a release for amd64 and arm64: the binary, its
  archives, and the `.deb` and Arch packages that `release/nfpm.yaml`
  describes, with the maintainer scripts and the copyright file of the
  `.deb` in `release/deb/`. The copyright file repeats the text of `LICENSE`.
  `release/publish.sh` builds a release with it and publishes it, for the
  platforms that `release/publish.conf` names. `.dockerignore` lets only
  what the build needs into its context, `doc/` and `examples/` among it,
  which the tests of the reference read.
- `.cargo/config.toml` has every build in the checkout, that of the
  Dockerfile too, link the AWS-LC that the crate `aws-lc-sys` brings, not
  one of the system.
- `.github/workflows/ci.yml` runs the checks and the tests in the job
  `check`, which installs `protoc` and the headers of libsystemd first and
  runs clippy again without the default features, and builds the release
  in the job `package`, as "Releases" says.
- `doc/` holds the documentation for operators, which `doc/README.md`
  lists: installing, configuring, the metrics, the logs, running in
  production and upgrading. It is plain Markdown with relative links, so
  that it reads on GitHub and on a web site alike. The site shows it as of
  the latest release and writes that release's version in place of
  `<version>`: a command or a file name that needs a version of ferrometer
  writes `<version>`, never the number of a release, and in code only, as
  GitHub takes it for an HTML tag in prose and hides it. What only a reader
  on GitHub needs, such as where to find the version to put in its place,
  goes between the lines `<!-- github -->` and `<!-- /github -->`, which the
  site leaves out.

## Build and test

```sh
cargo build --locked                    # target/debug/ferrometer
cargo test --locked
```

Before a commit, the checks of the job `check` pass:

```sh
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
cargo clippy --all-targets --locked --no-default-features -- -D warnings
```

- A build needs a C compiler, `protoc` for `forwarder-otlphttp`, and
  `pkg-config` and the headers of libsystemd for
  `log-source-journald-systemd`, which links ferrometer to libsystemd. On
  Debian and Ubuntu they are `gcc`, which the machines of CI have, and
  `protobuf-compiler`, `pkg-config` and `libsystemd-dev`, which CI
  installs, and on Arch Linux `gcc`, `protobuf`, `pkgconf` and
  `systemd-libs`, as
  [Building from source](doc/install.md#building-from-source) says.
- The five features are all on by default: `collector-unix`,
  `collector-prometheus`, `forwarder-otlphttp`,
  `log-source-journald-systemd` and `log-sink-loki`
  ([Features](doc/install.md#features)). Code that only some of them need
  is under `#[cfg(feature = ...)]`. The log shippers need both log
  features, so their code is under `all(...)` of the two, and a build with
  one of them alone logs a warning instead of shipping. CI runs clippy with
  the default features and with none, and the tests with the default
  features alone: no other combination is checked. A change under a `cfg`
  is checked by hand with the features that it names, such as

  ```sh
  cargo clippy --all-targets --locked --no-default-features \
    --features collector-unix,forwarder-otlphttp -- -D warnings
  ```

- ferrometer is tried against a stand-in on `127.0.0.1`, never against a
  real receiver. The repository has no configuration for it, so one is
  written under `target/`, which git ignores. In one terminal, run a
  stand-in that takes every request and answers 204, and logs a line for
  each; Ctrl-C stops it. The forwarder and the sink add their paths,
  `/v1/metrics` and `/loki/api/v1/push`, to the same endpoint. The
  forwarder streams its body, so a request of the metrics has no
  `Content-Length` and comes in chunks, which the stand-in has to read
  through:

  ```sh
  python3 - <<'EOF'
  import http.server

  class Receiver(http.server.BaseHTTPRequestHandler):
      def do_POST(self):
          if "Content-Length" in self.headers:
              self.rfile.read(int(self.headers["Content-Length"]))
          else:
              while size := int(self.rfile.readline(), 16):
                  self.rfile.read(size + 2)
              self.rfile.readline()
          self.send_response(204)
          self.end_headers()

  http.server.HTTPServer(("127.0.0.1", 4318), Receiver).serve_forever()
  EOF
  ```

  In another, from the root of the checkout:

  ```sh
  mkdir -p target/dev
  cat >target/dev/config.toml <<'EOF'
  [instance]
  name = "dev"

  [metrics.collectors.system]
  type = "unix"

  [metrics.forwarders.local]
  type = "otlphttp"
  endpoint = "http://127.0.0.1:4318"

  [logs.shippers.journal.source]
  type = "journald"
  cursor-file = "target/dev/journal.cursor"

  [logs.shippers.journal.sink]
  type = "loki"
  endpoint = "http://127.0.0.1:4318"
  EOF
  cargo run -- config-check --config target/dev/config.toml
  cargo run -- run --config target/dev/config.toml -v
  ```

  It logs `forwarded metrics forwarder="local"` and
  `shipped log batch sink="journal"` with their counts as the stand-in
  takes the requests, and Ctrl-C stops it with `shutdown complete`. The
  shipper begins at the end of the journal, so what arrives is what is
  logged from then on, such as what `logger hello` logs, within
  `batch-wait`, 5 seconds. Reading the journal needs a user in the group
  `systemd-journal`. Outside the unit `STATE_DIRECTORY` isn't set, so the
  shipper needs its own `cursor-file`, from which the next run goes on.
- A scraper needs a target: any file in the Prometheus text format that is
  served on `127.0.0.1` is one, as in

  ```sh
  printf 'demo_up 1\n' >target/dev/metrics
  python3 -m http.server --bind 127.0.0.1 --directory target/dev 9100
  ```

  with this collector in the configuration:

  ```toml
  [metrics.collectors.demo]
  type = "prometheus"
  url = "http://127.0.0.1:9100/metrics"
  ```

- The stand-in checks nothing of what it gets. A change to what goes over
  the wire is tried against the receiver itself, such as VictoriaMetrics or
  Loki, run on `127.0.0.1` as well.
- The log has the journal's form only when standard error is the stream
  that `JOURNAL_STREAM` names, and the usual form in a shell that merely
  inherits the variable. A transient service of the user shows what the
  journal makes of it, until `systemctl --user stop ferrometer-dev`:

  ```sh
  systemd-run --user --collect --same-dir --unit ferrometer-dev \
    target/debug/ferrometer run --config target/dev/config.toml -v
  journalctl _SYSTEMD_USER_UNIT=ferrometer-dev.service -o json |
    jq -r '[.PRIORITY, .MESSAGE] | @tsv'
  ```

- The tests are beside the code, in a `tests` module of its file, and in
  `tests/`. None needs a receiver: the shipper is tested against a source
  and a sink made up in its tests, and the HTTP clients against a server of
  `stand_in.rs`.
- Some tests of the journal source read the journal of the host: they
  resume from a cursor of its oldest entry, of one that has gone from it,
  and of one that was copied to it, start at its end without a cursor that
  it takes, go on from the time of an empty start, and open it again when a
  directory appears. Where there is no journal to read, such as in a
  container or in the build of a release, they pass without checking
  anything, and
  `cargo test --locked journald -- --nocapture` shows
  `skipped: no readable system journal`.
- `tests/shutdown.rs` starts ferrometer with a forwarder whose endpoint is
  a port on `127.0.0.1` that nothing listens on, sends it SIGTERM, and
  SIGINT in a second test, and checks that it exits cleanly and logs
  `received shutdown signal` and `shutdown complete`. It needs
  `collector-unix` and `forwarder-otlphttp`, and is empty without them.
- `tests/log.rs` runs ferrometer against a receiver of its own on
  `127.0.0.1` that answers with an error, with standard error on a socket
  that `JOURNAL_STREAM` names, on one that it doesn't, on a pipe and on a
  pseudoterminal, and checks the form of the log and its colors, and that
  standard output stays empty. It also checks the error that ends
  ferrometer and the message of a panic, on such a socket and on a pipe,
  that the result of a command goes to standard output, and that a run goes
  on when nothing reads its log. The panic is that of `println!` in
  `config-check` when standard output is `/dev/full`. It needs the same
  features as `tests/shutdown.rs`.
- The tests of the reference tie `doc/` to the code as far as
  [The reference](#the-reference) says, and no further. A change to a
  setting, a metric or a message of the log is looked for in the rest of
  `doc/` and in the comments of `examples/config.toml`, and changed there
  too.

## The reference

`doc/reference.json` describes the configuration file, the command line,
the variables of the environment that ferrometer reads, its metrics and
the labels of a log entry, for the reference pages of the docs on
kivalin.dev. It describes a build with the default features, which are all
of them, and `reference_data.rs` is left out of a build that lacks one.
These places make it:

- `src/reference.rs` writes it, and its header describes the format,
  whose version is `FORMAT`. It knows nothing of ferrometer, which gives it
  what it has, and it is built in the tests alone:
  `#[cfg(test)] #[allow(dead_code)] mod reference;` in `main.rs`, with
  clap's `env` feature and `serde_json` among the dev-dependencies.
  `FORMAT` goes up when a reader of the format before would misread or
  refuse the file, and not for a member that such a reader can leave alone.
  The site refuses a format that it doesn't know, so a release that raises
  `FORMAT` is published once the site reads it.
- `src/reference_data.rs` gives it ferrometer's parts. The configuration
  is the JSON Schema that schemars, an ordinary dependency, derives from
  the types of `config.rs`, which `tidy` spells as the file does, such as
  the default of a duration as `"15s"`. The command line is
  `Cli::command()`, so the doc comments of `cli.rs` are its help. The
  environment is a list written by hand of what ferrometer reads itself or
  through the crates that it uses: `RUST_LOG`, `NO_COLOR`,
  `JOURNAL_STREAM`, `STATE_DIRECTORY`, `CREDENTIALS_DIRECTORY`, the
  variables of a proxy, and `SSL_CERT_FILE` and `SSL_CERT_DIR`. The
  metrics are the families of `collector/families.rs`, with those that
  `SENSOR_FAMILIES` in `collector/unix/hwmon.rs` makes from its types of
  sensors and their properties. The table `log-labels` has the defaults of
  a journal source, `DEFAULT_JOURNAL_LABELS` and `DEFAULT_JOURNAL_METADATA`
  in `config.rs`, and `INSTANCE_LABEL` of `log/mod.rs`. The guides are
  `configuration.md`, its section "The command line and the environment"
  for both, `metrics.md`, and `logs.md#labels` for the table.
- `collector/families.rs` is the one table of the metrics. A collector
  makes each metric with `Family::sample` of a row, and a row that no
  collector uses fails clippy as dead code. Only the scraper writes a
  `Metric` out in full, for the series that it scrapes.

`FERROMETER_UPDATE_REFERENCE=1 cargo test reference` writes
`doc/reference.json` again, and runs the other tests of `reference.rs` and
`reference_data.rs` with it. These tests tie the code, the reference,
`doc/` and `examples/config.toml` together, and fail with what differs:

- `describes_the_code_in_the_reference`: `doc/reference.json` is the
  reference that the code makes, to the byte.
- `has_a_heading_for_each_setting_and_section_of_the_configuration`:
  `doc/configuration.md` has a heading for each section and setting of the
  schema, as in `` ### `metrics.collectors.<name>.interval` ``, and none
  that the schema lacks.
- `names_each_variable_of_the_environment_in_the_documentation`:
  `doc/configuration.md` names each variable of the list in code.
- `has_the_page_and_the_heading_of_each_guide`: each guide is a page of
  `doc/`, with a heading for its fragment, by the anchor that GitHub gives
  it.
- `names_each_metric_in_the_section_of_its_collector`: `doc/metrics.md`
  names each family in code under the heading of its sub-collector, such
  as `### cpu`, those of the scraper under `### Scrape health`, and those
  of the collector of ferrometer itself under `## ferrometer itself`.
- `names_each_label_and_metadata_of_a_log_entry_with_its_field`:
  `doc/logs.md` names each default label and name of metadata beside its
  journal field, in one paragraph, item or row of a table, and names the
  label `instance`, and `doc/configuration.md` has each default as
  `name = "FIELD"` on a line of its own.
- `checks_a_configuration_by_the_schema`: a check by the schema, written in
  the test for the keywords that the schema has, refuses what it should.
  It fails on a keyword that it doesn't know.
- `has_an_example_that_names_only_settings_of_the_schema` and
  `takes_the_settings_and_the_tables_in_the_comments_of_the_example`:
  `examples/config.toml` fails that check only for the forwarder that it
  leaves out, and passes it with the settings and the tables of its
  comments, as `# key = value` and `# [table]`, taken as written.
- `each_family_has_a_name_of_its_own_and_its_labels_in_order`, in
  `collector/families.rs`, checks the table. Beside the collectors,
  `reports_only_the_families_of_the_sub_collectors` collects on the host,
  `reports_each_family_of_md_with_its_labels`,
  `reports_each_family_of_hwmon_with_its_labels` and the tests of
  `filesystem.rs`, `uname.rs`, `pressure.rs`, `vmstat.rs` and `btrfs.rs` on
  files that the tests make, `reports_the_families_of_a_scrape` from a
  scrape that fails, and `reports_the_families_of_ferrometer_itself` from a
  shipper and a forwarder made up in the test: no metric has a label that
  its family lacks, and md, hwmon, those five, the scraper and the collector
  of ferrometer itself make each of their families with each of its labels.
- `spells_a_default_as_the_file_does`, in `config.rs`: a duration or a
  size as the schema spells its default reads back as the same value.

No test compares the descriptions of the schema with the prose of
`doc/configuration.md`, the help of `cli.rs` with "The command line and
the environment", or the help of a metric with `doc/metrics.md`, and
nothing finds a variable that the code reads and the list leaves out, or a
label of a family that no metric has on a host without the hardware. So,
in the same commit:

- a setting, its default or what it does changes its type and doc comment
  in `config.rs`, its heading and text in `doc/configuration.md`, the
  comments of `examples/config.toml`, and `doc/reference.json`;
- an option, a command or the doc comment of one in `cli.rs` changes
  "The command line and the environment" in `doc/configuration.md`, and
  `doc/reference.json`;
- a variable of the environment that ferrometer starts or stops reading
  changes the list in `reference_data.rs`, the same section, and
  `doc/reference.json`;
- a metric, its type, its labels or its help changes its row in
  `collector/families.rs`, its section of `doc/metrics.md`, and
  `doc/reference.json`;
- a default label or name of metadata of a journal source changes
  `DEFAULT_JOURNAL_LABELS` or `DEFAULT_JOURNAL_METADATA`, "Labels" in
  `doc/logs.md`, the defaults in `doc/configuration.md`, and
  `doc/reference.json`.

## Releases

A release is a signed tag, such as `v1.240`, and a GitHub release of it
with what the Dockerfile's `dist` target builds for the platforms of
`release/publish.conf`, the archives and the `.deb` and Arch packages for
x86_64 and aarch64 Linux, and `SHA256SUMS` with its signature. Each package
and archive carries the MIT license of ferrometer and the Apache License 2.0
of the files in `proto/opentelemetry/`, which the `.deb` names in its
copyright file by the path of Debian's copy. There is no container image.

- The version is the base number, the first part of the version in
  `Cargo.toml`, which stays `N.0.0`, and the build number, the count of
  commits: `1.240`. The base number goes up when a host can't upgrade
  without changing its setup, such as a setting that is renamed, and
  `doc/upgrading.md` says what each release asks. A build gets the version
  as `FERROMETER_VERSION`, which `--version` and `${version}` give, and
  without it ferrometer reports the version in `Cargo.toml`. `main` stays
  linear, and a commit that a release tag reaches is never rewritten.
- `release/publish.sh` releases `main` once CI has passed on it. It drafts
  the notes from the commits since the last release and opens them in
  `$EDITOR`, builds everything in Docker, signs the tag, whose message is
  the notes, and `SHA256SUMS`, then pushes the tag and creates the GitHub
  release. A run that stops after the tag picks up from it. There is no
  changelog file: the tags and the releases hold the notes.
- CI builds the release too, with `release/publish.sh --out`, and
  publishes nothing: for amd64 alone on a pull request, and for every
  platform of `release/publish.conf` on `main`. A release build that broke,
  such as a base image, nFPM or the cross build for arm64, shows there
  before a release. CI emulates no other platform, so the Dockerfile has to
  cross-compile for every platform but amd64. The script waits for the
  workflow by its file name, `ci.yml`.
- The script takes the name from `Cargo.toml`, which makes the build
  arguments `FERROMETER_VERSION` and `FERROMETER_REVISION`, the second of
  which the Dockerfile leaves unused, and the platforms to build for from
  `release/publish.conf`. That file names no image, so the script refuses
  `--image` and `FERROMETER_IMAGE`.
- It needs `gh` signed in, `jq`, `gpg` with the key that signs the tag, and
  a buildx builder that builds for several platforms at once:
  `docker buildx create --name <builder> --driver docker-container`, then
  `--builder <builder>`. `--out DIR` builds a release into a directory and
  publishes nothing.

The Dockerfile builds on Debian bookworm, whose glibc is the oldest that
the binary may need, cross-compiles for arm64 and links the target's own
libsystemd, from Debian's package for it, and runs the tests when it builds
for the platform that it runs on. It reads from the binary the newest
versions of glibc and of libsystemd whose symbols it uses, which the `.deb`
depends on, and fails when the binary loads a library that the packages
don't depend on. The maintainer scripts of the `.deb`, in `release/deb/`,
do what `dh_installsystemd --no-enable --no-start --restart-after-upgrade`
does: they leave a new unit disabled and stopped, and restart a running one
after an upgrade. `postinst` also unmasks the unit, as the `.deb` packages
of ferrometer from `0.3.0` to `0.6.0` masked it when they were removed.

## Deployment details

ferrometer is public, and anyone runs it on their own infrastructure.
Nothing from a real deployment may appear in code, tests, examples, docs,
comments or commit messages: no hostnames, domains, addresses, account or
organization names, internal tools or private issue trackers. Use the
domains reserved for examples, such as `example.com`, and made-up names
instead.

The names below are the exception: they are the project's own and public
on purpose. Only the names listed are public: another host of the same
domain, or another repository of the same account, is not.

- `Roman Kivalin <roman@kivalin.dev>`, the maintainer, in the metadata of the
  packages and in `LICENSE`.
- `rkivalin`, the maintainer's account on GitHub, and its repository
  `github.com/rkivalin/ferrometer`, with the releases and the files of
  ferrometer.
- `https://github.com/rkivalin.gpg`, the keys that sign the releases.
- `kivalin.dev`, the site of the project, which shows its docs.

Everything else uses `metrics.example.com` and `loki.example.com`, with
`loki.example.net` for a second Loki, `127.0.0.1` for a target or a
receiver on the host itself, and made-up names such as `web-1` and
`myhost` for a host and `haproxy` for a scraper.

## Code

- Rust edition 2024 with the default `rustfmt` style. `cargo fmt --check`,
  `cargo clippy --all-targets -- -D warnings` and `cargo test` pass before
  a commit, and so does clippy without the default features, as "Build
  and test" says.
- Shell code, in scripts, the Dockerfile and CI steps alike, prints with
  `printf`, not `echo`, whose handling of backslashes and of a first
  argument such as `-n` differs between shells.
- Where code exists only because of another program, such as a client that
  depends on it, name that program in a comment.
- Avoid other code comments unless absolutely necessary.
- Prefer documentation comments on public functions, types and constants.
  They describe the current state only (no history) and what the item does
  and how to use it, not how it is implemented.
- Use American English in names, comments, docs and commit messages:
  `authorization`, `serialize`, `behavior`.
- Show sizes in SI units: 1 kB = 1000 bytes, 1 MB = 1000000 bytes. Write a
  power of 1024 with a binary prefix, as in `16MiB`, and never label it kB,
  MB or GB.
- What ferrometer sends and reads follows the specifications of OTLP's
  metrics over HTTP, in protobuf, of Loki's push API, in protobuf with
  snappy, and of the Prometheus text format. The system collector names its
  metrics as node_exporter does, and the scraper adds `up` and the other
  series of a target as Prometheus does. systemd defines the rest: the
  journal and its cursors, the `<N>` prefixes of a log for the journal in
  sd-daemon(3), and the sandbox of the unit in systemd.exec(5).
- The messages of ferrometer's log are part of what an operator sees. The
  docs quote some of them, and
  [ferrometer's own log](doc/production.md#ferrometers-own-log) lists those
  to watch for: a change to one is a change to the docs too.

## Documentation

`doc/` is for an operator who installs, configures, runs and upgrades
ferrometer, and who scans a page for what they need. These rules are for
the text that a change adds or touches:

- A sentence stays if it helps a typical operator to do or to decide
  something. What nobody acts on is left out, however true it is: how the
  code works, what Loki, systemd or a library does by itself, or what a
  line of the log says.
- A fact is told in one place, and another page has a link to it, with a
  few words at most.
- What only a few need, such as an unusual setup, an exact limit, a format
  or a rare failure, goes under a heading `## Advanced` at the end of its
  page, each topic below it with a heading of level 3. There is no page for
  advanced topics alone.
- What the tests of [The reference](#the-reference) look for in a page
  stays there, and every setting keeps its one heading in
  `doc/configuration.md`, in its section, however rare it is, with what it
  does, its default and its form. What holds for all settings, such as the
  forms of a duration, goes into the introduction of the page, once.
- A message of the log is quoted only if an operator has to watch for it or
  its words don't say what to do.
- "What an upgrade asks" in `doc/upgrading.md` lists only what someone has
  to act on, each in two or three sentences: who has to act, what they do,
  and how they see that it is done. A change that asks nothing isn't in it.
- A change gets new text only where the docs would be wrong without it, or
  would lack what a typical operator needs. The fix of an edge case rarely
  does.
- A detail that these rules leave out isn't missing, and a review doesn't
  ask for it.

## Commits

Conventional commits: `type(scope): summary`, e.g.
`feat(cli): print the version with --version`,
`build: cross-compile the release for arm64`.

- `type` is one of `feat`, `fix`, `docs`, `refactor`, `perf`, `test`,
  `build`, `ci`, `chore`.
- `scope` is the area touched, such as a module. Reuse the scopes already
  in `git log`, and leave the scope out when a change spans several.
- The summary is imperative, starts in lower case, has no final period and
  keeps the whole line within 72 characters. It says what the commit does,
  not how.
- A change that an operator has to act on when upgrading, such as a
  setting, an argument or a metric that is renamed, has a `!` after its
  type and scope: `build!: require glibc 2.34 or later`. A
  `BREAKING CHANGE:` footer may say what to do. `doc/upgrading.md` lists it,
  and so do the notes of the next release, under Upgrading, if a typical
  installation has to act on it.
- Add a brief body only for what would be hard to understand from the diff.
  It doesn't retell the diff or the history of the change.
- No `Co-Authored-By` or other attribution footer.

ferrometer's scopes are such as `config` and `logs`:
`fix(config): reject unknown keys`,
`fix(logs): ship the oldest entry when the saved cursor is gone`, and, for
a change that an operator acts on,
`build!: build the packages and archives of a release in Docker`.
