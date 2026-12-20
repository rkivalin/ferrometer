# AGENTS.md

## Project

ferrometer is a telemetry collector for a Linux host. It reads the metrics
of the host from `/proc` and `/sys`, scrapes Prometheus endpoints, sends the
metrics over OTLP/HTTP to a receiver such as VictoriaMetrics, and ships the
systemd journal to Grafana Loki. It runs on each host that it watches, as a
systemd service under a transient user in a sandbox, and keeps nothing on
the disk but the place in the journal that each log shipper has reached.
Its configuration is one TOML file, `/etc/ferrometer/config.toml`.

It is a single Rust binary (tokio, reqwest with rustls, prost, and
libsystemd through the `systemd` crate), and each of its sources and
destinations is a cargo feature. There is no design document: `doc/` is the
documentation for operators, and a change that they see, such as a setting,
a metric, a message of the log that the docs quote or what a command does,
changes it in the same commit. A change that they have to act on when
upgrading also goes into "What an upgrade asks" in `doc/upgrading.md`.

## Layout

- `src/main.rs` is the command line. It sets up ferrometer's own log, which
  goes to standard output, loads the configuration, and runs the metrics
  pipeline and each log shipper as tasks on tokio's single-threaded
  runtime, in a `LocalSet`, as the journal source isn't `Send`. A task that
  fails ends the process with an error, for systemd to restart it, and
  after a request to stop, the tasks have `SHUTDOWN_GRACE` to finish.
  `cli.rs` has the arguments, `shutdown.rs` turns SIGTERM and SIGINT into
  the request to stop that every task waits for, and `journal_log.rs`
  writes the log in the journal's form, each line with its priority as
  `<N>`, whenever `JOURNAL_STREAM` is set. There is no library crate: the
  tests in `tests/` run the binary.
- `config.rs` reads the configuration: its tables as types, with their
  defaults and their checks, durations, sizes, and the placeholders
  `${instance.name}`, `${version}`, which is the build's `crate::VERSION`,
  and `${env:VAR}`, which `run` replaces and `validate` leaves as they
  are. A key that no type takes is an error: where a type flattens in the
  settings of authentication and TLS, and serde can't deny unknown fields,
  its last field, a `DenyUnknownFields`, does. `auth.rs` makes the
  `Authorization` header from those settings, and `tls.rs` adds the client
  certificate and the authorities to trust, for every HTTP client.
- `pipeline.rs` runs each collector of `collector/` every `interval`, for
  no longer than its `max-runtime`, joins the collections that run at the
  same time into one batch, and hands each batch to every forwarder of
  `forwarder/`. `signal.rs` has the metric that goes between them, with
  a name, labels, a value, a time and whether it is a counter or a gauge:
  it has nothing to do with Unix signals. `collector/unix/` is the system
  collector, with a file for each sub-collector that its `collectors`
  setting can name, and `collector/prometheus.rs` is the scraper, which
  adds the series `up`, `scrape_duration_seconds` and
  `scrape_samples_scraped` of its target. `collector/label_cache.rs` lets
  the metrics of a collector share their label sets from one collection to
  the next. `forwarder/otlphttp.rs` keeps the batches in a buffer, sends
  them as OTLP over HTTP and retries with backoff.
- `log/` has the log shippers, which only a build with both log features
  has. `shipper.rs` moves batches from a source to a sink, as `source.rs`
  and `sink.rs` define them: it retries with backoff, splits a batch that
  the sink refuses as too large, logs and acks one that the sink rejects
  as invalid, and acks the cursor of a batch to the source once it is
  delivered. `source/journald.rs` reads the journal through libsystemd and
  keeps the cursor file, and `sink/loki.rs` posts to Loki's push API, with
  its protobuf types written by hand. `error.rs` has the errors of every
  part, and the errors of a sink tell the shipper what to do.
- `proto/` holds the protobuf files of OTLP's metrics, from
  OpenTelemetry, which `build.rs` compiles with `protoc` in a build with
  `forwarder-otlphttp`, and `src/proto/mod.rs` includes what that makes.
- `tests/shutdown.rs` runs the binary and stops it with SIGTERM and with
  SIGINT, as below.
- `examples/` holds what a package installs beside the binary: the systemd
  unit, `ferrometer.service`, and the configuration, `config.toml`, with
  the settings and their defaults in its comments. A test in `config.rs`
  parses that configuration, so a key in it that ferrometer doesn't know
  fails, but nothing checks the settings in its comments.
- `Dockerfile` builds a release for amd64 and arm64: the binary, its
  archives, and the `.deb` and Arch packages that `release/nfpm.yaml`
  describes, with the maintainer scripts of the `.deb` in `release/deb/`.
  `release/publish.sh` builds a release with it and publishes it, for the
  platforms that `release/publish.conf` names. `.dockerignore` lets only
  what the build needs into its context.
- `.github/workflows/ci.yml` runs the checks and the tests in the job
  `check`, and builds the release in the job `package`, as "Releases" says.
  These two jobs, and what comes before them, are the same in the other
  tools that are built this way, and are changed in shelter's repository
  first. What is ferrometer's own in `check` goes between the lines
  `# BEGIN own steps` and `# END own steps`: installing `protoc` and the
  headers of libsystemd before the checks, and clippy without the default
  features after the tests. There are no jobs after `package`.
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

- A build needs `protoc` for `forwarder-otlphttp`, and `pkg-config` and the
  headers of libsystemd for `log-source-journald-systemd`, which links
  ferrometer to libsystemd. On Debian and Ubuntu they are
  `protobuf-compiler`, `pkg-config` and `libsystemd-dev`, which CI
  installs, and on Arch Linux `protobuf`, `pkgconf` and `systemd-libs`, as
  [From source](doc/install.md#from-source) says.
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
  cargo run -- validate --config target/dev/config.toml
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
- Where `JOURNAL_STREAM` is set, as in a shell that a systemd service
  started, the log has the journal's form wherever it goes, with the
  priority, such as `<6>`, and the module in front of each line.
  `env -u JOURNAL_STREAM` in front of the command gives the usual form.
- The tests are beside the code, in a `tests` module of its file, and
  `tests/shutdown.rs`. None needs a receiver: the shipper is tested against
  a source and a sink made up in its tests.
- Two tests of the journal source read the journal of the host: they
  resume from a cursor of its oldest entry, and of one that has gone from
  it. Where there is no journal to read, such as in a container or in the
  build of a release, they pass without checking anything, and
  `cargo test --locked journald -- --nocapture` shows
  `skipped: no readable system journal`.
- `tests/shutdown.rs` starts ferrometer with a forwarder whose endpoint is
  a port on `127.0.0.1` that nothing listens on, sends it SIGTERM, and
  SIGINT in a second test, and checks that it exits cleanly and logs
  `received shutdown signal` and `shutdown complete`. It needs
  `collector-unix` and `forwarder-otlphttp`, and is empty without them.
- No test ties `doc/` to the code. A change to a setting, a metric or a
  message of the log is looked for in `doc/` and in the comments of
  `examples/config.toml`, and changed there too.

<!-- BEGIN shared -->
## Shared files

The tools that are built and released this way share some files as
identical copies: `rustfmt.toml`, `src/reference.rs` in a tool that writes
a reference, `release/publish.sh`, the jobs `check` and `package` of
`.github/workflows/ci.yml` with all that comes before them, and the shared
text of this file. shelter's repository,
https://github.com/rkivalin/shelter, holds the canonical copy of each: a
change to one is made there first and copied to the others unchanged, and
the copies are compared before a release. What is a tool's own goes where
each file leaves room for it: the code that gives `src/reference.rs` what
the tool has, `release/publish.conf`, the steps between the lines
`# BEGIN own steps` and `# END own steps` of `ci.yml` and its jobs after
`package`, and this file outside its shared text.

The shared text of this file is in parts, each from a line
`<!-- BEGIN shared -->` to the next line `<!-- END shared -->`, and it is
the same in every tool down to the byte. The rest is the tool's own: whole
sections, such as its layout and its tests, and after a part, what the
tool adds to the section that the part ends in.

## Releases

A release is a signed tag, such as `v1.240`, and a GitHub release of it
with what the Dockerfile's `dist` target builds for the platforms of
`release/publish.conf`, and `SHA256SUMS` with its signature. Where
`release/publish.conf` names an image, a release pushes the image too,
tagged with the version, the base number and `latest`: `1.240`, `1` and
`latest`.

- The version is the base number, the first part of the version in
  `Cargo.toml`, which stays `N.0.0`, and the build number, the count of
  commits: `1.240`. The base number goes up when an installation can't
  upgrade without a change of its setup. A build gets the version as
  `<NAME>_VERSION`, `<NAME>` being the name of the package in upper case
  with `-` as `_`, and without it the tool reports the version in
  `Cargo.toml`. `main` stays linear, and a commit that a release tag
  reaches is never rewritten.
- `release/publish.sh` releases `main` once CI has passed on it. It drafts
  the notes from the commits since the last release and opens them in
  `$EDITOR`, builds everything in Docker, signs the tag, whose message is
  the notes, and `SHA256SUMS`, then pushes the tag and the image, if there
  is one, and creates the GitHub release. A run that stops after the tag
  picks up from it. There is no changelog file: the tags and the releases
  hold the notes.
- CI builds the release too, with `release/publish.sh --out`, and
  publishes nothing: for amd64 alone on a pull request, and for every
  platform of `release/publish.conf` on `main`. A release build that broke,
  such as a base image, nFPM or the cross build for arm64, shows there
  before a release. CI emulates no other platform, so the Dockerfile has to
  cross-compile for every platform but amd64. The script waits for the
  workflow by its file name, `ci.yml`.
- The script takes the name from `Cargo.toml`, which makes the build
  arguments `<NAME>_VERSION` and `<NAME>_REVISION`, and what is the tool's
  own from `release/publish.conf`: the image to push, which a tool without
  one leaves out, and the platforms to build for. A change for one tool
  alone goes into that file.
- It needs `gh` signed in, `jq`, `gpg` with the key that signs the tag,
  `docker login` to the registry of the image if there is one, and a
  buildx builder that builds for several platforms at once:
  `docker buildx create --name <builder> --driver docker-container`, then
  `--builder <builder>`. `--out DIR` builds a release into a directory and
  publishes nothing, and `--image` or `<NAME>_IMAGE` pushes the image
  elsewhere.
<!-- END shared -->

A release of ferrometer has the archives and the `.deb` and Arch packages
for x86_64 and aarch64 Linux, and no image: `release/publish.conf` names
none, so `release/publish.sh` refuses `--image` and `FERROMETER_IMAGE`. Its
base number goes up when a host can't upgrade without changing its setup,
such as a setting that is renamed, and `doc/upgrading.md` says what each
release asks. The build arguments are `FERROMETER_VERSION`, which
`--version` and `${version}` give, and `FERROMETER_REVISION`, which the
Dockerfile doesn't use.

The Dockerfile builds on Debian bookworm, whose glibc is the oldest that
the binary may need, cross-compiles for arm64 and links the target's own
libsystemd, from Debian's package for it, and runs the tests when it builds
for the platform that it runs on. It reads from the binary the newest
versions of glibc and of libsystemd whose symbols it uses, which the `.deb`
depends on, and fails when the binary loads a library that the packages
don't depend on. The maintainer scripts of the `.deb`, in `release/deb/`,
do what `dh_installsystemd --no-enable --no-start --restart-after-upgrade`
does: they leave a new unit disabled and stopped, and restart a running one
after an upgrade. They are shelter's with one step more: `postinst` unmasks
the unit, as the `.deb` packages of ferrometer from `0.3.0` to `0.6.0`
masked it when they were removed.

<!-- BEGIN shared -->
## Deployment details

The tool is public, and anyone runs it on their own infrastructure.
Nothing from a real deployment may appear in code, tests, examples, docs,
comments or commit messages: no hostnames, domains, addresses, account or
organization names, internal tools or private issue trackers. Use the
domains reserved for examples, such as `example.com`, and made-up names
instead.

The names that the tool lists after this paragraph are the exception: they
are the project's own and public on purpose, such as its repository, its
maintainer and where its releases are published. Only the names listed are
public: another host of the same domain, or another repository of the same
account, is not.
<!-- END shared -->

In ferrometer, these names are public on purpose:

- `Roman Kivalin <roman@shl.dev>`, the maintainer, in the metadata of the
  packages and in `LICENSE`.
- `rkivalin`, the maintainer's account on GitHub, and its repositories
  `github.com/rkivalin/ferrometer`, with the releases and the files of
  ferrometer, and `github.com/rkivalin/shelter`, with the files that the
  tools share.
- `https://github.com/rkivalin.gpg`, the keys that sign the releases.
- `kivalin.dev`, the site of the project, which shows its docs.

Everything else uses `metrics.example.com` and `loki.example.com`, with
`loki.example.net` for a second Loki, `127.0.0.1` for a target or a
receiver on the host itself, and made-up names such as `web-1` and
`myhost` for a host and `haproxy` for a scraper.

<!-- BEGIN shared -->
## Code

- Rust edition 2024 with the default `rustfmt` style. `cargo fmt --check`,
  `cargo clippy --all-targets -- -D warnings` and `cargo test` pass before
  a commit, and so do the checks that the tool's own text names.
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
<!-- END shared -->

- What ferrometer sends and reads follows the specifications of OTLP's
  metrics over HTTP, in protobuf, of Loki's push API, in protobuf with
  snappy, and of the Prometheus text format. The system collector names its
  metrics as node_exporter does, and the scraper adds `up` and the other
  series of a target as Prometheus does. systemd defines the rest: the
  journal and its cursors, the `<N>` prefixes of a log for the journal in
  sd-daemon(3), and the sandbox of the unit in systemd.exec(5).
- The messages of ferrometer's log are part of what an operator sees. The
  docs quote many of them, and
  [ferrometer's own log](doc/production.md#ferrometers-own-log) lists those
  to watch for: a change to one is a change to the docs too.

<!-- BEGIN shared -->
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
  `BREAKING CHANGE:` footer may say what to do. The notes of the next
  release list it under Upgrading.
- Add a brief body only for what would be hard to understand from the diff.
  It doesn't retell the diff or the history of the change.
- No `Co-Authored-By` or other attribution footer.
<!-- END shared -->

ferrometer's scopes are such as `config` and `logs`:
`fix(config): reject unknown keys`,
`fix(logs): ship the oldest entry when the saved cursor is gone`, and, for
a change that an operator acts on,
`build!: build the packages and archives of a release in Docker`.
