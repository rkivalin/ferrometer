use std::borrow::Cow;
use std::collections::HashMap;
use std::num::IntErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// The configuration of ferrometer.
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(extend("required" = ["instance", "metrics"]))]
pub struct Config {
    /// The host that ferrometer runs on.
    pub instance: InstanceConfig,
    /// The collectors and the forwarders of the metrics, at least one of
    /// each.
    #[serde(default)]
    pub metrics: MetricsConfig,
    /// The log shippers, which are optional.
    #[serde(default)]
    pub logs: LogsConfig,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(inline)]
pub struct InstanceConfig {
    /// The name of this host, as in `"web-1"`. It can't be empty. Every log
    /// entry gets it as the label `instance`, and `${instance.name}` puts it
    /// where the configuration names it. The metrics don't carry it unless
    /// the configuration puts it there, as a resource attribute or a static
    /// label.
    #[schemars(length(min = 1))]
    pub name: String,
}

/// The settings of TLS of an HTTP client, which every table that talks to
/// an endpoint flattens in beside its own.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[schemars(inline)]
pub struct TlsConfig {
    /// A file of the client certificate, with the certificates that its
    /// issuer needs, in PEM, for mutual TLS. It holds the private key too,
    /// unless `client-key-file` names another file. A file that ferrometer
    /// can't read, or a key that it can't use, stops it when it starts. It
    /// takes placeholders.
    pub client_cert_file: Option<PathBuf>,
    /// A file of the private key of `client-cert-file`, in PEM. It is
    /// refused without `client-cert-file`. It takes placeholders.
    pub client_key_file: Option<PathBuf>,
    /// A file of the certificates of authorities to trust on top of those
    /// that the system trusts, in PEM: for an endpoint whose certificate a
    /// private authority issued. It works with or without a client
    /// certificate. A file that ferrometer can't read or parse, or that holds
    /// no certificate, stops it when it starts. It takes placeholders.
    pub ca_cert_file: Option<PathBuf>,
}

impl TlsConfig {
    pub fn validate(&self, ctx: &str) -> Result<()> {
        if self.client_key_file.is_some() && self.client_cert_file.is_none() {
            return Err(Error::Config(format!(
                "{ctx}: client-key-file is set but client-cert-file is not"
            )));
        }
        Ok(())
    }

    /// Puts what `replace` makes of it in place of each setting that takes
    /// placeholders.
    fn replace_placeholders(&mut self, ctx: &str, replace: Replace) -> Result<()> {
        for (setting, path) in [
            ("client-cert-file", &mut self.client_cert_file),
            ("client-key-file", &mut self.client_key_file),
            ("ca-cert-file", &mut self.ca_cert_file),
        ] {
            if let Some(path) = path {
                replace_in_path(ctx, setting, path, replace)?;
            }
        }
        Ok(())
    }
}

/// The settings of authentication of an HTTP client, which every table that
/// talks to an endpoint flattens in beside its own. One way to authenticate
/// at most may be set: Basic, a bearer token, or a header of its own.
#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[schemars(inline)]
pub struct AuthConfig {
    /// The user name for HTTP Basic authentication, with `password` or
    /// `password-file`. It takes placeholders.
    ///
    /// A table uses one way to authenticate at most: Basic authentication,
    /// a bearer token, or an `Authorization` header of its own. Settings of
    /// two of them together are refused, and so are a user name without a
    /// password and a password without a user name. Without any, requests
    /// carry no credentials.
    pub username: Option<String>,
    /// The password for Basic authentication, written in the configuration,
    /// as in `"${env:METRICS_PASSWORD}"`. It takes placeholders. It is
    /// refused together with `password-file`.
    pub password: Option<String>,
    /// A file that holds the password for Basic authentication. White space
    /// at its ends is left out. ferrometer reads it once, when it starts,
    /// and a file that it can't read stops it. Under the systemd unit, the
    /// file is a credential, as in
    /// `"${env:CREDENTIALS_DIRECTORY}/metrics-password"`. It takes
    /// placeholders.
    pub password_file: Option<PathBuf>,
    /// A token that requests carry as `Authorization: Bearer` and the token,
    /// written in the configuration. It takes placeholders. It is refused
    /// together with `bearer-token-file`.
    pub bearer_token: Option<String>,
    /// A file that holds the bearer token. White space at its ends is left
    /// out. ferrometer reads it once, when it starts, and a file that it
    /// can't read stops it. It takes placeholders.
    pub bearer_token_file: Option<PathBuf>,
    /// The whole value of the `Authorization` header, for a scheme that the
    /// other settings don't cover, as in `"Token ${env:API_TOKEN}"`. It is
    /// sent as it is written once its placeholders are replaced.
    pub authorization: Option<String>,
}
impl AuthConfig {
    /// Structural validation. Run at config load.
    pub fn validate(&self, ctx: &str) -> Result<()> {
        let basic =
            self.username.is_some() || self.password.is_some() || self.password_file.is_some();
        let bearer = self.bearer_token.is_some() || self.bearer_token_file.is_some();
        let header = self.authorization.is_some();

        let methods = (basic as u8) + (bearer as u8) + (header as u8);
        if methods > 1 {
            return Err(Error::Config(format!(
                "{ctx}: multiple auth methods configured; pick one of \
                 username/password[-file], bearer-token[-file], or authorization"
            )));
        }

        if self.password.is_some() && self.password_file.is_some() {
            return Err(Error::Config(format!(
                "{ctx}: password and password-file are mutually exclusive"
            )));
        }
        if self.bearer_token.is_some() && self.bearer_token_file.is_some() {
            return Err(Error::Config(format!(
                "{ctx}: bearer-token and bearer-token-file are mutually exclusive"
            )));
        }
        if basic
            && self.username.is_some()
            && self.password.is_none()
            && self.password_file.is_none()
        {
            return Err(Error::Config(format!(
                "{ctx}: username set but no password / password-file"
            )));
        }
        if basic && self.username.is_none() {
            return Err(Error::Config(format!(
                "{ctx}: password / password-file set but no username"
            )));
        }
        Ok(())
    }

    /// Puts what `replace` makes of it in place of each setting, all of
    /// which take placeholders.
    fn replace_placeholders(&mut self, ctx: &str, replace: Replace) -> Result<()> {
        for (setting, text) in [
            ("username", &mut self.username),
            ("password", &mut self.password),
            ("bearer-token", &mut self.bearer_token),
            ("authorization", &mut self.authorization),
        ] {
            if let Some(text) = text {
                replace_in(ctx, setting, text, replace)?;
            }
        }
        for (setting, path) in [
            ("password-file", &mut self.password_file),
            ("bearer-token-file", &mut self.bearer_token_file),
        ] {
            if let Some(path) = path {
                replace_in_path(ctx, setting, path, replace)?;
            }
        }
        Ok(())
    }
}

/// Stands in for `deny_unknown_fields` on the structs that flatten auth/TLS,
/// where serde does not support the attribute. Flattened in as the last
/// field, it is offered the keys no other field has claimed and fails if
/// there are any.
#[derive(Debug, Clone, Copy, Default)]
struct DenyUnknownFields;

impl<'de> Deserialize<'de> for DenyUnknownFields {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let unclaimed =
            std::collections::BTreeMap::<String, serde::de::IgnoredAny>::deserialize(deserializer)?;
        match unclaimed.keys().next() {
            Some(key) => Err(serde::de::Error::custom(format!("unknown field `{key}`"))),
            None => Ok(Self),
        }
    }
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(inline, extend("required" = ["collectors", "forwarders"]))]
pub struct MetricsConfig {
    /// A collector gathers metrics on an interval. Each one has a table of
    /// its own, under a name that the configuration chooses, such as
    /// `system` or `haproxy`, which ferrometer's log lines use for it. The
    /// configuration needs at least one.
    #[serde(default)]
    #[schemars(extend("minProperties" = 1))]
    pub collectors: HashMap<String, CollectorConfig>,
    /// A forwarder sends the metrics of every collector to a receiver. Each
    /// one has a table of its own, under a name that the configuration
    /// chooses, such as `victoriametrics`, which ferrometer's log lines use
    /// for it. The configuration needs at least one. With several, each gets
    /// every metric and keeps a buffer of its own.
    #[serde(default)]
    #[schemars(extend("minProperties" = 1))]
    pub forwarders: HashMap<String, ForwarderConfig>,
}

#[derive(Debug, Default, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
#[schemars(inline)]
pub struct LogsConfig {
    /// A shipper reads log entries from a source and sends them to a sink.
    /// Each one has a table of its own, under a name that the configuration
    /// chooses, such as `journal`, which ferrometer's log lines use for it,
    /// with its source and its sink in tables of their own below it.
    /// Shippers are optional, and several can run side by side, each with a
    /// cursor file of its own.
    #[serde(default)]
    pub shippers: HashMap<String, ShipperConfig>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
#[schemars(inline)]
pub struct ShipperConfig {
    /// Where the shipper reads its entries.
    pub source: LogSourceConfig,
    /// Where the shipper sends its entries.
    pub sink: LogSinkConfig,
    /// How long the shipper waits after a request to the sink fails, or a
    /// read of the journal fails, before it tries again. The wait doubles
    /// with every failure in a row, up to `backoff-max`, and a request that
    /// the sink takes ends it. It has to be at least `"1s"`, and
    /// is refused if it is longer than `backoff-max`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_shipper_backoff_initial"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub backoff_initial: DurationSetting,
    /// The longest wait between two attempts that fail. It has to be at least
    /// `"1s"`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_shipper_backoff_max"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub backoff_max: DurationSetting,
}

fn default_shipper_backoff_initial() -> DurationSetting {
    DurationSetting::from_secs(1)
}

fn default_shipper_backoff_max() -> DurationSetting {
    DurationSetting::from_secs(300)
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "kebab-case")]
#[schemars(inline, transform = tag("What the source reads."))]
pub enum LogSourceConfig {
    /// The systemd journal of the host.
    Journald(JournaldSourceConfig),
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
#[schemars(inline)]
#[cfg_attr(
    not(all(feature = "log-source-journald-systemd", feature = "log-sink-loki")),
    allow(dead_code)
)]
pub struct JournaldSourceConfig {
    /// The most entries in a batch. `0` is refused.
    #[serde(default = "default_journald_batch_size")]
    #[schemars(range(min = 1))]
    pub batch_size: usize,
    /// About how large a batch may grow. `0` sets no limit. A batch ends
    /// before an entry that would take it past the limit, and an entry
    /// larger than the limit on its own goes in a batch alone. The size is
    /// counted from the message, the labels and the metadata of each entry,
    /// and comes out a little above that of the request.
    #[serde(
        deserialize_with = "deserialize_byte_size",
        default = "default_journald_batch_max_bytes"
    )]
    #[schemars(with = "SizeText")]
    pub batch_max_bytes: usize,
    /// How long a batch waits for more entries after its first one. A batch
    /// that reaches `batch-size` or `batch-max-bytes` goes at once, and with
    /// `"0s"`, every batch goes with what the journal has by then.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_journald_batch_wait"
    )]
    #[schemars(with = "DurationText")]
    pub batch_wait: DurationSetting,
    /// The file where the shipper keeps its place in the journal, which is
    /// `/var/lib/ferrometer/journal.cursor` under the systemd unit by
    /// default. It takes placeholders, and its directory is created if it
    /// is missing. A file that exists but can't be read stops ferrometer
    /// when it starts. Each shipper needs a file of its own.
    #[serde(default = "default_journald_cursor_file")]
    pub cursor_file: PathBuf,
    /// Whether to read only the journal in `/run/log/journal`, which lasts
    /// until the host stops, rather than both it and the one in
    /// `/var/log/journal`.
    #[serde(default)]
    pub runtime_only: bool,
    /// The labels that an entry takes from its fields, as a table of label
    /// names and the fields whose values they take. A table in the
    /// configuration takes the place of the default as a whole, and an empty
    /// one gives no labels from fields. An entry without the field doesn't
    /// get the label. The name of a label has letters of ASCII, digits and
    /// `_`, and doesn't begin with a digit: Loki takes no other, and a
    /// configuration with one is refused.
    #[serde(default = "default_journald_labels")]
    pub labels: std::collections::BTreeMap<String, String>,
    /// Labels that every entry gets, as a table of names and values, such as
    /// `{ job = "journal" }`. Their values take placeholders. The label
    /// `instance`, from `instance.name`, takes the place of a static label of
    /// the same name, and a label from `labels` takes the place of both. The
    /// names follow the rule of those of `labels`.
    #[serde(default)]
    pub static_labels: std::collections::BTreeMap<String, String>,
    /// The structured metadata that an entry takes from its fields, as a
    /// table of names and the fields whose values they take. A table in the
    /// configuration takes the place of the default as a whole. An empty one
    /// sends no structured metadata, which a Loki that doesn't accept it
    /// needs. A name has at least one ASCII letter or digit: Loki takes no
    /// other, and a configuration with one is refused.
    #[serde(default = "default_journald_metadata")]
    pub metadata: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "kebab-case")]
#[schemars(inline, transform = tag("Where the sink sends."))]
pub enum LogSinkConfig {
    /// The push API of Grafana Loki.
    Loki(LokiSinkConfig),
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[schemars(inline, deny_unknown_fields, transform = needs_another)]
#[cfg_attr(
    not(all(feature = "log-source-journald-systemd", feature = "log-sink-loki")),
    allow(dead_code)
)]
pub struct LokiSinkConfig {
    /// The URL of Loki, without `/loki/api/v1/push`, which ferrometer adds
    /// unless the URL ends with it, as in `"http://loki.example.com:3100"`.
    /// Slashes at its end are left out. Anything but an `http` or `https` URL
    /// with a host is refused.
    #[schemars(length(min = 1))]
    pub endpoint: String,
    #[serde(flatten)]
    pub auth: AuthConfig,
    #[serde(flatten)]
    pub tls: TlsConfig,
    /// How long a request to Loki may take, from connecting to the end of
    /// the answer. A request that takes longer fails and is tried again. It
    /// has to be at least `"1s"`.
    #[serde(deserialize_with = "deserialize_duration", default = "default_timeout")]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub timeout: DurationSetting,
    #[serde(flatten)]
    #[schemars(skip)]
    _unknown: DenyUnknownFields,
}

fn default_journald_batch_size() -> usize {
    1000
}

fn default_journald_batch_max_bytes() -> usize {
    // ~Promtail's default batch size; comfortably under Loki's 4 MiB gRPC
    // message limit even after per-stream/protobuf overhead.
    1_000_000
}

fn default_journald_batch_wait() -> DurationSetting {
    DurationSetting::from_secs(5)
}

fn default_journald_cursor_file() -> PathBuf {
    // Resolved at load time by `Config::load`. Under the shipped
    // systemd unit, StateDirectory=ferrometer causes systemd to set
    // STATE_DIRECTORY=/var/lib/ferrometer for the service.
    PathBuf::from("${env:STATE_DIRECTORY}/journal.cursor")
}

/// A label or a name of structured metadata that a journal entry gets by
/// default, with the field of the entry whose value it takes.
pub struct EntryField {
    /// The name of the label or of the structured metadata.
    pub name: &'static str,
    /// The field of the journal entry.
    pub field: &'static str,
    /// What it holds, for the reference.
    #[cfg_attr(not(test), allow(dead_code))]
    pub help: &'static str,
}

/// The labels that a journal source takes from the fields of an entry
/// unless its `labels` says otherwise.
pub const DEFAULT_JOURNAL_LABELS: [EntryField; 2] = [
    EntryField {
        name: "unit",
        field: "_SYSTEMD_UNIT",
        help: "The systemd unit of the entry, such as `ssh.service`.",
    },
    EntryField {
        name: "priority",
        field: "PRIORITY",
        help: "The priority of the entry, a number from `0` for `emerg` to `7` for `debug`.",
    },
];

/// The structured metadata that a journal source takes from the fields of
/// an entry unless its `metadata` says otherwise.
pub const DEFAULT_JOURNAL_METADATA: [EntryField; 8] = [
    EntryField {
        name: "pid",
        field: "_PID",
        help: "The process that logged the entry.",
    },
    EntryField {
        name: "syslog_identifier",
        field: "SYSLOG_IDENTIFIER",
        help: "The name that the program logs under, such as `sshd`.",
    },
    EntryField {
        name: "syslog_facility",
        field: "SYSLOG_FACILITY",
        help: "The syslog facility of the entry, as a number.",
    },
    EntryField {
        name: "transport",
        field: "_TRANSPORT",
        help: "How the entry reached the journal, such as `journal`, `stdout`, `syslog` or \
               `kernel`.",
    },
    EntryField {
        name: "hostname",
        field: "_HOSTNAME",
        help: "The name of the host that logged the entry.",
    },
    EntryField {
        name: "boot_id",
        field: "_BOOT_ID",
        help: "The boot of the host that the entry was logged in.",
    },
    EntryField {
        name: "machine_id",
        field: "_MACHINE_ID",
        help: "The machine ID of the host.",
    },
    EntryField {
        name: "cmdline",
        field: "_CMDLINE",
        help: "The command line of the process that logged the entry.",
    },
];

fn default_journald_labels() -> std::collections::BTreeMap<String, String> {
    DEFAULT_JOURNAL_LABELS
        .iter()
        .map(|each| (each.name.to_string(), each.field.to_string()))
        .collect()
}

fn default_journald_metadata() -> std::collections::BTreeMap<String, String> {
    DEFAULT_JOURNAL_METADATA
        .iter()
        .map(|each| (each.name.to_string(), each.field.to_string()))
        .collect()
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "kebab-case")]
#[schemars(
    inline,
    transform = tag(
        "What the collector reads. Any other type is refused. A type that the build of \
         ferrometer leaves out passes `ferrometer config-check`, and stops `ferrometer run` at \
         its start."
    )
)]
pub enum CollectorConfig {
    /// The host itself, from `/proc` and `/sys`.
    Unix(UnixCollectorConfig),
    /// An endpoint in the Prometheus text format.
    Prometheus(PrometheusCollectorConfig),
    /// ferrometer itself.
    Internal(InternalCollectorConfig),
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[schemars(inline, deny_unknown_fields, transform = needs_another)]
#[cfg_attr(not(feature = "collector-prometheus"), allow(dead_code))]
pub struct PrometheusCollectorConfig {
    /// The URL of the endpoint, `http` or `https`, as in
    /// `"http://127.0.0.1:8405/metrics"`. It is used as it is written.
    /// Anything but an `http` or `https` URL with a host is refused.
    #[schemars(length(min = 1))]
    pub url: String,
    /// How often the collector collects. It has to be at least `"1s"`.
    /// A collection that is still running when the next one is due delays it,
    /// so the collections of one collector never overlap, and the ones that
    /// were due meanwhile are skipped.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_interval"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub interval: DurationSetting,
    /// How long a scrape may take, from the request to the end of the
    /// answer. A scrape that takes longer fails, and `up` is `0` for it. It
    /// has to be at least `"1s"`, and shorter than `max-runtime`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_prometheus_scrape_timeout"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub scrape_timeout: DurationSetting,
    /// How long a collection may take. A collection that takes longer is
    /// ended and gives no metrics, and ferrometer logs `collector exceeded
    /// max_runtime, aborted` at `warn`. It has to be longer than
    /// `scrape-timeout`, as a scrape that `max-runtime` ends gives no `up`
    /// sample: a configuration where it isn't, also where one of the two is
    /// the default, is refused.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_prometheus_max_runtime"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub max_runtime: DurationSetting,
    #[serde(flatten)]
    pub auth: AuthConfig,
    #[serde(flatten)]
    pub tls: TlsConfig,
    /// Labels that every metric of the collector gets, as a table of names
    /// and values, such as `{ job = "haproxy", role = "edge" }`. Their
    /// values take placeholders. A static label takes the place of a label
    /// of the same name that a metric has, whether ferrometer made it or
    /// scraped it. ferrometer adds no label of its own, such as the name of
    /// the host.
    #[serde(default)]
    pub static_labels: std::collections::BTreeMap<String, String>,
    #[serde(flatten)]
    #[schemars(skip)]
    _unknown: DenyUnknownFields,
}

fn default_prometheus_scrape_timeout() -> DurationSetting {
    DurationSetting::from_secs(10)
}

fn default_prometheus_max_runtime() -> DurationSetting {
    DurationSetting::from_secs(15)
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
#[schemars(inline)]
#[cfg_attr(not(feature = "collector-unix"), allow(dead_code))]
pub struct UnixCollectorConfig {
    /// How often the collector collects. It has to be at least `"1s"`.
    /// A collection that is still running when the next one is due delays it,
    /// so the collections of one collector never overlap, and the ones that
    /// were due meanwhile are skipped.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_interval"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub interval: DurationSetting,
    /// How long a collection may take. A sub-collector that hasn't answered
    /// by then, such as `hwmon` when a sensor doesn't answer, is left out
    /// until it does, and the others report. ferrometer logs `sub-collector
    /// doesn't answer, left out until it does` at `warn`. Of `filesystem`,
    /// only the filesystems that haven't answered lack their size and free
    /// space. It has to be at least `"1s"`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_unix_max_runtime"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub max_runtime: DurationSetting,
    /// The block devices that the `disk` sub-collector reports, as a regular
    /// expression over their names in `/proc/diskstats`. The default takes
    /// whole NVMe, SCSI and virtio disks and leaves out their partitions.
    /// Adding `md\\d+`, as in `"^(nvme\\d+n\\d+|sd[a-z]+|vd[a-z]+|md\\d+)$"`,
    /// adds the arrays of software RAID. An expression that isn't valid is
    /// refused.
    #[serde(default = "default_disk_devices")]
    pub disk_devices: String,
    /// The network interfaces that the `netdev` sub-collector reports, as a
    /// regular expression over their names. The default takes the names that
    /// begin with `eth`, `en`, `wl` or `bond`, which leaves out `lo`, bridges
    /// and the interfaces of containers. An expression that isn't valid is
    /// refused.
    #[serde(default = "default_net_devices")]
    pub net_devices: String,
    /// The filesystems that the `filesystem` sub-collector reports, as a
    /// regular expression over their mount points. The default, `""`, takes
    /// every mount point. It applies after the types of filesystems that are
    /// always left out. An expression that isn't valid is refused.
    #[serde(default)]
    pub filesystem_mount_points: String,
    /// The filesystems that the `filesystem` sub-collector reports, as a
    /// regular expression over their types, such as `"^(ext4|xfs|btrfs)$"`.
    /// The default, `""`, takes every type that isn't always left out. An
    /// expression that isn't valid is refused.
    #[serde(default)]
    pub filesystem_fs_types: String,
    /// Whether the `filesystem` sub-collector reports a device once however
    /// many times it is mounted, as with bind mounts. Of the mounts of a
    /// device, the one that mounts its root, `/`, is reported, and among
    /// several, the first of their mount points in sorted order. With
    /// `false`, every mount point is reported.
    #[serde(default = "default_true")]
    pub filesystem_dedupe_devices: bool,
    /// The chips that the `hwmon` sub-collector reports, as a regular
    /// expression over their names, the value of the `chip` label. The
    /// default, `""`, takes every chip. `"^nvme"` keeps the NVMe drives and
    /// `"drivetemp"` the SATA and SAS drives, and `"^nvme|drivetemp"` both.
    /// An expression that isn't valid is refused.
    #[serde(default)]
    pub hwmon_chips: String,
    /// The sub-collectors to run, as a list of their names. A name that
    /// isn't one of them is refused. A sub-collector that can't read a file
    /// it needs is left out until it can, and the others report.
    #[serde(default = "default_unix_collectors")]
    #[schemars(transform = sub_collector_names)]
    pub collectors: Vec<String>,
    /// Labels that every metric of the collector gets, as a table of names
    /// and values, such as `{ job = "haproxy", role = "edge" }`. Their
    /// values take placeholders. A static label takes the place of a label
    /// of the same name that a metric has, whether ferrometer made it or
    /// scraped it. ferrometer adds no label of its own, such as the name of
    /// the host.
    #[serde(default)]
    pub static_labels: std::collections::BTreeMap<String, String>,
}

fn default_unix_max_runtime() -> DurationSetting {
    DurationSetting::from_secs(5)
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
#[schemars(inline)]
pub struct InternalCollectorConfig {
    /// How often the collector collects. It has to be at least `"1s"`.
    /// A collection that is still running when the next one is due delays it,
    /// so the collections of one collector never overlap, and the ones that
    /// were due meanwhile are skipped.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_interval"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub interval: DurationSetting,
    /// How long a collection may take. A collection that takes longer is
    /// ended and gives no metrics, and ferrometer logs `collector exceeded
    /// max_runtime, aborted` at `warn`. The collector of ferrometer itself
    /// waits for nothing, so the default is always enough. It has to be at
    /// least `"1s"`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_internal_max_runtime"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub max_runtime: DurationSetting,
    /// Labels that every metric of the collector gets, as a table of names
    /// and values, such as `{ job = "haproxy", role = "edge" }`. Their
    /// values take placeholders. A static label takes the place of a label
    /// of the same name that a metric has, whether ferrometer made it or
    /// scraped it. ferrometer adds no label of its own, such as the name of
    /// the host.
    #[serde(default)]
    pub static_labels: std::collections::BTreeMap<String, String>,
}

fn default_internal_max_runtime() -> DurationSetting {
    DurationSetting::from_secs(5)
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "kebab-case")]
#[schemars(
    inline,
    transform = tag("How the forwarder sends. `\"otlphttp\"` is the only type.")
)]
pub enum ForwarderConfig {
    /// OTLP over HTTP.
    Otlphttp(OtlphttpForwarderConfig),
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
#[schemars(inline, deny_unknown_fields, transform = needs_another)]
#[cfg_attr(not(feature = "forwarder-otlphttp"), allow(dead_code))]
pub struct OtlphttpForwarderConfig {
    /// The URL of the receiver's OTLP over HTTP, without `/v1/metrics`,
    /// which ferrometer adds unless the URL ends with it. For
    /// VictoriaMetrics, `"http://metrics.example.com:8428/opentelemetry"`
    /// sends to `/opentelemetry/v1/metrics`. Slashes at its end are left
    /// out. Anything but an `http` or `https` URL with a host is refused.
    #[schemars(length(min = 1))]
    pub endpoint: String,
    #[serde(flatten)]
    pub auth: AuthConfig,
    #[serde(flatten)]
    pub tls: TlsConfig,
    /// How the body of a request is compressed.
    #[serde(default)]
    pub compression: Compression,
    /// How long a request to the receiver may take, from connecting to the
    /// end of the answer. A request that takes longer fails and is tried
    /// again. At a stop, a forwarder can take this twice. It has to be at
    /// least `"1s"`.
    #[serde(deserialize_with = "deserialize_duration", default = "default_timeout")]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub timeout: DurationSetting,
    /// How many metrics the forwarder holds while they wait to be sent.
    /// Past it, the oldest batches are dropped, and the newest one always
    /// stays, also where it is larger on its own. Each metric in the buffer
    /// takes about 60 bytes.
    #[serde(default = "default_buffer_max_metrics")]
    #[schemars(range(min = 1))]
    pub buffer_max_metrics: usize,
    /// The most metrics that one request carries. A request takes the
    /// batches that wait, oldest first, up to this number, and a batch that
    /// is larger on its own goes in a request of its own.
    #[serde(default = "default_request_max_metrics")]
    #[schemars(range(min = 1))]
    pub request_max_metrics: usize,
    /// How long the forwarder waits after a request fails before it sends
    /// again. The wait doubles with every failure in a row, up to
    /// `backoff-max`, and a request that succeeds ends it. It has to be at
    /// least `"1s"`, and is refused if it is longer than `backoff-max`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_backoff_initial"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub backoff_initial: DurationSetting,
    /// The longest wait between two requests that fail. It has to be at least
    /// `"1s"`.
    #[serde(
        deserialize_with = "deserialize_duration",
        default = "default_backoff_max"
    )]
    #[schemars(with = "DurationText", extend("pattern" = NOT_ZERO))]
    pub backoff_max: DurationSetting,
    /// The attributes of the OTLP resource, which every request carries for
    /// all its metrics, as a table of names and values, such as
    /// `{ "service.instance.id" = "${instance.name}" }`. Their values take
    /// placeholders. A name with a dot is written in quotes. What a receiver
    /// does with them is its own: VictoriaMetrics adds them to every series
    /// as labels.
    #[serde(default)]
    pub resource_attributes: std::collections::BTreeMap<String, String>,
    #[serde(flatten)]
    #[schemars(skip)]
    _unknown: DenyUnknownFields,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
#[schemars(inline)]
pub enum Compression {
    /// Compressed with gzip.
    #[default]
    Gzip,
    /// Not compressed.
    None,
}

// Defaults

fn default_interval() -> DurationSetting {
    DurationSetting::from_secs(15)
}

fn default_disk_devices() -> String {
    "^(nvme\\d+n\\d+|sd[a-z]+|vd[a-z]+)$".into()
}

fn default_net_devices() -> String {
    "^(eth|en|wl|bond)".into()
}

/// The sub-collectors of the system collector, by the names that its
/// `collectors` setting takes, in the order that it runs them by default.
pub const SUB_COLLECTORS: [&str; 12] = [
    "cpu",
    "memory",
    "disk",
    "filesystem",
    "md",
    "hwmon",
    "netdev",
    "loadavg",
    "uname",
    "pressure",
    "vmstat",
    "btrfs",
];

fn default_unix_collectors() -> Vec<String> {
    SUB_COLLECTORS.iter().map(|s| (*s).to_string()).collect()
}

fn default_timeout() -> DurationSetting {
    DurationSetting::from_secs(30)
}

fn default_buffer_max_metrics() -> usize {
    100_000
}

fn default_request_max_metrics() -> usize {
    10_000
}

fn default_backoff_initial() -> DurationSetting {
    DurationSetting::from_secs(1)
}

fn default_backoff_max() -> DurationSetting {
    DurationSetting::from_secs(300)
}

// JSON Schema

/// The schema of a duration as the file spells it.
struct DurationText;

impl JsonSchema for DurationText {
    fn schema_name() -> Cow<'static, str> {
        "duration".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "pattern": "^[0-9]+[smh]$",
            "description": "A whole number of seconds, minutes or hours, as in `\"30s\"`, \
                `\"5m\"` or `\"1h\"`. Other units, fractions and combinations, such as `\"1d\"`, \
                `\"500ms\"`, `\"1.5h\"` or `\"1h30m\"`, are refused, and so is a number without \
                quotes. The longest is a year, `\"8760h\"`.",
        })
    }
}

/// The pattern of a duration that isn't zero.
const NOT_ZERO: &str = "^0*[1-9][0-9]*[smh]$";

/// The schema of a size as the file spells it.
struct SizeText;

impl JsonSchema for SizeText {
    fn schema_name() -> Cow<'static, str> {
        "size".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": ["integer", "string"],
            "minimum": 0,
            "pattern": "^\\s*[0-9]+\\s*([KkMmGg]([Bb]|[Ii][Bb])?|[Bb])?\\s*$",
            "description": "A whole number of bytes, as in `1000000`, or a string with a unit: \
                `K` or `kB`, `M` or `MB`, `G` or `GB` for powers of 1000, and `KiB`, `MiB` or \
                `GiB` for powers of 1024, in upper or lower case. `\"1M\"` is 1000000 bytes, and \
                `\"4MiB\"` is 4194304.",
        })
    }
}

/// Gives `type`, the tag of the variants of a table, the description `text`.
fn tag(text: &'static str) -> impl FnMut(&mut Schema) {
    move |schema: &mut Schema| {
        let variants = schema.get_mut("oneOf").and_then(|each| each.as_array_mut());
        for variant in variants.into_iter().flatten() {
            if let Some(tag) = variant.pointer_mut("/properties/type") {
                tag["description"] = text.into();
            }
        }
    }
}

/// Says which settings of authentication and TLS need another: a password
/// needs a user name, and a client key a client certificate.
fn needs_another(schema: &mut Schema) {
    let needs = json_schema!({
        "password": ["username"],
        "password-file": ["username"],
        "client-key-file": ["client-cert-file"],
    });
    schema.insert("dependentRequired".into(), needs.to_value());
}

/// Lists the names of the sub-collectors as the values of the items of a
/// list.
fn sub_collector_names(schema: &mut Schema) {
    if let Some(items) = schema.get_mut("items") {
        items["enum"] = SUB_COLLECTORS.to_vec().into();
    }
}

/// `seconds` as the file spells a duration, in the largest unit that it is
/// a whole number of: `"15s"`, `"5m"`, `"1h"`.
pub fn spelled_duration(seconds: u64) -> String {
    match seconds {
        0 => "0s".to_owned(),
        s if s.is_multiple_of(3600) => format!("{}h", s / 3600),
        s if s.is_multiple_of(60) => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// `bytes` as the file spells a size, in the largest unit of powers of 1000
/// that it is a whole number of: `"1M"`, `"512K"`, `"100"`.
#[cfg(test)]
pub fn spelled_size(bytes: u64) -> String {
    let units = [(1_000_000_000, "G"), (1_000_000, "M"), (1_000, "K")];
    let unit = units
        .into_iter()
        .find(|&(size, _)| bytes > 0 && bytes.is_multiple_of(size));
    match unit {
        Some((size, unit)) => format!("{}{unit}", bytes / size),
        None => bytes.to_string(),
    }
}

// Duration parsing

/// The longest duration that a setting takes, a year of 365 days. Adding it
/// to the time now can't overflow.
const LONGEST_DURATION: Duration = Duration::from_secs(365 * 24 * 3600);

/// The value of a setting that is a duration, as a [`Duration`] of no more
/// than `LONGEST_DURATION`. One that the file has longer than that is cut
/// off there, and `validate_length` refuses it.
#[derive(Debug, Clone)]
pub struct DurationSetting {
    duration: Duration,
    /// What the file says, for a duration that is too long.
    too_long: Option<String>,
}

impl DurationSetting {
    pub const fn from_secs(seconds: u64) -> Self {
        Self {
            duration: Duration::from_secs(seconds),
            too_long: None,
        }
    }
}

impl std::ops::Deref for DurationSetting {
    type Target = Duration;

    fn deref(&self) -> &Duration {
        &self.duration
    }
}

/// Serializes the duration alone, which is how the schema gets a default.
impl Serialize for DurationSetting {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.duration.serialize(serializer)
    }
}

fn deserialize_duration<'de, D>(deserializer: D) -> std::result::Result<DurationSetting, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    parse_duration(&s).map_err(serde::de::Error::custom)
}

fn parse_duration(s: &str) -> std::result::Result<DurationSetting, String> {
    let units = [('s', 1), ('m', 60), ('h', 3600)];
    let (number, unit) = units
        .into_iter()
        .find_map(|(suffix, seconds)| Some((s.strip_suffix(suffix)?, seconds)))
        .ok_or_else(|| format!("invalid duration '{s}': expected suffix s, m, or h"))?;
    let seconds = match number.parse::<u64>() {
        Ok(number) => number.checked_mul(unit),
        Err(e) if *e.kind() == IntErrorKind::PosOverflow => None,
        Err(e) => return Err(e.to_string()),
    };
    match seconds.map(Duration::from_secs) {
        Some(duration) if duration <= LONGEST_DURATION => Ok(DurationSetting {
            duration,
            too_long: None,
        }),
        _ => Ok(DurationSetting {
            duration: LONGEST_DURATION,
            too_long: Some(s.to_owned()),
        }),
    }
}

// Byte-size parsing

fn deserialize_byte_size<'de, D>(deserializer: D) -> std::result::Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Int(u64),
        Str(String),
    }
    match Raw::deserialize(deserializer)? {
        Raw::Int(n) => usize::try_from(n).map_err(serde::de::Error::custom),
        Raw::Str(s) => parse_byte_size(&s).map_err(serde::de::Error::custom),
    }
}

/// Parse a byte count: a bare integer, or an integer followed by a unit
/// (case-insensitive, whitespace allowed). `K`/`KB`, `M`/`MB`, `G`/`GB` are
/// SI (powers of 1000); `KiB`/`MiB`/`GiB` are binary (powers of 1024).
fn parse_byte_size(s: &str) -> std::result::Result<usize, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let n: u64 = num
        .parse()
        .map_err(|_| format!("invalid byte size '{s}': expected <integer>[K|M|G]"))?;
    let mult: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "m" | "mb" => 1_000_000,
        "g" | "gb" => 1_000_000_000,
        "kib" => 1 << 10,
        "mib" => 1 << 20,
        "gib" => 1 << 30,
        other => {
            return Err(format!(
                "invalid byte size '{s}': unknown unit '{other}' (expected K, M, or G)"
            ));
        }
    };
    n.checked_mul(mult)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| format!("invalid byte size '{s}': out of range"))
}

// Config loading and validation

/// Refuses a duration above `LONGEST_DURATION` for `setting` of the table
/// that `ctx` names.
fn validate_length(ctx: &str, setting: &str, value: &DurationSetting) -> Result<()> {
    if let Some(written) = &value.too_long {
        return Err(Error::Config(format!(
            "{ctx}: {setting}, {written}, must be at most {}",
            spelled_duration(LONGEST_DURATION.as_secs())
        )));
    }
    Ok(())
}

/// Refuses a duration of zero, and one above `LONGEST_DURATION`, for
/// `setting` of the table that `ctx` names.
fn validate_duration(ctx: &str, setting: &str, value: &DurationSetting) -> Result<()> {
    if value.is_zero() {
        return Err(Error::Config(format!(
            "{ctx}: {setting} must be at least 1s"
        )));
    }
    validate_length(ctx, setting, value)
}

/// Refuses `url`, the value of `setting` in the table that `ctx` names,
/// unless an HTTP client can send a request to it. The error leaves the URL
/// out, as it can hold a password. A build without an HTTP client checks
/// only that it isn't empty.
fn validate_url(ctx: &str, setting: &str, url: &str) -> Result<()> {
    if url.is_empty() {
        return Err(Error::Config(format!("{ctx}: {setting} must not be empty")));
    }
    #[cfg(any(
        feature = "collector-prometheus",
        feature = "forwarder-otlphttp",
        feature = "log-sink-loki"
    ))]
    if let Err(reason) = check_url(url) {
        return Err(Error::Config(format!(
            "{ctx}: {setting} isn't an http or https URL with a host: {reason}"
        )));
    }
    Ok(())
}

/// Refuses `endpoint`, the setting of the table that `ctx` names, as
/// `validate_url` does, with the slash that follows it in the URL of each
/// request.
fn validate_endpoint(ctx: &str, endpoint: &str) -> Result<()> {
    if endpoint.is_empty() {
        return validate_url(ctx, "endpoint", endpoint);
    }
    validate_url(ctx, "endpoint", &format!("{endpoint}/"))
}

/// Says why a request can't go to `url`, without a part of it.
#[cfg(any(
    feature = "collector-prometheus",
    feature = "forwarder-otlphttp",
    feature = "log-sink-loki"
))]
fn check_url(url: &str) -> std::result::Result<(), String> {
    let other_scheme = || Err("it doesn't begin with http:// or https://".to_owned());
    let parsed = match reqwest::Url::parse(url) {
        Ok(parsed) => parsed,
        Err(_) if !url.trim_start().to_ascii_lowercase().starts_with("http") => {
            return other_scheme();
        }
        Err(e) => return Err(e.to_string()),
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return other_scheme();
    }
    // The URL standard takes these in a host, and the client's own type for
    // a URI, which reqwest makes of the URL for each request, doesn't.
    let refused = ['"', '`', '{', '}'];
    match parsed
        .host_str()
        .and_then(|host| host.matches(refused).next())
    {
        Some(found) => Err(format!("a host can't have a '{found}'")),
        None => Ok(()),
    }
}

/// Refuses a table of labels, `setting` of the table that `ctx` names, with
/// a name that Loki doesn't take. Loki's documentation allows a `:` too, but
/// its push API refuses a stream that has one in the name of a label.
fn validate_loki_labels(
    ctx: &str,
    setting: &str,
    labels: &std::collections::BTreeMap<String, String>,
) -> Result<()> {
    for name in labels.keys() {
        let taken = !name.is_empty()
            && !name.starts_with(|c: char| c.is_ascii_digit())
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !taken {
            return Err(Error::Config(format!(
                "{ctx}: {setting}: Loki takes no label named '{name}': a name must have only \
                 ASCII letters, digits and _, and not begin with a digit"
            )));
        }
    }
    Ok(())
}

/// Refuses a name of structured metadata without an ASCII letter or digit,
/// such as an empty one. Loki replaces the other characters with `_`, and
/// answers a request with a name that has nothing else left with 500, so the
/// shipper would send the same batch forever.
fn validate_loki_metadata(
    ctx: &str,
    metadata: &std::collections::BTreeMap<String, String>,
) -> Result<()> {
    for name in metadata.keys() {
        if !name.contains(|c: char| c.is_ascii_alphanumeric()) {
            return Err(Error::Config(format!(
                "{ctx}: metadata: Loki takes no structured metadata named '{name}': a name must \
                 have an ASCII letter or digit"
            )));
        }
    }
    Ok(())
}

/// Refuses a backoff of zero or above `LONGEST_DURATION`, and one that
/// starts above its longest wait.
fn validate_backoff(ctx: &str, initial: &DurationSetting, max: &DurationSetting) -> Result<()> {
    validate_duration(ctx, "backoff-initial", initial)?;
    validate_duration(ctx, "backoff-max", max)?;
    if **initial > **max {
        return Err(Error::Config(format!(
            "{ctx}: backoff-initial must not exceed backoff-max"
        )));
    }
    Ok(())
}

/// Says on one line what `error`, of parsing `content`, is and where. It
/// leaves out the text there, which `toml` puts into its own form of the
/// error, and a value of the wrong type, as either can hold a password.
fn describe_parse_error(content: &str, error: &toml::de::Error) -> String {
    let message = error.message();
    // The two messages of serde that show the value of any setting, after its
    // kind and in backticks or quotes.
    let wrong = ["invalid type: ", "invalid value: "]
        .into_iter()
        .find_map(|start| Some((start, message.strip_prefix(start)?)));
    let message = match wrong {
        Some((start, rest)) => {
            let (found, expected) = rest.rsplit_once(", expected ").unwrap_or((rest, "another"));
            let kind = found.split(['`', '"']).next().unwrap_or_default();
            format!("{start}{}, expected {expected}", kind.trim_end())
        }
        None => message.to_owned(),
    };
    match error.span() {
        Some(span) => {
            let (line, column) = line_and_column(content, span.start);
            format!("line {line}, column {column}: {message}")
        }
        None => message,
    }
}

/// The line of `text` that the byte at `index` is on, and its column in
/// characters, both counted from 1. The end of the text is on its last line,
/// also when a newline ends that.
fn line_and_column(text: &str, index: usize) -> (usize, usize) {
    let before = match text.get(..index) {
        Some(before) if before.len() < text.len() => before,
        _ => text.strip_suffix('\n').unwrap_or(text),
    };
    let start = before.rfind('\n').map_or(0, |newline| newline + 1);
    (
        before.matches('\n').count() + 1,
        before[start..].chars().count() + 1,
    )
}

impl Config {
    /// Load + validate + resolve placeholders. Used by `run`.
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_unresolved(path)?.resolve()
    }

    /// The configuration with what its placeholders stand for. Two texts can
    /// give one path, so the cursor files are compared again.
    fn resolve(mut self) -> Result<Self> {
        let instance_name = self.instance.name.clone();
        self.replace_placeholders(&|text| expand_placeholders(text, &instance_name))?;
        self.validate_cursor_files()?;
        Ok(self)
    }

    /// Load + validate only, without resolving placeholders, whose syntax
    /// and names are checked. Used by `config-check`: an admin running
    /// `ferrometer config-check` from a shell does not have the service's
    /// `STATE_DIRECTORY` / `CREDENTIALS_DIRECTORY` env vars in scope, but the
    /// config is still well-formed.
    pub fn load_unresolved(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| Error::Config(format!("failed to read {}: {e}", path.display())))?;
        Self::parse(&content)
    }

    /// Parse + validate the text of a configuration, without resolving its
    /// placeholders.
    fn parse(content: &str) -> Result<Self> {
        let mut config: Config = toml::from_str(content).map_err(|e| {
            let what = describe_parse_error(content, &e);
            Error::Config(format!("failed to parse config: {what}"))
        })?;
        config.validate()?;
        config.replace_placeholders(&|text| {
            check_placeholders(text)?;
            Ok(text.to_owned())
        })?;
        Ok(config)
    }

    /// Puts what `replace` makes of it in place of each setting that takes
    /// placeholders. The settings are listed here explicitly rather than
    /// derived reflectively so the contract is obvious at the call site.
    fn replace_placeholders(&mut self, replace: Replace) -> Result<()> {
        for (name, collector) in &mut self.metrics.collectors {
            let ctx = format!("collector {name}");
            match collector {
                CollectorConfig::Unix(c) => {
                    replace_in_values(&ctx, "static-labels", &mut c.static_labels, replace)?;
                }
                CollectorConfig::Internal(c) => {
                    replace_in_values(&ctx, "static-labels", &mut c.static_labels, replace)?;
                }
                CollectorConfig::Prometheus(c) => {
                    c.auth.replace_placeholders(&ctx, replace)?;
                    c.tls.replace_placeholders(&ctx, replace)?;
                    replace_in_values(&ctx, "static-labels", &mut c.static_labels, replace)?;
                }
            }
        }

        for (name, forwarder) in &mut self.metrics.forwarders {
            let ctx = format!("forwarder {name}");
            match forwarder {
                ForwarderConfig::Otlphttp(c) => {
                    c.auth.replace_placeholders(&ctx, replace)?;
                    c.tls.replace_placeholders(&ctx, replace)?;
                    let attributes = &mut c.resource_attributes;
                    replace_in_values(&ctx, "resource-attributes", attributes, replace)?;
                }
            }
        }

        for (name, shipper) in &mut self.logs.shippers {
            match &mut shipper.source {
                LogSourceConfig::Journald(c) => {
                    let ctx = format!("shipper {name} source");
                    replace_in_path(&ctx, "cursor-file", &mut c.cursor_file, replace)?;
                    replace_in_values(&ctx, "static-labels", &mut c.static_labels, replace)?;
                }
            }
            match &mut shipper.sink {
                LogSinkConfig::Loki(c) => {
                    let ctx = format!("shipper {name} sink");
                    c.auth.replace_placeholders(&ctx, replace)?;
                    c.tls.replace_placeholders(&ctx, replace)?;
                }
            }
        }

        Ok(())
    }

    fn validate(&self) -> Result<()> {
        if self.instance.name.is_empty() {
            return Err(Error::Config("instance.name must not be empty".into()));
        }
        if self.metrics.collectors.is_empty() {
            return Err(Error::Config(
                "at least one collector must be configured".into(),
            ));
        }
        if self.metrics.forwarders.is_empty() {
            return Err(Error::Config(
                "at least one forwarder must be configured".into(),
            ));
        }

        for (name, collector) in &self.metrics.collectors {
            match collector {
                CollectorConfig::Unix(unix) => {
                    self.validate_unix_collector(name, unix)?;
                }
                CollectorConfig::Prometheus(prom) => {
                    self.validate_prometheus_collector(name, prom)?;
                }
                CollectorConfig::Internal(internal) => {
                    let ctx = format!("collector {name}");
                    validate_duration(&ctx, "interval", &internal.interval)?;
                    validate_duration(&ctx, "max-runtime", &internal.max_runtime)?;
                }
            }
        }

        for (name, forwarder) in &self.metrics.forwarders {
            match forwarder {
                ForwarderConfig::Otlphttp(otlp) => {
                    self.validate_otlphttp_forwarder(name, otlp)?;
                }
            }
        }

        for (name, shipper) in &self.logs.shippers {
            validate_backoff(
                &format!("shipper {name}"),
                &shipper.backoff_initial,
                &shipper.backoff_max,
            )?;
            match &shipper.source {
                LogSourceConfig::Journald(c) => {
                    if c.batch_size == 0 {
                        return Err(Error::Config(format!(
                            "shipper {name} source: batch-size must be greater than 0"
                        )));
                    }
                    validate_length(
                        &format!("shipper {name} source"),
                        "batch-wait",
                        &c.batch_wait,
                    )?;
                }
            }
            match &shipper.sink {
                LogSinkConfig::Loki(c) => {
                    match &shipper.source {
                        LogSourceConfig::Journald(source) => {
                            let ctx = format!("shipper {name} source");
                            validate_loki_labels(&ctx, "labels", &source.labels)?;
                            validate_loki_labels(&ctx, "static-labels", &source.static_labels)?;
                            validate_loki_metadata(&ctx, &source.metadata)?;
                        }
                    }
                    let ctx = format!("shipper {name} sink");
                    validate_endpoint(&ctx, &c.endpoint)?;
                    c.auth.validate(&ctx)?;
                    c.tls.validate(&ctx)?;
                    validate_duration(&ctx, "timeout", &c.timeout)?;
                }
            }
        }

        self.validate_cursor_files()
    }

    /// Refuses two shippers with one cursor file, in which each would
    /// overwrite the place of the other.
    fn validate_cursor_files(&self) -> Result<()> {
        let mut shippers: Vec<_> = self.logs.shippers.iter().collect();
        shippers.sort_by_key(|(name, _)| *name);
        let mut names = HashMap::new();
        for (name, shipper) in shippers {
            let LogSourceConfig::Journald(source) = &shipper.source;
            if let Some(other) = names.insert(&source.cursor_file, name) {
                return Err(Error::Config(format!(
                    "shippers {other} and {name} have the same cursor-file, {}: each needs one of \
                     its own",
                    source.cursor_file.display()
                )));
            }
        }
        Ok(())
    }

    fn validate_unix_collector(&self, name: &str, config: &UnixCollectorConfig) -> Result<()> {
        let ctx = format!("collector {name}");
        validate_duration(&ctx, "interval", &config.interval)?;
        validate_duration(&ctx, "max-runtime", &config.max_runtime)?;

        #[cfg(feature = "collector-unix")]
        {
            regex::Regex::new(&config.disk_devices).map_err(|e| {
                Error::Config(format!("collector {name}: invalid disk-devices regex: {e}"))
            })?;
            regex::Regex::new(&config.net_devices).map_err(|e| {
                Error::Config(format!("collector {name}: invalid net-devices regex: {e}"))
            })?;
            regex::Regex::new(&config.filesystem_mount_points).map_err(|e| {
                Error::Config(format!(
                    "collector {name}: invalid filesystem-mount-points regex: {e}"
                ))
            })?;
            regex::Regex::new(&config.filesystem_fs_types).map_err(|e| {
                Error::Config(format!(
                    "collector {name}: invalid filesystem-fs-types regex: {e}"
                ))
            })?;
            regex::Regex::new(&config.hwmon_chips).map_err(|e| {
                Error::Config(format!("collector {name}: invalid hwmon-chips regex: {e}"))
            })?;
        }

        for c in &config.collectors {
            if !SUB_COLLECTORS.contains(&c.as_str()) {
                return Err(Error::Config(format!(
                    "collector {name}: unknown sub-collector '{c}'"
                )));
            }
        }
        Ok(())
    }

    fn validate_prometheus_collector(
        &self,
        name: &str,
        config: &PrometheusCollectorConfig,
    ) -> Result<()> {
        let ctx = format!("collector {name}");
        validate_url(&ctx, "url", &config.url)?;
        validate_duration(&ctx, "interval", &config.interval)?;
        validate_duration(&ctx, "scrape-timeout", &config.scrape_timeout)?;
        validate_length(&ctx, "max-runtime", &config.max_runtime)?;
        if *config.max_runtime <= *config.scrape_timeout {
            return Err(Error::Config(format!(
                "{ctx}: max-runtime, {}, must be longer than scrape-timeout, {}",
                spelled_duration(config.max_runtime.as_secs()),
                spelled_duration(config.scrape_timeout.as_secs()),
            )));
        }
        config.auth.validate(&ctx)?;
        config.tls.validate(&ctx)?;
        Ok(())
    }

    fn validate_otlphttp_forwarder(
        &self,
        name: &str,
        config: &OtlphttpForwarderConfig,
    ) -> Result<()> {
        let ctx = format!("forwarder {name}");
        validate_endpoint(&ctx, &config.endpoint)?;
        config.auth.validate(&ctx)?;
        config.tls.validate(&ctx)?;
        if config.buffer_max_metrics == 0 {
            return Err(Error::Config(format!(
                "forwarder {name}: buffer-max-metrics must be greater than 0"
            )));
        }
        if config.request_max_metrics == 0 {
            return Err(Error::Config(format!(
                "forwarder {name}: request-max-metrics must be greater than 0"
            )));
        }
        validate_duration(&ctx, "timeout", &config.timeout)?;
        validate_backoff(&ctx, &config.backoff_initial, &config.backoff_max)
    }
}

// Placeholder expansion
//
// Supported forms inside `${...}`:
//   env:VAR          — value of environment variable VAR
//   instance.name    — the top-level [instance].name
//   version          — ferrometer's own version (crate::VERSION)
//
// Unknown placeholders and unset env vars are hard errors at load time. An
// error names the setting and the placeholder, but not the whole value, which
// can be a secret.

/// Makes the text that takes the place of a setting that takes placeholders.
type Replace<'a> = &'a dyn Fn(&str) -> std::result::Result<String, String>;

/// Replaces `text`, the value of `setting` in the table that `ctx` names.
fn replace_in(ctx: &str, setting: &str, text: &mut String, replace: Replace) -> Result<()> {
    *text = replace(text).map_err(|e| Error::Config(format!("{ctx}: {setting}: {e}")))?;
    Ok(())
}

/// Replaces `path`, the value of `setting` in the table that `ctx` names.
fn replace_in_path(ctx: &str, setting: &str, path: &mut PathBuf, replace: Replace) -> Result<()> {
    let mut text = path
        .to_str()
        .ok_or_else(|| Error::Config(format!("{ctx}: {setting}: the path isn't UTF-8")))?
        .to_owned();
    replace_in(ctx, setting, &mut text, replace)?;
    *path = PathBuf::from(text);
    Ok(())
}

/// Replaces the values of `table`, `setting` of the table that `ctx` names.
fn replace_in_values(
    ctx: &str,
    setting: &str,
    table: &mut std::collections::BTreeMap<String, String>,
    replace: Replace,
) -> Result<()> {
    for (name, value) in table {
        replace_in(ctx, &format!("{setting} \"{name}\""), value, replace)?;
    }
    Ok(())
}

enum Placeholder<'a> {
    InstanceName,
    Version,
    Env(&'a str),
}

impl<'a> Placeholder<'a> {
    /// The placeholder that is written as `${inner}`.
    fn parse(inner: &'a str) -> std::result::Result<Self, String> {
        match inner {
            "instance.name" => Ok(Self::InstanceName),
            "version" => Ok(Self::Version),
            _ => match inner.strip_prefix("env:") {
                Some(name) if !name.is_empty() => Ok(Self::Env(name)),
                _ => Err(format!(
                    "unknown placeholder '${{{inner}}}': it must be ${{instance.name}}, \
                     ${{version}} or ${{env:VAR}}"
                )),
            },
        }
    }
}

/// `text` with what `value_of` gives in place of each of its placeholders.
fn substitute(
    text: &str,
    value_of: impl Fn(Placeholder) -> std::result::Result<String, String>,
) -> std::result::Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or("unterminated placeholder: a '${' must have its '}'")?;
        out.push_str(&value_of(Placeholder::parse(&after[..end])?)?);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Checks the syntax and the names of the placeholders of `text`, without
/// looking for the variables of the environment that they name.
fn check_placeholders(text: &str) -> std::result::Result<(), String> {
    substitute(text, |_| Ok(String::new())).map(|_| ())
}

fn expand_placeholders(text: &str, instance_name: &str) -> std::result::Result<String, String> {
    substitute(text, |placeholder| match placeholder {
        Placeholder::InstanceName => Ok(instance_name.to_owned()),
        Placeholder::Version => Ok(crate::VERSION.to_owned()),
        Placeholder::Env(name) => std::env::var(name).map_err(|_| {
            format!("${{env:{name}}} referenced but environment variable '{name}' is not set")
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_size_parsing() {
        assert_eq!(parse_byte_size("0"), Ok(0));
        assert_eq!(parse_byte_size("1048576"), Ok(1 << 20));
        assert_eq!(parse_byte_size("1M"), Ok(1_000_000));
        assert_eq!(parse_byte_size("2 mb"), Ok(2_000_000));
        assert_eq!(parse_byte_size("512K"), Ok(512_000));
        assert_eq!(parse_byte_size("1g"), Ok(1_000_000_000));
        assert_eq!(parse_byte_size("1MiB"), Ok(1 << 20));
        assert_eq!(parse_byte_size("1KiB"), Ok(1024));
        assert_eq!(parse_byte_size("1 gib"), Ok(1 << 30));
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("M").is_err());
        assert!(parse_byte_size("1T").is_err());
        assert!(parse_byte_size("1.5M").is_err());
    }

    #[test]
    fn version_placeholder_is_the_build_version() {
        let value = expand_placeholders("ferrometer/${version}", "myhost").unwrap();
        assert_eq!(value, format!("ferrometer/{}", crate::VERSION));
    }

    /// Every table the config has, with auth and TLS keys on each struct
    /// that flattens them.
    const FULL: &str = r#"
[instance]
name = "myhost"

[metrics.collectors.system]
type = "unix"
interval = "15s"

[metrics.collectors.haproxy]
type = "prometheus"
url = "http://127.0.0.1:8405/metrics"
username = "scraper"
password = "secret"
ca-cert-file = "/etc/ferrometer/ca.pem"

[metrics.collectors.haproxy.static-labels]
job = "haproxy"

[metrics.collectors.self]
type = "internal"
interval = "15s"
max-runtime = "5s"
static-labels = { role = "edge" }

[metrics.forwarders.victoriametrics]
type = "otlphttp"
endpoint = "http://metrics.example.com:8428/opentelemetry"
bearer-token = "token"
client-cert-file = "/etc/ferrometer/client.pem"
timeout = "30s"

[logs.shippers.journal]
backoff-max = "5m"

[logs.shippers.journal.source]
type = "journald"
batch-size = 1000

[logs.shippers.journal.sink]
type = "loki"
endpoint = "http://loki.example.com:3100"
authorization = "Bearer token"
client-key-file = "/etc/ferrometer/client.key"
"#;

    #[test]
    fn known_keys_are_accepted() {
        let config: Config = toml::from_str(FULL).unwrap();

        // The flattened auth/TLS keys still reach their structs.
        let CollectorConfig::Prometheus(prometheus) = &config.metrics.collectors["haproxy"] else {
            panic!("haproxy is not a prometheus collector");
        };
        assert_eq!(prometheus.auth.username.as_deref(), Some("scraper"));
        assert!(prometheus.tls.ca_cert_file.is_some());
        let ForwarderConfig::Otlphttp(otlphttp) = &config.metrics.forwarders["victoriametrics"];
        assert_eq!(otlphttp.auth.bearer_token.as_deref(), Some("token"));
        assert!(otlphttp.tls.client_cert_file.is_some());
        let LogSinkConfig::Loki(loki) = &config.logs.shippers["journal"].sink;
        assert_eq!(loki.auth.authorization.as_deref(), Some("Bearer token"));
        assert!(loki.tls.client_key_file.is_some());
    }

    #[test]
    fn unknown_keys_are_rejected() {
        // (line of FULL to put the stray key after, the stray key)
        let cases = [
            // Top of the file: a key outside any table.
            ("", "interval"),
            ("[instance]", "nmae"),
            ("[metrics.collectors.system]", "intervall"),
            ("[metrics.collectors.haproxy]", "usrname"),
            ("[metrics.collectors.self]", "url"),
            ("[metrics.forwarders.victoriametrics]", "time-out"),
            // The misplacement that went unnoticed: a source key one table up.
            ("[logs.shippers.journal]", "batch-max-bytes"),
            ("[logs.shippers.journal.source]", "batch-sise"),
            ("[logs.shippers.journal.sink]", "client-key"),
        ];
        for (after, stray) in cases {
            assert!(FULL.contains(after));
            let text = FULL.replacen(after, &format!("{after}\n{stray} = \"1s\""), 1);
            let err = toml::from_str::<Config>(&text).unwrap_err().to_string();
            assert!(
                err.contains(&format!("unknown field `{stray}`")),
                "`{stray}` after `{after}`: {err}"
            );
        }

        for table in ["bogus", "metrics.bogus", "logs.bogus"] {
            let text = format!("{FULL}\n[{table}]\n");
            let err = toml::from_str::<Config>(&text).unwrap_err().to_string();
            assert!(err.contains("unknown field `bogus`"), "[{table}]: {err}");
        }
    }

    fn parse_error(text: &str) -> String {
        let err = Config::parse(text).unwrap_err().to_string();
        let err = err.strip_prefix("config error: failed to parse config: ");
        err.expect("an error of the parser").to_owned()
    }

    #[test]
    fn says_where_an_error_of_the_syntax_is() {
        for (text, expected) in [
            ("", "line 1, column 1: missing field `instance`"),
            (
                "instance",
                "line 1, column 9: key with no value, expected `=`",
            ),
            (
                "[instance]\nname = web-1\n[metrics]\n",
                "line 2, column 8: string values must be quoted, expected literal string",
            ),
            (
                "[instance]\n\nname = \"é\" x\n",
                "line 3, column 12: unexpected key or value, expected newline, `#`",
            ),
            (
                "[instance]\nnome = \"web-1\"\n",
                "line 2, column 1: unknown field `nome`, expected `name`",
            ),
            (
                "[a]\nb = [\"é\"",
                "line 2, column 9: unclosed array, expected `]`",
            ),
            (
                "[instance]\nname = '''\nweb-1\n",
                "line 3, column 6: invalid multi-line literal string, expected `'`",
            ),
        ] {
            assert_eq!(parse_error(text), expected, "{text:?}");
        }
    }

    #[test]
    fn leaves_the_text_of_the_file_out_of_an_error_of_the_syntax() {
        let clients = [
            "metrics.collectors.haproxy",
            "metrics.forwarders.local",
            "logs.shippers.journal.sink",
        ];
        for table in clients {
            for (settings, message) in [
                ("password = \"hunter2\\q\"", "missing escaped value"),
                ("password = \"hunter2", "invalid basic string"),
                ("password = hunter2\"", "missing opening quote"),
                (
                    "password = 12345",
                    "invalid type: integer, expected a string",
                ),
                (
                    "password = 123.45",
                    "invalid type: floating point, expected a string",
                ),
                (
                    "password = [\"hunter2\"]",
                    "invalid type: sequence, expected a string",
                ),
            ] {
                let err = parse_error(&with(table, settings));
                assert!(err.contains(message), "[{table}] {settings}: {err}");
                for part in ["hunter2", "123", "\n"] {
                    assert!(!err.contains(part), "[{table}] {settings}: {err}");
                }
            }
        }
        for value in [
            "\"hunter2, expected 12345\"",
            "'a`hunter2`, expected `12345'",
            "\"a\\\"hunter2\\\", expected \\\"12345\"",
        ] {
            let labels = format!("static-labels = {value}");
            let err = parse_error(&with("metrics.collectors.system", &labels));
            assert_eq!(
                err, "line 5, column 1: invalid type: string, expected a map",
                "{labels}"
            );
        }
        for (line, what) in URLS {
            let (setting, _) = line.split_once(" = ").unwrap();
            for broken in [
                "\"http://user:hunter2@web.example.com",
                "http://user:hunter2@web.example.com\"",
                "http://user:hunter2@web.example.com",
            ] {
                let text = LEAST.replacen(line, &format!("{setting} = {broken}"), 1);
                let err = parse_error(&text);
                for part in ["user", "hunter2", "example"] {
                    assert!(!err.contains(part), "{what} = {broken}: {err}");
                }
            }
        }
    }

    #[test]
    fn spells_a_default_as_the_file_does() {
        for seconds in [0, 1, 5, 15, 60, 90, 300, 3600, 5400, 86_400] {
            let spelled = spelled_duration(seconds);
            assert_eq!(
                parse_duration(&spelled).map(|parsed| *parsed),
                Ok(Duration::from_secs(seconds))
            );
        }
        assert_eq!(spelled_duration(300), "5m");
        for bytes in [0, 1, 999, 1000, 1_000_000, 1_048_576, 4_000_000_000] {
            let spelled = spelled_size(bytes);
            assert_eq!(parse_byte_size(&spelled), Ok(bytes as usize));
        }
        assert_eq!(spelled_size(1_000_000), "1M");
    }

    #[test]
    fn gives_each_default_of_a_journal_entry_a_name_of_its_own_and_help() {
        let defaults = DEFAULT_JOURNAL_LABELS
            .iter()
            .chain(&DEFAULT_JOURNAL_METADATA);
        let mut names = std::collections::BTreeSet::new();
        for each in defaults {
            assert!(names.insert(each.name), "{} is there twice", each.name);
            assert!(!each.help.is_empty(), "{} has no help", each.name);
        }
    }

    /// A table of each kind, with the settings that it needs alone.
    const LEAST: &str = r#"
[instance]
name = "myhost"

[metrics.collectors.system]
type = "unix"

[metrics.collectors.haproxy]
type = "prometheus"
url = "http://127.0.0.1:8405/metrics"

[metrics.collectors.self]
type = "internal"

[metrics.forwarders.local]
type = "otlphttp"
endpoint = "http://127.0.0.1:4318"

[logs.shippers.journal]

[logs.shippers.journal.source]
type = "journald"

[logs.shippers.journal.sink]
type = "loki"
endpoint = "http://127.0.0.1:3100"
"#;

    /// `LEAST` with `settings` under the heading of `table`.
    fn with(table: &str, settings: &str) -> String {
        let heading = format!("[{table}]\n");
        assert!(LEAST.contains(&heading), "{heading}");
        LEAST.replacen(&heading, &format!("{heading}{settings}\n"), 1)
    }

    /// Asserts that a configuration with `settings` in `table` is refused
    /// with `message`.
    fn assert_refused(table: &str, settings: &str, message: &str) {
        match Config::parse(&with(table, settings)) {
            Ok(_) => panic!("[{table}] takes {settings}"),
            Err(err) => assert_eq!(err.to_string(), format!("config error: {message}")),
        }
    }

    fn assert_taken(table: &str, settings: &str) {
        if let Err(err) = Config::parse(&with(table, settings)) {
            panic!("[{table}] refuses {settings}: {err}");
        }
    }

    #[test]
    fn takes_the_defaults() {
        Config::parse(LEAST).unwrap();
    }

    #[test]
    fn refuses_a_duration_of_zero_where_it_has_no_meaning() {
        let tables = [
            (
                "metrics.collectors.system",
                "collector system",
                &["interval", "max-runtime"][..],
            ),
            (
                "metrics.collectors.haproxy",
                "collector haproxy",
                &["interval", "scrape-timeout"],
            ),
            (
                "metrics.collectors.self",
                "collector self",
                &["interval", "max-runtime"],
            ),
            (
                "metrics.forwarders.local",
                "forwarder local",
                &["timeout", "backoff-initial", "backoff-max"],
            ),
            (
                "logs.shippers.journal",
                "shipper journal",
                &["backoff-initial", "backoff-max"],
            ),
            (
                "logs.shippers.journal.sink",
                "shipper journal sink",
                &["timeout"],
            ),
        ];
        for (table, ctx, settings) in tables {
            for setting in settings {
                for zero in ["0s", "0m", "00h"] {
                    assert_refused(
                        table,
                        &format!("{setting} = \"{zero}\""),
                        &format!("{ctx}: {setting} must be at least 1s"),
                    );
                }
                assert_taken(
                    table,
                    &format!(
                        "{setting} = \"{}\"",
                        if *setting == "backoff-max" {
                            "1m"
                        } else {
                            "1s"
                        }
                    ),
                );
            }
        }
    }

    #[test]
    fn refuses_a_duration_of_more_than_a_year() {
        let tables = [
            (
                "metrics.collectors.system",
                "collector system",
                &["interval", "max-runtime"][..],
            ),
            (
                "metrics.collectors.haproxy",
                "collector haproxy",
                &["interval", "scrape-timeout", "max-runtime"],
            ),
            (
                "metrics.collectors.self",
                "collector self",
                &["interval", "max-runtime"],
            ),
            (
                "metrics.forwarders.local",
                "forwarder local",
                &["timeout", "backoff-initial", "backoff-max"],
            ),
            (
                "logs.shippers.journal",
                "shipper journal",
                &["backoff-initial", "backoff-max"],
            ),
            (
                "logs.shippers.journal.source",
                "shipper journal source",
                &["batch-wait"],
            ),
            (
                "logs.shippers.journal.sink",
                "shipper journal sink",
                &["timeout"],
            ),
        ];
        let too_long = [
            "31536001s",
            "525601m",
            "8761h",
            // They overflow a count of seconds, and the last two any number.
            "307445734561825861m",
            "5124095576030432h",
            "18446744073709551616s",
            "99999999999999999999999h",
        ];
        for (table, ctx, settings) in tables {
            for setting in settings {
                for value in too_long {
                    assert_refused(
                        table,
                        &format!("{setting} = \"{value}\""),
                        &format!("{ctx}: {setting}, {value}, must be at most 8760h"),
                    );
                }
                // Those that another setting may not be shorter than.
                let needs = match *setting {
                    "backoff-initial" => "backoff-max = \"8760h\"",
                    "scrape-timeout" => continue,
                    _ => "",
                };
                for value in ["31536000s", "525600m", "8760h"] {
                    assert_taken(table, &format!("{setting} = \"{value}\"\n{needs}"));
                }
            }
        }
        // A max-runtime has to be longer.
        assert_taken(
            "metrics.collectors.haproxy",
            "scrape-timeout = \"31535999s\"\nmax-runtime = \"31536000s\"",
        );
        assert_refused(
            "metrics.collectors.haproxy",
            "scrape-timeout = \"8760h\"",
            "collector haproxy: max-runtime, 15s, must be longer than scrape-timeout, 8760h",
        );
    }

    #[test]
    fn holds_no_duration_that_overflows_a_time() {
        for written in ["8760h", "8761h", "99999999999999999999h"] {
            let held = *parse_duration(written).unwrap();
            assert_eq!(held, LONGEST_DURATION, "{written}");
            // A backoff doubles before it is cut to its longest wait.
            let later = std::time::Instant::now().checked_add(held * 2);
            assert!(later.is_some(), "{written}");
        }
    }

    #[test]
    fn refuses_a_placeholder_that_it_does_not_know_and_one_without_its_end() {
        let unknown = |inner: &str| {
            format!(
                "unknown placeholder '${{{inner}}}': it must be ${{instance.name}}, ${{version}} \
                 or ${{env:VAR}}"
            )
        };
        let unterminated = "unterminated placeholder: a '${' must have its '}'";
        let bad = [
            ("${hostname}", unknown("hostname")),
            ("a ${version} b ${ENV:X}", unknown("ENV:X")),
            ("${env:}", unknown("env:")),
            ("${}", unknown("")),
            ("${env:DIR/file", unterminated.to_owned()),
            ("${version}${", unterminated.to_owned()),
        ];
        let clients = [
            ("metrics.collectors.haproxy", "collector haproxy"),
            ("metrics.forwarders.local", "forwarder local"),
            ("logs.shippers.journal.sink", "shipper journal sink"),
        ];
        // (the setting, the ones that it needs)
        let settings = [
            ("username", "password = \"p\""),
            ("password", "username = \"u\""),
            ("password-file", "username = \"u\""),
            ("bearer-token", ""),
            ("bearer-token-file", ""),
            ("authorization", ""),
            ("client-cert-file", ""),
            ("client-key-file", "client-cert-file = \"c\""),
            ("ca-cert-file", ""),
        ];
        for (value, message) in &bad {
            for (table, ctx) in clients {
                for (setting, needs) in settings {
                    assert_refused(
                        table,
                        &format!("{setting} = \"{value}\"\n{needs}"),
                        &format!("{ctx}: {setting}: {message}"),
                    );
                }
            }
            assert_refused(
                "logs.shippers.journal.source",
                &format!("cursor-file = \"{value}\""),
                &format!("shipper journal source: cursor-file: {message}"),
            );
            assert_refused(
                "metrics.forwarders.local",
                &format!("resource-attributes = {{ \"host.name\" = \"{value}\" }}"),
                &format!("forwarder local: resource-attributes \"host.name\": {message}"),
            );
            for (table, ctx) in WITH_STATIC_LABELS {
                assert_refused(
                    table,
                    &format!("static-labels = {{ host = \"{value}\" }}"),
                    &format!("{ctx}: static-labels \"host\": {message}"),
                );
            }
        }
    }

    /// The tables of `LEAST` that take static labels, with what an error
    /// calls them.
    const WITH_STATIC_LABELS: [(&str, &str); 4] = [
        ("metrics.collectors.system", "collector system"),
        ("metrics.collectors.haproxy", "collector haproxy"),
        ("metrics.collectors.self", "collector self"),
        ("logs.shippers.journal.source", "shipper journal source"),
    ];

    fn static_labels<'a>(
        config: &'a Config,
        table: &str,
    ) -> &'a std::collections::BTreeMap<String, String> {
        match table.strip_prefix("metrics.collectors.") {
            Some(name) => match &config.metrics.collectors[name] {
                CollectorConfig::Unix(c) => &c.static_labels,
                CollectorConfig::Prometheus(c) => &c.static_labels,
                CollectorConfig::Internal(c) => &c.static_labels,
            },
            None => {
                let LogSourceConfig::Journald(c) = &config.logs.shippers["journal"].source;
                &c.static_labels
            }
        }
    }

    #[test]
    fn replaces_the_placeholders_in_the_values_of_static_labels() {
        for (table, _) in WITH_STATIC_LABELS {
            let text = with(
                table,
                "static-labels = { host = \"${instance.name}\", job = \"on ${instance.name}\" }",
            );
            let journald = "type = \"journald\"\n";
            let text = text.replacen(journald, &format!("{journald}cursor-file = \"/c\"\n"), 1);
            let config = Config::parse(&text).unwrap();
            assert_eq!(
                static_labels(&config, table)["host"],
                "${instance.name}",
                "[{table}] as config-check reads it"
            );
            let config = config.resolve().unwrap();
            let labels = static_labels(&config, table);
            assert_eq!(labels["host"], "myhost", "[{table}] as run reads it");
            assert_eq!(labels["job"], "on myhost", "[{table}] as run reads it");
        }
    }

    /// `config-check` runs in a shell, which lacks the variables of the
    /// service.
    #[test]
    fn leaves_the_variables_of_the_environment_to_a_run() {
        let text = with(
            "metrics.forwarders.local",
            "bearer-token = \"${env:FERROMETER_TEST_UNSET} ${version}\"",
        );
        let config = Config::parse(&text).unwrap();
        let ForwarderConfig::Otlphttp(local) = &config.metrics.forwarders["local"];
        assert_eq!(
            local.auth.bearer_token.as_deref(),
            Some("${env:FERROMETER_TEST_UNSET} ${version}")
        );
        let err = config.resolve().unwrap_err().to_string();
        assert_eq!(
            err,
            "config error: forwarder local: bearer-token: ${env:FERROMETER_TEST_UNSET} \
             referenced but environment variable 'FERROMETER_TEST_UNSET' is not set"
        );
    }

    /// Each URL of `LEAST`, with what an error calls it.
    const URLS: [(&str, &str); 3] = [
        (
            "url = \"http://127.0.0.1:8405/metrics\"",
            "collector haproxy: url",
        ),
        (
            "endpoint = \"http://127.0.0.1:4318\"",
            "forwarder local: endpoint",
        ),
        (
            "endpoint = \"http://127.0.0.1:3100\"",
            "shipper journal sink: endpoint",
        ),
    ];

    /// What `config-check` says of `LEAST` with `url` in place of the one
    /// that `line` sets.
    fn check_with_url(line: &str, url: &str) -> Result<Config> {
        assert_eq!(LEAST.matches(line).count(), 1, "{line}");
        let (setting, _) = line.split_once(" = ").unwrap();
        Config::parse(&LEAST.replacen(line, &format!("{setting} = '{url}'"), 1))
    }

    #[cfg(any(
        feature = "collector-prometheus",
        feature = "forwarder-otlphttp",
        feature = "log-sink-loki"
    ))]
    #[test]
    fn refuses_a_url_that_no_request_can_go_to_without_printing_it() {
        let scheme = "it doesn't begin with http:// or https://";
        for (line, what) in URLS {
            for (url, reason) in [
                ("metrics.example.com:4318", scheme),
                ("127.0.0.1:4318", scheme),
                ("not a url", scheme),
                ("/metrics", scheme),
                ("ftp://user:secret@127.0.0.1", scheme),
                ("user:secret@metrics.example.com", scheme),
                ("http://", "empty host"),
                ("http://:4318", "empty host"),
                ("http://user:secret@127.0.0.1:port", "invalid port number"),
                ("http://${instance.name}:4318", "a host can't have a '{'"),
                ("http://a}:4318", "a host can't have a '}'"),
                ("http://a\":4318", "a host can't have a '\"'"),
                ("http://a`:4318", "a host can't have a '`'"),
            ] {
                let err = check_with_url(line, url).err().map(|err| err.to_string());
                let expected = format!(
                    "config error: {what} isn't an http or https URL with a host: {reason}"
                );
                assert_eq!(err, Some(expected), "{what} = '{url}'");
            }
        }
        for (line, what) in &URLS[1..] {
            assert!(
                check_with_url(line, "http://127.0.0.1:4318 ").is_err(),
                "{what} takes a space before the path that is added to it"
            );
        }
    }

    #[test]
    fn refuses_an_empty_url() {
        for (line, what) in URLS {
            let err = check_with_url(line, "").err().map(|err| err.to_string());
            let expected = format!("config error: {what} must not be empty");
            assert_eq!(err, Some(expected));
        }
    }

    #[test]
    fn takes_a_url_that_a_request_can_go_to() {
        for (line, what) in URLS {
            for url in [
                "http://metrics.example.com",
                "https://user:secret@metrics.example.com:8428/a/?extra_label=b%3Dc",
                "HTTP://[::1]:4318//",
                "http://my_host/${version}?q={a}",
            ] {
                if let Err(err) = check_with_url(line, url) {
                    panic!("{what} = '{url}': {err}");
                }
            }
        }
    }

    #[test]
    fn refuses_a_batch_of_no_entries_and_takes_the_zeros_with_a_meaning() {
        let source = "logs.shippers.journal.source";
        assert_refused(
            source,
            "batch-size = 0",
            "shipper journal source: batch-size must be greater than 0",
        );
        for settings in [
            "batch-size = 1",
            "batch-max-bytes = 0",
            "batch-wait = \"0s\"",
        ] {
            assert_taken(source, settings);
        }
    }

    /// `LEAST` with a second shipper, `copy`, and the settings of the source
    /// of each.
    fn with_two_shippers(journal: &str, copy: &str) -> String {
        let text = with("logs.shippers.journal.source", journal);
        format!(
            "{text}\n[logs.shippers.copy.source]\ntype = \"journald\"\n{copy}\n\
             [logs.shippers.copy.sink]\ntype = \"loki\"\nendpoint = \"http://127.0.0.1:3101\"\n"
        )
    }

    #[test]
    fn refuses_two_shippers_with_one_cursor_file() {
        let refused = |path: &str| {
            Some(format!(
                "config error: shippers copy and journal have the same cursor-file, {path}: each \
                 needs one of its own"
            ))
        };
        let default = "${env:STATE_DIRECTORY}/journal.cursor";
        let written_out = format!("cursor-file = \"{default}\"");
        for (journal, copy, path) in [
            ("", "", default),
            ("", written_out.as_str(), default),
            (
                "cursor-file = \"/c/a.cursor\"",
                "cursor-file = \"/c/a.cursor\"",
                "/c/a.cursor",
            ),
        ] {
            let err = Config::parse(&with_two_shippers(journal, copy)).err();
            assert_eq!(
                err.map(|err| err.to_string()),
                refused(path),
                "cursor files of `{journal}` and `{copy}`"
            );
        }

        let text = with_two_shippers(
            "cursor-file = \"/c/${instance.name}\"",
            "cursor-file = \"/c/myhost\"",
        );
        let config = Config::parse(&text).unwrap();
        assert_eq!(
            config.resolve().err().map(|err| err.to_string()),
            refused("/c/myhost"),
            "once the placeholders are replaced"
        );
    }

    #[test]
    fn takes_two_shippers_with_a_cursor_file_each() {
        let own = "cursor-file = \"${env:STATE_DIRECTORY}/copy.cursor\"";
        Config::parse(&with_two_shippers("", own)).unwrap();
        let text = with_two_shippers(
            "cursor-file = \"/c/${instance.name}\"",
            "cursor-file = \"/c/${version}\"",
        );
        Config::parse(&text).unwrap().resolve().unwrap();
    }

    #[test]
    fn refuses_a_label_name_that_loki_does_not_take() {
        let source = "logs.shippers.journal.source";
        for setting in ["labels", "static-labels"] {
            for name in ["", "9a", "a.b", "a-b", "a b", "a:b", "é"] {
                assert_refused(
                    source,
                    &format!("{setting} = {{ \"{name}\" = \"PRIORITY\" }}"),
                    &format!(
                        "shipper journal source: {setting}: Loki takes no label named '{name}': a \
                         name must have only ASCII letters, digits and _, and not begin with a \
                         digit"
                    ),
                );
            }
            for name in ["a", "_a", "__a__", "Unit9"] {
                assert_taken(source, &format!("{setting} = {{ {name} = \"PRIORITY\" }}"));
            }
            assert_taken(source, &format!("{setting} = {{}}"));
        }
    }

    #[test]
    fn refuses_a_name_of_metadata_that_loki_does_not_take() {
        let source = "logs.shippers.journal.source";
        for name in ["", " ", "_", "__", "...", "-", ":", "é", "٣"] {
            assert_refused(
                source,
                &format!("metadata = {{ \"{name}\" = \"PRIORITY\" }}"),
                &format!(
                    "shipper journal source: metadata: Loki takes no structured metadata named \
                     '{name}': a name must have an ASCII letter or digit"
                ),
            );
        }
        assert_refused(
            source,
            "metadata = { a = \"PRIORITY\", \"\" = \"_PID\" }",
            "shipper journal source: metadata: Loki takes no structured metadata named '': a name \
             must have an ASCII letter or digit",
        );
        let long = "n".repeat(2000);
        for name in [
            "a",
            "9",
            "_a",
            "é9",
            "a.b",
            "a b",
            "a\\u0001b",
            "unit",
            "instance",
            &long,
        ] {
            assert_taken(
                source,
                &format!("metadata = {{ \"{name}\" = \"PRIORITY\" }}"),
            );
        }
        assert_taken(source, "metadata = {}");
    }

    #[test]
    fn refuses_a_max_runtime_that_ends_a_scrape_before_its_timeout() {
        let table = "metrics.collectors.haproxy";
        let refused = |settings, max_runtime, scrape_timeout| {
            assert_refused(
                table,
                settings,
                &format!(
                    "collector haproxy: max-runtime, {max_runtime}, must be longer than \
                     scrape-timeout, {scrape_timeout}"
                ),
            );
        };
        refused(
            "scrape-timeout = \"30s\"\nmax-runtime = \"20s\"",
            "20s",
            "30s",
        );
        refused("scrape-timeout = \"5s\"\nmax-runtime = \"5s\"", "5s", "5s");
        refused("max-runtime = \"5s\"", "5s", "10s");
        refused("max-runtime = \"0s\"", "0s", "10s");
        refused("scrape-timeout = \"1m\"", "15s", "1m");
        assert_taken(table, "scrape-timeout = \"1m\"\nmax-runtime = \"61s\"");
    }

    /// The packages install it as the default config. It leaves out the
    /// forwarder, which is for the operator to fill in.
    #[test]
    fn takes_the_example_once_it_has_a_forwarder() {
        let example = include_str!("../examples/config.toml");
        let err = Config::parse(example).unwrap_err().to_string();
        assert_eq!(
            err,
            "config error: at least one forwarder must be configured"
        );
        let forwarder = "[metrics.forwarders.local]\ntype = \"otlphttp\"\n\
                         endpoint = \"http://127.0.0.1:4318\"\n";
        Config::parse(&format!("{example}\n{forwarder}")).unwrap();
    }
}
