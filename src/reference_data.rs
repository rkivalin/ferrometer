//! What ferrometer's reference describes: its configuration file, its
//! command line, the environment that it reads, the metrics of its
//! collectors, the labels and the structured metadata of a log entry, and
//! the pages of `doc/` that explain them. [`crate::reference`] writes the
//! reference. It describes a build with the default features, which are
//! all of them.

use clap::CommandFactory;
use schemars::Schema;
use schemars::generate::SchemaSettings;
use schemars::transform::RecursiveTransform;
use serde_json::{Value, json};

use crate::cli::Cli;
use crate::collector::families::{self, Family};
use crate::config::{self, Config, DEFAULT_JOURNAL_LABELS, DEFAULT_JOURNAL_METADATA, EntryField};
use crate::reference::{Metric, Part, Reference, Row, Table, Variable};
use crate::signal::MetricType;

/// ferrometer's reference.
pub fn reference() -> Reference {
    let shell = "configuration.md#the-command-line-and-the-environment";
    Reference::new("ferrometer")
        .configuration(configuration())
        .command_line(Cli::command())
        .environment(environment())
        .metrics(metrics())
        .table(log_labels())
        .guide(Part::Configuration, "configuration.md")
        .guide(Part::CommandLine, shell)
        .guide(Part::Environment, shell)
        .guide(Part::Metrics, "metrics.md")
}

/// The JSON Schema of the configuration file, which schemars derives from
/// the types of `config.rs`, as the reference has it.
fn configuration() -> Value {
    let schema = SchemaSettings::draft2020_12()
        .with_transform(RecursiveTransform(tidy))
        .into_generator()
        .into_root_schema_for::<Config>();
    schema.to_value()
}

/// Leaves `null` out of a schema, as TOML has none and a setting that is
/// optional is left out instead, spells the default of a duration or a size
/// as the file does, and joins the lines of each paragraph of a
/// description, which come from a doc comment.
fn tidy(schema: &mut Schema) {
    let Some(schema) = schema.as_object_mut() else {
        return;
    };
    if schema.get("default").is_some_and(Value::is_null) {
        schema.remove("default");
    }
    if let Some(Value::Array(types)) = schema.get_mut("type") {
        types.retain(|kind| kind != "null");
        if let [kind] = types.as_mut_slice() {
            let kind = kind.take();
            schema.insert("type".to_owned(), kind);
        }
    }
    if let Some(Value::Array(choices)) = schema.get_mut("anyOf") {
        choices.retain(|choice| choice != &json!({"type": "null"}));
        if let [choice] = choices.as_mut_slice() {
            let Value::Object(choice) = choice.take() else {
                return;
            };
            schema.remove("anyOf");
            schema.extend(choice);
        }
    }
    let spelled = match (schema.get("$ref"), schema.get("default")) {
        (Some(kind), Some(default)) if kind == "#/$defs/duration" => {
            default["secs"].as_u64().map(config::spelled_duration)
        }
        (Some(kind), Some(default)) if kind == "#/$defs/size" => {
            default.as_u64().map(config::spelled_size)
        }
        _ => None,
    };
    if let Some(spelled) = spelled {
        schema.insert("default".to_owned(), spelled.into());
    }
    if let Some(Value::String(description)) = schema.get_mut("description") {
        let paragraphs: Vec<String> = description
            .split("\n\n")
            .map(|paragraph| paragraph.split('\n').collect::<Vec<_>>().join(" "))
            .collect();
        *description = paragraphs.join("\n\n");
    }
}

/// The variables of the environment that ferrometer reads, itself or
/// through the crates that it uses.
fn environment() -> Vec<Variable> {
    vec![
        Variable::new(
            "RUST_LOG",
            "Which events ferrometer logs, in place of the levels that `--verbose` sets: a \
             level, such as `debug`, or levels for modules, as in \
             `ferrometer=info,ferrometer::collector::prometheus=debug`.",
        ),
        Variable::new(
            "NO_COLOR",
            "Set to anything but an empty string, leaves the colors out of ferrometer's log \
             on a terminal. Anywhere else the log has none anyway.",
        ),
        Variable::new(
            "JOURNAL_STREAM",
            "Set by systemd for a service whose output goes to the journal, to the device and \
             the inode of that stream. When they are those of its standard error, ferrometer \
             writes its log and the error that it exits with for the journal: each line with \
             its priority, such as `<6>`, without the time and the colors.",
        ),
        Variable::new(
            "STATE_DIRECTORY",
            "Set by systemd to `/var/lib/ferrometer` under the unit. The default `cursor-file` \
             of a log shipper is `${env:STATE_DIRECTORY}/journal.cursor`, so `ferrometer run` \
             stops with an error when a shipper takes the default and the variable isn't set.",
        ),
        Variable::new(
            "CREDENTIALS_DIRECTORY",
            "Set by systemd to the directory of the service's credentials when the unit loads \
             any. ferrometer reads it, as any variable, where a setting that takes \
             placeholders names it, as in \
             `password-file = \"${env:CREDENTIALS_DIRECTORY}/metrics-password\"`, which keeps \
             a secret out of the configuration file.",
        ),
        Variable::new(
            "HTTPS_PROXY",
            "The proxy that requests to an `https` URL go through, as in \
             `http://proxy.example.com:3128`. `https_proxy` is read when it isn't set.",
        ),
        Variable::new(
            "HTTP_PROXY",
            "The proxy that requests to an `http` URL go through. `http_proxy` is read when it \
             isn't set.",
        ),
        Variable::new(
            "ALL_PROXY",
            "The proxy for the requests that `HTTPS_PROXY` or `HTTP_PROXY` don't give one. \
             `all_proxy` is read when it isn't set.",
        ),
        Variable::new(
            "NO_PROXY",
            "The hosts that requests reach without a proxy, separated by commas: names, which \
             take their subdomains too, addresses and networks, as in \
             `127.0.0.1,192.0.2.0/24,example.com`, or `*` for all. `no_proxy` is read when it \
             isn't set.",
        ),
        Variable::new(
            "SSL_CERT_FILE",
            "A file of the certificates of the authorities to trust, in PEM, in place of \
             those of the system, for every HTTP client. A `ca-cert-file` adds to them.",
        ),
        Variable::new(
            "SSL_CERT_DIR",
            "Directories of the certificates of the authorities to trust, separated by `:`, \
             in place of those of the system, with `SSL_CERT_FILE` or alone.",
        ),
    ]
}

/// The families of metrics that the collectors report, by sub-collector,
/// then those of the scraper and of ferrometer itself.
fn metrics() -> Vec<Metric> {
    let families = families::groups().into_iter().flat_map(|(_, each)| each);
    families.map(metric).collect()
}

/// The metric of the reference that `family` is.
fn metric(family: &Family) -> Metric {
    let metric = match family.kind {
        MetricType::Counter => Metric::counter(family.name, family.help),
        MetricType::Gauge => Metric::gauge(family.name, family.help),
    };
    metric.labels(family.labels.iter().copied())
}

/// The table of the labels and the structured metadata that a log entry
/// takes to Loki by default.
fn log_labels() -> Table {
    let field = |kind: &str, each: &EntryField| {
        Row::new(each.name)
            .cell("kind", kind)
            .cell("field", each.field)
            .cell("description", each.help)
    };
    let labels = DEFAULT_JOURNAL_LABELS
        .iter()
        .map(|each| field("label", each));
    let instance = Row::new(crate::log::INSTANCE_LABEL)
        .cell("kind", "label")
        .cell(
            "description",
            "The `instance.name` of the configuration, on every entry.",
        );
    let metadata = DEFAULT_JOURNAL_METADATA
        .iter()
        .map(|each| field("structured metadata", each));
    Table::new("log-labels", "Log labels", "Name")
        .description(
            "What a journal entry takes to Loki besides its message and its time, with the \
             defaults of a source: labels, which make streams, and structured metadata, which \
             doesn't. An entry without a field doesn't get its name. A source's `labels` and \
             `metadata` take the place of the defaults, and its `static-labels` add labels of \
             their own.",
        )
        .guide("logs.md#labels")
        .column("kind", "Kind")
        .code_column("field", "Journal field")
        .column("description", "Description")
        .rows(labels.chain([instance]).chain(metadata))
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::fs;
    use std::path::{Path, PathBuf};

    use regex::Regex;

    use super::*;

    fn docs() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("doc")
    }

    fn page(name: &str) -> String {
        let path = docs().join(name);
        fs::read_to_string(&path).unwrap_or_else(|err| panic!("reading doc/{name}: {err}"))
    }

    #[test]
    fn describes_the_code_in_the_reference() {
        let path = docs().join("reference.json");
        let reference = reference().to_json();
        if env::var_os("FERROMETER_UPDATE_REFERENCE").is_some() {
            fs::write(&path, &reference).unwrap();
        }
        let committed = fs::read_to_string(&path).unwrap_or_default();
        assert!(
            committed == reference,
            "doc/reference.json doesn't describe the code: \
             `FERROMETER_UPDATE_REFERENCE=1 cargo test reference` writes it again"
        );
    }

    #[test]
    fn has_a_heading_for_each_setting_and_section_of_the_configuration() {
        reference().assert_configuration_documented(&docs());
    }

    #[test]
    fn names_each_variable_of_the_environment_in_the_documentation() {
        reference().assert_environment_documented(&docs());
    }

    #[test]
    fn has_the_page_and_the_heading_of_each_guide() {
        reference().assert_guides_exist(&docs());
    }

    /// The text of `page` under its heading `heading`, up to the next
    /// heading of the same level or above.
    fn section<'a>(page: &'a str, heading: &str) -> &'a str {
        let level = heading.len() - heading.trim_start_matches('#').len();
        let start = page
            .lines()
            .position(|line| line == heading)
            .unwrap_or_else(|| panic!("doc/metrics.md has no heading {heading}"));
        let lines: Vec<&str> = page.lines().collect();
        let end = lines[start + 1..]
            .iter()
            .position(|line| {
                let text = line.trim_start_matches('#');
                let deep = line.len() - text.len();
                (1..=level).contains(&deep) && text.starts_with(' ')
            })
            .map_or(lines.len(), |end| start + 1 + end);
        let from = lines[..=start].iter().map(|line| line.len() + 1).sum();
        let to: usize = lines[..end].iter().map(|line| line.len() + 1).sum();
        &page[from..to.min(page.len())]
    }

    #[test]
    fn names_each_metric_in_the_section_of_its_collector() {
        let page = page("metrics.md");
        let mut missing = Vec::new();
        for (group, families) in families::groups() {
            let heading = match group {
                "prometheus" => "### Scrape health".to_owned(),
                "internal" => "## ferrometer itself".to_owned(),
                sub_collector => format!("### {sub_collector}"),
            };
            let text = section(&page, &heading);
            for family in families {
                if !text.contains(&format!("`{}`", family.name)) {
                    missing.push(format!("{} under {heading}", family.name));
                }
            }
        }
        assert!(
            missing.is_empty(),
            "doc/metrics.md doesn't name {missing:?} in code"
        );
    }

    /// The paragraphs, list items and lines of tables of `page`, each of
    /// which names a label or a name of metadata beside its field.
    fn blocks(page: &str) -> Vec<String> {
        let mut blocks = Vec::new();
        for paragraph in page.split("\n\n") {
            let items = paragraph.split("\n- ");
            blocks.extend(items.flat_map(|item| {
                if item.starts_with('|') {
                    item.lines().map(str::to_owned).collect()
                } else {
                    vec![item.replace('\n', " ")]
                }
            }));
        }
        blocks
    }

    #[test]
    fn names_each_label_and_metadata_of_a_log_entry_with_its_field() {
        let logs = blocks(&page("logs.md"));
        let configuration = page("configuration.md");
        let defaults = DEFAULT_JOURNAL_LABELS
            .iter()
            .chain(&DEFAULT_JOURNAL_METADATA);
        let mut missing = Vec::new();
        for each in defaults {
            let (name, field) = (format!("`{}`", each.name), format!("`{}`", each.field));
            if !logs
                .iter()
                .any(|block| block.contains(&name) && block.contains(&field))
            {
                missing.push(format!("logs.md: {name} beside {field}"));
            }
            let default = format!("\n{} = \"{}\"\n", each.name, each.field);
            if !configuration.contains(&default) {
                missing.push(format!("configuration.md: {}", default.trim()));
            }
        }
        let instance = format!("`{}`", crate::log::INSTANCE_LABEL);
        if !logs.iter().any(|block| block.contains(&instance)) {
            missing.push(format!("logs.md: {instance}"));
        }
        assert!(
            missing.is_empty(),
            "doc/ doesn't give the defaults of a log entry: {missing:?}"
        );
    }

    /// The errors of `value` by `schema`, a JSON Schema of the keywords that
    /// the configuration's has, each with where it is, into `errors`. `defs`
    /// has the types that a `$ref` names. It fails on a keyword that it
    /// doesn't know, so that a schema that needs more of JSON Schema needs
    /// more of the check.
    fn check(value: &Value, schema: &Value, defs: &Value, at: &str, errors: &mut Vec<String>) {
        let Some(schema) = schema.as_object() else {
            panic!("the schema of {at} isn't an object");
        };
        let fail = |errors: &mut Vec<String>, what: String| errors.push(format!("{at}: {what}"));
        let is = |kind: &str| match kind {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "integer" => value.is_i64() || value.is_u64(),
            "number" => value.is_number(),
            "boolean" => value.is_boolean(),
            _ => panic!("{at} has the type {kind}, which the check doesn't know"),
        };
        if let Some(kind) = schema.get("type") {
            let kinds: Vec<&str> = match kind {
                Value::String(kind) => vec![kind.as_str()],
                Value::Array(kinds) => kinds.iter().filter_map(Value::as_str).collect(),
                _ => panic!("{at} has the type {kind}"),
            };
            if !kinds.into_iter().any(is) {
                return fail(errors, format!("{value} isn't of the type {kind}"));
            }
        }
        let object = value.as_object();
        let text = value.as_str();
        for (keyword, rule) in schema {
            match keyword.as_str() {
                "$schema" | "title" | "description" | "default" | "format" | "$defs" | "type" => {}
                "$ref" => {
                    let name = rule.as_str().and_then(|r| r.strip_prefix("#/$defs/"));
                    let name = name.unwrap_or_else(|| panic!("{at} refers to {rule}"));
                    check(value, &defs[name], defs, at, errors);
                }
                "properties" => {
                    for (key, inner) in rule.as_object().unwrap() {
                        if let Some(each) = object.and_then(|object| object.get(key)) {
                            check(each, inner, defs, &format!("{at}.{key}"), errors);
                        }
                    }
                }
                "additionalProperties" => {
                    let known = schema.get("properties").and_then(Value::as_object);
                    for (key, each) in object.into_iter().flatten() {
                        if known.is_some_and(|known| known.contains_key(key)) {
                            continue;
                        }
                        match rule {
                            Value::Bool(false) => fail(errors, format!("{key} isn't a setting")),
                            Value::Bool(true) => {}
                            _ => check(each, rule, defs, &format!("{at}.{key}"), errors),
                        }
                    }
                }
                "required" => {
                    for key in rule.as_array().unwrap().iter().filter_map(Value::as_str) {
                        if object.is_some_and(|object| !object.contains_key(key)) {
                            fail(errors, format!("{key} is required"));
                        }
                    }
                }
                "minProperties" => {
                    let fewer = |object: &&serde_json::Map<String, Value>| {
                        (object.len() as u64) < rule.as_u64().unwrap()
                    };
                    if object.is_some_and(|object| fewer(&object)) {
                        fail(errors, format!("has fewer than {rule} tables"));
                    }
                }
                "dependentRequired" => {
                    let has = |key: &str| object.is_some_and(|object| object.contains_key(key));
                    for (key, needs) in rule.as_object().unwrap() {
                        for need in needs.as_array().unwrap().iter().filter_map(Value::as_str) {
                            if has(key) && !has(need) {
                                fail(errors, format!("{key} needs {need}"));
                            }
                        }
                    }
                }
                "oneOf" => {
                    let mut each: Vec<Vec<String>> = rule
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|choice| {
                            let mut inner = Vec::new();
                            check(value, choice, defs, at, &mut inner);
                            inner
                        })
                        .collect();
                    match each.iter().filter(|inner| inner.is_empty()).count() {
                        1 => {}
                        0 => {
                            each.sort_by_key(Vec::len);
                            errors.append(&mut each[0]);
                        }
                        matching => fail(errors, format!("matches {matching} of its choices")),
                    }
                }
                "const" => {
                    if value != rule {
                        fail(errors, format!("{value} isn't {rule}"));
                    }
                }
                "enum" => {
                    if !rule.as_array().unwrap().contains(value) {
                        fail(errors, format!("{value} isn't one of {rule}"));
                    }
                }
                "items" => {
                    for (index, each) in value.as_array().into_iter().flatten().enumerate() {
                        check(each, rule, defs, &format!("{at}[{index}]"), errors);
                    }
                }
                "minimum" => {
                    if value.as_f64().is_some_and(|n| n < rule.as_f64().unwrap()) {
                        fail(errors, format!("{value} is less than {rule}"));
                    }
                }
                "minLength" => {
                    let short = |text: &str| (text.chars().count() as u64) < rule.as_u64().unwrap();
                    if text.is_some_and(short) {
                        fail(errors, format!("{value} is shorter than {rule}"));
                    }
                }
                "pattern" => {
                    let pattern = Regex::new(rule.as_str().unwrap()).unwrap();
                    if text.is_some_and(|text| !pattern.is_match(text)) {
                        fail(errors, format!("{value} doesn't match {rule}"));
                    }
                }
                _ => panic!("{at} has {keyword}, which the check doesn't know"),
            }
        }
    }

    /// The errors of the configuration `text` by the schema.
    fn errors(text: &str) -> Vec<String> {
        let value: Value = toml::from_str(text).unwrap();
        let schema = configuration();
        let mut errors = Vec::new();
        check(&value, &schema, &schema["$defs"], "the file", &mut errors);
        errors
    }

    /// `example` with the settings and tables in its comments, written as
    /// `# key = value` and `# [table]`, as settings and tables.
    fn uncommented(example: &str) -> String {
        let lines = example.lines().map(|line| {
            let Some(rest) = line.strip_prefix("# ") else {
                return line.to_owned();
            };
            let table = rest.starts_with('[') && toml::from_str::<toml::Table>(rest).is_ok();
            let setting = !rest.starts_with(' ')
                && toml::from_str::<toml::Table>(rest).is_ok_and(|parsed| parsed.len() == 1);
            if table || setting {
                rest.to_owned()
            } else {
                line.to_owned()
            }
        });
        lines.collect::<Vec<_>>().join("\n")
    }

    fn example() -> String {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/config.toml");
        fs::read_to_string(&path).unwrap()
    }

    #[test]
    fn checks_a_configuration_by_the_schema() {
        let valid = "[instance]\nname = \"web-1\"\n\
            [metrics.collectors.system]\ntype = \"unix\"\ninterval = \"1m\"\n\
            [metrics.forwarders.local]\ntype = \"otlphttp\"\nendpoint = \"http://127.0.0.1\"\n";
        assert_eq!(errors(valid), Vec::<String>::new());
        let cases = [
            ("interval = \"1m\"", "interval = \"0s\""),
            ("interval = \"1m\"", "interval = \"1d\""),
            ("interval = \"1m\"", "intervall = \"1m\""),
            ("type = \"unix\"", "type = \"windows\""),
            ("type = \"unix\"", "type = \"unix\"\ncollectors = [\"gpu\"]"),
            ("name = \"web-1\"", "name = \"\""),
            ("endpoint = \"http://127.0.0.1\"", "endpoint = \"\""),
            (
                "endpoint = \"http://127.0.0.1\"",
                "endpoint = \"http://127.0.0.1\"\nclient-key-file = \"/k\"",
            ),
            ("[metrics.forwarders.local]", "[metrics.forwarders]\n[x]"),
        ];
        for (from, to) in cases {
            let text = valid.replacen(from, to, 1);
            assert!(!errors(&text).is_empty(), "the schema takes {to:?}");
        }
    }

    /// The example leaves out the forwarder, which a configuration needs,
    /// and is valid but for that. With the settings of its comments, it has
    /// one, and is valid.
    #[test]
    fn has_an_example_that_names_only_settings_of_the_schema() {
        let example = example();
        assert_eq!(
            errors(&example),
            ["the file.metrics: forwarders is required"],
            "examples/config.toml"
        );
        let full = uncommented(&example);
        assert_ne!(full, example);
        assert_eq!(
            errors(&full),
            Vec::<String>::new(),
            "examples/config.toml with the settings of its comments"
        );
    }

    #[test]
    fn takes_the_settings_and_the_tables_in_the_comments_of_the_example() {
        let full: Value = toml::from_str(&uncommented(&example())).unwrap();
        for path in [
            "/metrics/collectors/system/static-labels/role",
            "/metrics/collectors/haproxy/scrape-timeout",
            "/metrics/collectors/self/max-runtime",
            "/metrics/forwarders/victoriametrics/compression",
            "/metrics/forwarders/victoriametrics/resource-attributes/service.name",
            "/logs/shippers/journal/backoff-max",
            "/logs/shippers/journal/source/metadata/pid",
            "/logs/shippers/journal/sink/password-file",
        ] {
            assert!(full.pointer(path).is_some(), "{path}");
        }
    }
}
