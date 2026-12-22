use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "ferrometer",
    version = crate::VERSION,
    about = "Sends the metrics of a Linux host and of Prometheus endpoints over OTLP/HTTP, and \
             the host's journal to Loki"
)]
pub struct Cli {
    /// The configuration file
    #[arg(
        short,
        long,
        global = true,
        value_name = "FILE",
        default_value = "/etc/ferrometer/config.toml"
    )]
    pub config: PathBuf,

    /// Log more: -v logs ferrometer's events at debug, -vv at trace, -vvv every event.
    /// RUST_LOG takes its place
    #[arg(short, long, global = true, action = clap::ArgAction::Count)]
    pub verbose: u8,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Collect and send the metrics and the logs until SIGTERM or SIGINT
    Run,

    /// Check the configuration and print what it has, without replacing its placeholders
    ConfigCheck,
}

#[cfg(test)]
mod tests {
    use clap::error::ErrorKind;

    use super::*;

    #[test]
    fn version_flags_print_the_version() {
        for flag in ["--version", "-V"] {
            let Err(error) = Cli::try_parse_from(["ferrometer", flag]) else {
                panic!("{flag} parsed as a command");
            };
            assert_eq!(error.kind(), ErrorKind::DisplayVersion);
            assert_eq!(
                error.to_string(),
                format!("ferrometer {}\n", crate::VERSION)
            );
        }
    }

    #[test]
    fn config_check_has_no_other_name() {
        let parse = |name| Cli::try_parse_from(["ferrometer", name, "--config", "other.toml"]);
        let cli = parse("config-check").unwrap_or_else(|error| panic!("{error}"));
        assert!(matches!(cli.command, Command::ConfigCheck));
        assert_eq!(cli.config, PathBuf::from("other.toml"));

        let Err(error) = parse("validate") else {
            panic!("`ferrometer validate` is a command");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidSubcommand);
    }
}
