#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("config error: {0}")]
    Config(String),

    #[cfg(any(feature = "collector-unix", feature = "collector-prometheus"))]
    #[error("collector error: {0}")]
    Collector(String),

    #[cfg(feature = "forwarder-otlphttp")]
    #[error("forwarder error: {0}")]
    Forwarder(String),

    #[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
    #[error("log source error: {0}")]
    Source(String),

    #[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
    #[error("log sink error: {0}")]
    Sink(String),

    /// The sink rejected the request because the payload is too large (HTTP
    /// 413, or a 5xx whose body reports a message-size limit). Retrying the
    /// same payload verbatim can never succeed; the shipper splits instead.
    #[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
    #[error("log sink rejected payload as too large: {0}")]
    SinkPayloadTooLarge(String),

    /// The sink rejected (part of) the request as invalid — HTTP 400. For
    /// Loki this is a per-entry validation failure (timestamp too old/new,
    /// line too long, bad labels, …): the valid entries *were* ingested and
    /// the offending ones dropped server-side, so retrying cannot succeed.
    /// The shipper logs the rejection and acks.
    #[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
    #[error("log sink rejected payload: {0}")]
    SinkRejected(String),

    #[cfg(any(
        feature = "forwarder-otlphttp",
        feature = "collector-prometheus",
        all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
    ))]
    #[error("failed to read {path}: {source}")]
    FileRead {
        path: std::path::PathBuf,
        source: std::io::Error,
    },

    #[cfg(all(feature = "log-source-journald-systemd", feature = "log-sink-loki"))]
    #[error("failed to write {path}: {source}")]
    FileWrite {
        path: std::path::PathBuf,
        source: std::io::Error,
    },

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// The text of `error` with the texts of its sources after it, from the
/// outermost to the first cause. A text that another one contains is left
/// out.
#[cfg(any(
    feature = "forwarder-otlphttp",
    feature = "collector-prometheus",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
pub fn with_sources(error: &dyn std::error::Error) -> String {
    let mut texts: Vec<String> = Vec::new();
    for error in std::iter::successors(Some(error), |error| error.source()) {
        let text = error.to_string();
        if !texts.iter().any(|earlier| earlier.contains(&text)) {
            texts.retain(|earlier| !text.contains(earlier));
            texts.push(text);
        }
    }
    texts.join(": ")
}

#[cfg(all(
    test,
    any(
        feature = "forwarder-otlphttp",
        feature = "collector-prometheus",
        all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
    )
))]
mod tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("{text}")]
    struct Layer {
        text: &'static str,
        source: Option<Box<Layer>>,
    }

    #[test]
    fn gives_each_source_of_an_error_once() {
        for (texts, expected) in [
            (&["refused"][..], "refused"),
            (
                &["sending", "connecting", "refused"],
                "sending: connecting: refused",
            ),
            (&["sending: refused", "refused"], "sending: refused"),
            (&["sending", "sending: refused"], "sending: refused"),
            (&["sending", "refused", "refused"], "sending: refused"),
        ] {
            let error = texts
                .iter()
                .rev()
                .fold(None, |source, text| Some(Box::new(Layer { text, source })));
            assert_eq!(with_sources(&*error.unwrap()), expected, "{texts:?}");
        }
    }
}
