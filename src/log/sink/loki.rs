use std::collections::BTreeMap;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use prost::Message as _;

use crate::auth;
use crate::config::LokiSinkConfig;
use crate::error::{Error, Result, with_sources};
use crate::http;
use crate::log::sink::Sink;
use crate::log::source::LogEntry;
use crate::tls;

/// Push sink for Grafana Loki using the native protobuf body + snappy
/// block compression. Source-agnostic: ships whatever labels and metadata
/// the source populated on each LogEntry, with no knowledge of where those
/// fields originated.
pub struct LokiSink {
    name: String,
    client: reqwest::Client,
    endpoint: String,
    /// `endpoint` as the log has it.
    log_endpoint: String,
    auth_header: Option<String>,
}

// --- Protobuf message definitions -------------------------------------------
//
// Hand-written Rust types mirroring grafana/loki/pkg/push/push.proto. Only
// the fields ferrometer actually emits are declared here.

#[derive(Clone, PartialEq, prost::Message)]
struct PushRequest {
    #[prost(message, repeated, tag = "1")]
    streams: Vec<StreamAdapter>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct StreamAdapter {
    /// Prometheus-format label set, e.g. `{job="ferrometer",unit="foo.service"}`.
    #[prost(string, tag = "1")]
    labels: String,
    #[prost(message, repeated, tag = "2")]
    entries: Vec<EntryAdapter>,
    /// Deprecated field; Loki ignores it but it's part of the wire schema.
    #[prost(uint64, tag = "3")]
    hash: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct EntryAdapter {
    #[prost(message, optional, tag = "1")]
    timestamp: Option<prost_types::Timestamp>,
    #[prost(string, tag = "2")]
    line: String,
    #[prost(message, repeated, tag = "3")]
    structured_metadata: Vec<LabelPairAdapter>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct LabelPairAdapter {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    value: String,
}

// ---------------------------------------------------------------------------

impl LokiSink {
    pub async fn new(name: &str, config: &LokiSinkConfig) -> Result<Self> {
        let auth_header =
            auth::resolve_header(&format!("shipper {name} sink"), &config.auth).await?;

        let endpoint = normalize_endpoint(&config.endpoint);

        let builder = tls::configure(http::client_builder(), &config.tls).await?;
        let client = builder
            .timeout(*config.timeout)
            // A redirect can turn the request into a GET without its body.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                let e = with_sources(&e);
                Error::Sink(format!("failed to create HTTP client: {e}"))
            })?;

        Ok(Self {
            name: name.to_string(),
            client,
            log_endpoint: http::url_for_log(&endpoint),
            endpoint,
            auth_header,
        })
    }

    fn build_body(&self, entries: &[LogEntry]) -> Result<Vec<u8>> {
        // Group entries by stream label set.
        let mut by_stream: BTreeMap<BTreeMap<String, String>, Vec<EntryAdapter>> = BTreeMap::new();
        for entry in entries {
            let duration = entry
                .timestamp
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let timestamp = prost_types::Timestamp {
                seconds: duration.as_secs() as i64,
                nanos: duration.subsec_nanos() as i32,
            };
            let structured_metadata: Vec<LabelPairAdapter> = entry
                .metadata
                .iter()
                .map(|(name, value)| LabelPairAdapter {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect();
            by_stream
                .entry(entry.labels.clone())
                .or_default()
                .push(EntryAdapter {
                    timestamp: Some(timestamp),
                    line: entry.message.clone(),
                    structured_metadata,
                });
        }

        let streams: Vec<StreamAdapter> = by_stream
            .into_iter()
            .map(|(labels, entries)| StreamAdapter {
                labels: format_label_string(&labels),
                entries,
                hash: 0,
            })
            .collect();

        let request = PushRequest { streams };
        let proto_bytes = request.encode_to_vec();

        let compressed = snap::raw::Encoder::new()
            .compress_vec(&proto_bytes)
            .map_err(|e| Error::Sink(format!("snappy compress: {e}")))?;

        Ok(compressed)
    }
}

/// Format a label set as a Prometheus-style string: `{k1="v1",k2="v2"}`.
/// Values are escaped per Prometheus rules (backslash, quote, newline).
fn format_label_string(labels: &BTreeMap<String, String>) -> String {
    let mut s = String::with_capacity(32 + labels.len() * 16);
    s.push('{');
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(k);
        s.push_str("=\"");
        for c in v.chars() {
            match c {
                '\\' => s.push_str("\\\\"),
                '"' => s.push_str("\\\""),
                '\n' => s.push_str("\\n"),
                _ => s.push(c),
            }
        }
        s.push('"');
    }
    s.push('}');
    s
}

#[async_trait]
impl Sink for LokiSink {
    async fn send(&self, entries: &[LogEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        let body = self.build_body(entries)?;
        tracing::debug!(
            sink = self.name,
            endpoint = self.log_endpoint,
            entries = entries.len(),
            body_bytes = body.len(),
            "loki: POST"
        );

        let mut req = self
            .client
            .post(&self.endpoint)
            .header("Content-Type", "application/x-protobuf")
            .header("Content-Encoding", "snappy")
            .body(body);
        if let Some(auth) = &self.auth_header {
            req = req.header("Authorization", auth);
        }

        let resp = req.send().await.map_err(|e| {
            let error = with_sources(&e.without_url());
            Error::Sink(format!("POST {}: {error}", self.log_endpoint))
        })?;
        let status = resp.status();
        if status.is_success() {
            tracing::debug!(
                sink = self.name,
                entries = entries.len(),
                "shipped log batch"
            );
            Ok(())
        } else {
            let answer = http::ErrorAnswer::read(resp).await;
            let msg = answer.to_string();
            if is_payload_too_large(status, &answer.body) {
                Err(Error::SinkPayloadTooLarge(msg))
            } else if status == reqwest::StatusCode::BAD_REQUEST {
                // Loki validates per entry: valid entries are ingested,
                // invalid ones dropped, and the first validation error is
                // returned as 400. Permanent — see Error::SinkRejected.
                Err(Error::SinkRejected(msg))
            } else {
                Err(Error::Sink(msg))
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Whether an error response means the request body itself is over a size
/// limit, so that retrying it verbatim can never succeed. HTTP 413 is the
/// canonical signal (proxies, and Loki's own HTTP server limit); Loki also
/// surfaces its internal gRPC limit as HTTP 500 with a body like
/// `rpc error: code = ResourceExhausted desc = grpc: received message
/// larger than max (N vs. 4194304)`, so a 5xx counts if its body says so. A
/// 400 never does: Loki has taken the valid entries of that request.
fn is_payload_too_large(status: reqwest::StatusCode, body: &str) -> bool {
    if status == reqwest::StatusCode::PAYLOAD_TOO_LARGE {
        return true;
    }
    if !status.is_server_error() {
        return false;
    }
    let body = body.to_ascii_lowercase();
    [
        "larger than max",
        "too large",
        "too big",
        "exceeds the maximum",
    ]
    .iter()
    .any(|needle| body.contains(needle))
}

fn normalize_endpoint(raw: &str) -> String {
    let trimmed = raw.trim_end_matches('/').to_string();
    if trimmed.ends_with("/loki/api/v1/push") {
        trimmed
    } else {
        format!("{trimmed}/loki/api/v1/push")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal_log::logged_by;
    use crate::stand_in;
    use reqwest::StatusCode;

    async fn sink(endpoint: &str, settings: &str) -> LokiSink {
        let config = format!("endpoint = \"{endpoint}\"\n{settings}");
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        LokiSink::new("journal", &toml::from_str(&config).unwrap())
            .await
            .unwrap()
    }

    fn entry() -> LogEntry {
        LogEntry {
            timestamp: UNIX_EPOCH,
            labels: BTreeMap::from([("unit".to_string(), "demo.service".to_string())]),
            metadata: BTreeMap::new(),
            message: "hello".to_string(),
        }
    }

    #[test]
    fn payload_too_large_classification() {
        assert!(is_payload_too_large(StatusCode::PAYLOAD_TOO_LARGE, ""));
        assert!(is_payload_too_large(
            StatusCode::INTERNAL_SERVER_ERROR,
            "rpc error: code = ResourceExhausted desc = grpc: received message larger than max (5242880 vs. 4194304)"
        ));
        assert!(is_payload_too_large(
            StatusCode::BAD_GATEWAY,
            "<html>413 Request Entity Too Large</html>"
        ));
        assert!(!is_payload_too_large(
            StatusCode::INTERNAL_SERVER_ERROR,
            "rpc error: code = Unavailable desc = connection refused"
        ));
        assert!(!is_payload_too_large(
            StatusCode::TOO_MANY_REQUESTS,
            "Ingestion rate limit exceeded"
        ));
        assert!(!is_payload_too_large(
            StatusCode::BAD_REQUEST,
            "entry too far behind"
        ));
        assert!(!is_payload_too_large(
            StatusCode::BAD_REQUEST,
            "stream '{unit=\"demo.service\"}' has structured metadata too large"
        ));
    }

    /// A client that follows a 302 sends a GET, which gets a 200 here.
    #[tokio::test]
    async fn fails_when_loki_redirects() {
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            requests += 1;
            request.body();
            match requests {
                1 => request.answer("302 Found", "Location: /elsewhere\r\n", ""),
                _ => request.answer("200 OK", "", ""),
            }
        });
        let result = sink(&endpoint, "").await.send(&[entry()]).await;
        let error = result.expect_err("a redirected push counts as delivered");
        let expected = format!("HTTP 302 Found (Location: {endpoint}/elsewhere)");
        assert!(
            matches!(&error, Error::Sink(text) if *text == expected),
            "{error}"
        );
    }

    /// What the sink makes of an answer with `status` and `body`.
    async fn error_of(status: &'static str, body: String) -> Error {
        let endpoint = stand_in::serve(move |mut request| {
            request.body();
            request.answer(status, "", &body);
        });
        let result = sink(&endpoint, "").await.send(&[entry()]).await;
        result.unwrap_err()
    }

    /// The error in the log has to say why entries are split and dropped.
    #[tokio::test]
    async fn takes_no_words_past_the_start_of_a_page_for_a_limit_of_size() {
        let page = format!(
            "<html>\n<!-- {} -->\n/* the logo is too big on a phone */\n</html>\n",
            "-".repeat(800)
        );
        let error = error_of("503 Service Unavailable", page).await;
        assert!(matches!(error, Error::Sink(_)), "{error:?}");
    }

    #[tokio::test]
    async fn finds_a_limit_of_size_across_the_end_of_a_line() {
        let body = "grpc: received message larger\nthan max (5242880 vs. 4194304)\n";
        let error = error_of("500 Internal Server Error", body.into()).await;
        assert!(matches!(error, Error::SinkPayloadTooLarge(_)), "{error:?}");
    }

    #[tokio::test]
    async fn takes_a_400_for_invalid_entries_whatever_it_says() {
        let body = "entry for stream '{}' has structured metadata too large\n";
        let error = error_of("400 Bad Request", body.into()).await;
        assert!(matches!(error, Error::SinkRejected(_)), "{error:?}");
    }

    /// Loki gives no answer to the first of two pushes.
    #[test]
    fn logs_the_endpoint_without_its_credentials() {
        let mut requests = 0;
        let endpoint = stand_in::serve(move |mut request| {
            request.body();
            requests += 1;
            if requests == 2 {
                request.answer("204 No Content", "", "");
            }
        });
        let written = endpoint.replace("http://", "http://shipper:hunter2@") + "?token=s3cr3t";
        let log = logged_by(async {
            let sink = sink(&written, "").await;
            let error = sink.send(&[entry()]).await.unwrap_err();
            tracing::warn!(error = %error, "log ship failed");
            sink.send(&[entry()]).await.unwrap();
        });

        for logged in [
            format!("loki: POST sink=\"journal\" endpoint=\"{endpoint}/\""),
            format!(
                "log ship failed error=log sink error: POST {endpoint}/: error sending request"
            ),
        ] {
            assert!(log.contains(&logged), "no `{logged}` in:\n{log}");
        }
        stand_in::assert_has_no_credentials(&log);
    }
}
