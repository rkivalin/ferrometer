//! What the HTTP clients of the scraper, the forwarder and the Loki sink
//! have in common.

use std::time::Duration;

/// How long a client keeps an idle connection. It is shorter than the time
/// after which a server closes one, 60 seconds for VictoriaMetrics: a
/// request on a connection that the server is closing fails.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// The builder that every client starts from.
pub fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder().pool_idle_timeout(IDLE_TIMEOUT)
}

/// `url`, a setting, as the log has it: without its user information, its
/// query and its fragment, as these can hold credentials. What isn't a URL
/// of `http` or `https` is left out as a whole.
pub fn url_for_log(url: &str) -> String {
    let url = reqwest::Url::parse(url).ok();
    let Some(mut url) = url.filter(|url| matches!(url.scheme(), "http" | "https")) else {
        return "(not an HTTP URL)".to_string();
    };
    // It has a host, so it takes both.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.into()
}

/// An answer other than 2xx. It is displayed on one line, which ferrometer's
/// log keeps as one entry.
#[cfg(any(
    feature = "forwarder-otlphttp",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
pub struct ErrorAnswer {
    pub status: reqwest::StatusCode,
    /// Where a redirect leads, as `url_for_log` gives it, up to 300
    /// characters.
    pub location: Option<String>,
    /// The first 300 characters of the body, with each run of white space
    /// as one space.
    pub body: String,
}

#[cfg(any(
    feature = "forwarder-otlphttp",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
impl ErrorAnswer {
    /// Reads no more than the start of the body of `response`.
    pub async fn read(mut response: reqwest::Response) -> Self {
        const MAX_BYTES: usize = 4096;
        let mut bytes = Vec::new();
        while bytes.len() < MAX_BYTES
            && let Ok(Some(chunk)) = response.chunk().await
        {
            bytes.extend_from_slice(&chunk);
        }
        bytes.truncate(MAX_BYTES);
        let text = String::from_utf8_lossy(&bytes);
        let body = text.split_whitespace().collect::<Vec<_>>().join(" ");
        Self {
            status: response.status(),
            location: location(&response).map(cut),
            body: cut(body),
        }
    }
}

#[cfg(any(
    feature = "forwarder-otlphttp",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
fn location(response: &reqwest::Response) -> Option<String> {
    if !response.status().is_redirection() {
        return None;
    }
    let location = response.headers().get(reqwest::header::LOCATION)?;
    let location = String::from_utf8_lossy(location.as_bytes());
    let url = response.url().join(&location).ok()?;
    Some(url_for_log(url.as_str()))
}

/// The first 300 characters of `text`, with an ellipsis if there are more.
#[cfg(any(
    feature = "forwarder-otlphttp",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
fn cut(mut text: String) -> String {
    if let Some((end, _)) = text.char_indices().nth(300) {
        text.truncate(end);
        text.push('…');
    }
    text
}

#[cfg(any(
    feature = "forwarder-otlphttp",
    all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
))]
impl std::fmt::Display for ErrorAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "HTTP {}", self.status)?;
        if let Some(location) = &self.location {
            write!(f, " (Location: {location})")?;
        }
        if !self.body.is_empty() {
            write!(f, ": {}", self.body)?;
        }
        Ok(())
    }
}

#[cfg(all(
    test,
    any(
        feature = "forwarder-otlphttp",
        all(feature = "log-source-journald-systemd", feature = "log-sink-loki")
    )
))]
mod tests {
    use super::*;
    use crate::stand_in::{self, Request};

    #[test]
    fn leaves_out_of_the_log_what_can_hold_credentials() {
        for (url, logged) in [
            (
                "http://127.0.0.1:9100/metrics",
                "http://127.0.0.1:9100/metrics",
            ),
            (
                "https://scraper:hunter2@example.com/metrics?token=s3cr3t#s3cr3t",
                "https://example.com/metrics",
            ),
            ("http://hunter2@example.com", "http://example.com/"),
            ("", "(not an HTTP URL)"),
            ("example.com/metrics?token=s3cr3t", "(not an HTTP URL)"),
            ("scraper:hunter2@example.com/metrics", "(not an HTTP URL)"),
            ("http://scraper:hunt#er2@example.com/", "(not an HTTP URL)"),
        ] {
            assert_eq!(url_for_log(url), logged, "{url}");
        }
    }

    /// What an error displays that `answer` gives.
    async fn error(answer: impl FnMut(Request) + Send + 'static) -> String {
        let url = stand_in::serve(answer);
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let client = client_builder().redirect(reqwest::redirect::Policy::none());
        let client = client.build().unwrap();
        let response = client.get(url).send().await.unwrap();
        let answer = tokio::time::timeout(Duration::from_secs(10), ErrorAnswer::read(response));
        let answer = answer.await.expect("it waits for the whole body");
        answer.to_string()
    }

    #[tokio::test]
    async fn gives_the_status_and_the_start_of_the_body_on_one_line() {
        let long = "é".repeat(1000);
        let cut = format!("HTTP 502 Bad Gateway: {}…", "é".repeat(300));
        for (body, expected) in [
            (
                "rpc error: code = Unavailable\n",
                "HTTP 502 Bad Gateway: rpc error: code = Unavailable",
            ),
            (
                "<html>\r\n<title>502</title>\n\n<body>\n</body>\n</html>\n",
                "HTTP 502 Bad Gateway: <html> <title>502</title> <body> </body> </html>",
            ),
            (&long, &cut),
            ("", "HTTP 502 Bad Gateway"),
            ("\n", "HTTP 502 Bad Gateway"),
        ] {
            let body = body.to_string();
            let error = error(move |mut request| request.answer("502 Bad Gateway", "", &body));
            assert_eq!(error.await, expected);
        }
    }

    #[tokio::test]
    async fn gives_the_url_that_a_redirect_leads_to() {
        let long = format!("https://example.com/{}", "x".repeat(1000));
        let cut = format!(
            "HTTP 308 Permanent Redirect (Location: {}…): moved",
            &long[..300]
        );
        let redirect = "308 Permanent Redirect";
        for (status, location, expected) in [
            (
                redirect,
                "https://pusher:hunter2@example.com/push?token=s3cr3t",
                "HTTP 308 Permanent Redirect (Location: https://example.com/push): moved",
            ),
            (
                redirect,
                "//example.com/\té",
                "HTTP 308 Permanent Redirect (Location: http://example.com/%C3%A9): moved",
            ),
            (redirect, &long, &cut),
            (redirect, "http://[", "HTTP 308 Permanent Redirect: moved"),
            ("201 Created", "/push", "HTTP 201 Created: moved"),
        ] {
            let headers = format!("Location: {location}\r\n");
            let error = error(move |mut request| request.answer(status, &headers, "moved"));
            assert_eq!(error.await, expected);
        }
    }

    /// The rest of the body never comes.
    #[tokio::test]
    async fn reads_no_more_than_the_start_of_the_body_of_an_error() {
        let mut unfinished = Vec::new();
        let error = error(move |mut request| {
            let start = "x".repeat(10_000);
            request.write(&format!(
                "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 1000000\r\n\r\n{start}"
            ));
            unfinished.push(request);
        });
        let expected = format!("HTTP 502 Bad Gateway: {}…", "x".repeat(300));
        assert_eq!(error.await, expected);
    }
}
