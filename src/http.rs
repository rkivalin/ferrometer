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
