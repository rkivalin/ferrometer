use base64::Engine;

use crate::config::AuthConfig;
use crate::error::{Error, Result};

/// Build the `Authorization` header value for an HTTP client. Returns `Ok(None)`
/// when no auth is configured. Method exclusivity is already enforced by
/// `AuthConfig::validate()` at config load — this function reads the files,
/// assembles the header, and refuses a value that a request can't carry, with
/// `ctx` in the error for the table that `cfg` is of.
pub async fn resolve_header(ctx: &str, cfg: &AuthConfig) -> Result<Option<String>> {
    if let Some(value) = &cfg.authorization {
        return sendable(ctx, "authorization", value.clone()).map(Some);
    }

    if cfg.bearer_token.is_some() || cfg.bearer_token_file.is_some() {
        let (origin, token) = match (&cfg.bearer_token, &cfg.bearer_token_file) {
            (Some(t), _) => ("bearer-token".to_string(), t.clone()),
            (None, Some(p)) => (
                format!("bearer-token-file {}", p.display()),
                read_trimmed(p).await?,
            ),
            (None, None) => unreachable!("guarded by outer if"),
        };
        return sendable(ctx, &origin, format!("Bearer {token}")).map(Some);
    }

    if let Some(username) = &cfg.username {
        let password = match (&cfg.password, &cfg.password_file) {
            (Some(p), _) => p.clone(),
            (None, Some(path)) => read_trimmed(path).await?,
            (None, None) => unreachable!("AuthConfig::validate guards this"),
        };
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"));
        return Ok(Some(format!("Basic {encoded}")));
    }

    Ok(None)
}

/// `header` if a request can carry it. The error names `origin`, the setting
/// or the file that it comes from in the table that `ctx` names, and leaves
/// its content out.
fn sendable(ctx: &str, origin: &str, header: String) -> Result<String> {
    match reqwest::header::HeaderValue::try_from(&header) {
        Ok(_) => Ok(header),
        Err(_) => Err(Error::Config(format!(
            "{ctx}: {origin}: the Authorization header can't carry it: it must be one line of printable \
             ASCII characters"
        ))),
    }
}

async fn read_trimmed(path: &std::path::Path) -> Result<String> {
    let content = tokio::fs::read_to_string(path)
        .await
        .map_err(|e| Error::FileRead {
            path: path.to_path_buf(),
            source: e,
        })?;
    Ok(content.trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pairs are encoded with two, one and no characters of padding, and
    /// with both characters that only the standard alphabet has. The first
    /// two are the examples of RFC 7617.
    #[tokio::test]
    async fn encodes_basic_credentials_in_standard_base64_with_padding() {
        for (username, password, header) in [
            (
                "Aladdin",
                "open sesame",
                "Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==",
            ),
            ("test", "123£", "Basic dGVzdDoxMjPCow=="),
            ("user", "pass", "Basic dXNlcjpwYXNz"),
            ("user", ">>>???", "Basic dXNlcjo+Pj4/Pz8="),
        ] {
            let cfg = AuthConfig {
                username: Some(username.into()),
                password: Some(password.into()),
                ..Default::default()
            };
            assert_eq!(
                resolve_header("forwarder local", &cfg)
                    .await
                    .unwrap()
                    .as_deref(),
                Some(header),
                "the header for {username}:{password}"
            );
        }
    }

    const REFUSED: &str = "the Authorization header can't carry it: it must be one line of \
                           printable ASCII characters";

    #[tokio::test]
    async fn refuses_a_token_file_with_two_lines_by_its_name() {
        let path =
            std::env::temp_dir().join(format!("ferrometer-auth-test-{}", std::process::id()));
        let cfg = AuthConfig {
            bearer_token_file: Some(path.clone()),
            ..Default::default()
        };
        std::fs::write(&path, " first\n\n").unwrap();
        let trimmed = resolve_header("forwarder local", &cfg).await;
        std::fs::write(&path, "first\nsecond\n").unwrap();
        let refused = resolve_header("forwarder local", &cfg).await;
        std::fs::remove_file(&path).unwrap();

        assert_eq!(trimmed.unwrap().as_deref(), Some("Bearer first"));
        assert_eq!(
            refused.map_err(|err| err.to_string()),
            Err(format!(
                "config error: forwarder local: bearer-token-file {}: {REFUSED}",
                path.display()
            ))
        );
    }

    #[tokio::test]
    async fn refuses_a_header_that_a_request_cannot_carry_by_its_setting() {
        for value in ["first\nsecond", "first\r", "töken", "\u{7f}"] {
            let token = AuthConfig {
                bearer_token: Some(value.into()),
                ..Default::default()
            };
            let header = AuthConfig {
                authorization: Some(value.into()),
                ..Default::default()
            };
            for (cfg, setting) in [(token, "bearer-token"), (header, "authorization")] {
                assert_eq!(
                    resolve_header("forwarder local", &cfg)
                        .await
                        .map_err(|err| err.to_string()),
                    Err(format!(
                        "config error: forwarder local: {setting}: {REFUSED}"
                    )),
                    "{setting} = {value:?}"
                );
            }
        }
    }
}
