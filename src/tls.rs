use std::path::Path;

use crate::config::TlsConfig;
use crate::error::{Error, Result, with_sources};

/// Apply TLS settings from `cfg` to `builder` and return the updated
/// builder. Reads cert/key/CA files from disk; missing files surface as
/// FileRead errors. No-op when none of the fields are set.
pub async fn configure(
    mut builder: reqwest::ClientBuilder,
    cfg: &TlsConfig,
) -> Result<reqwest::ClientBuilder> {
    if let Some(ca_path) = &cfg.ca_cert_file {
        let pem = read_pem(ca_path).await?;
        let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| {
            Error::Config(format!(
                "ca-cert-file {}: parse failed: {}",
                ca_path.display(),
                with_sources(&e)
            ))
        })?;
        if certs.is_empty() {
            return Err(Error::Config(format!(
                "ca-cert-file {}: holds no certificate",
                ca_path.display()
            )));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }

    if let Some(cert_path) = &cfg.client_cert_file {
        let cert_pem = read_pem(cert_path).await?;
        // The key may live in the same file (bundled) or in a separate
        // client-key-file. reqwest::Identity::from_pem expects both in
        // one buffer, so concatenate when split.
        let identity_pem = match &cfg.client_key_file {
            Some(key_path) if key_path != cert_path => {
                let key_pem = read_pem(key_path).await?;
                let mut combined = cert_pem;
                if !combined.ends_with(b"\n") {
                    combined.push(b'\n');
                }
                combined.extend_from_slice(&key_pem);
                combined
            }
            _ => cert_pem,
        };

        let identity = reqwest::Identity::from_pem(&identity_pem).map_err(|e| {
            Error::Config(format!(
                "client-cert-file {}: identity build failed (key missing or invalid?): {}",
                cert_path.display(),
                with_sources(&e)
            ))
        })?;
        builder = builder.identity(identity);
    }

    Ok(builder)
}

async fn read_pem(path: &Path) -> Result<Vec<u8>> {
    tokio::fs::read(path).await.map_err(|e| Error::FileRead {
        path: path.to_path_buf(),
        source: e,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn says_why_it_refuses_a_certificate() {
        let path = std::env::temp_dir().join(format!("ferrometer-tls-test-{}", std::process::id()));
        std::fs::write(
            &path,
            "-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let authority = TlsConfig {
            ca_cert_file: Some(path.clone()),
            ..Default::default()
        };
        let client = TlsConfig {
            client_cert_file: Some(path.clone()),
            ..Default::default()
        };
        let mut errors = Vec::new();
        for config in [authority, client] {
            let configured = configure(reqwest::Client::builder(), &config).await;
            errors.push(configured.unwrap_err().to_string());
        }
        std::fs::remove_file(&path).unwrap();

        for (error, reason) in errors.iter().zip([
            "builder error: invalid certificate encoding",
            "builder error: unexpected error: Invalid identity PEM file",
        ]) {
            assert!(error.ends_with(reason), "no `{reason}` in: {error}");
        }
    }

    #[tokio::test]
    async fn refuses_authorities_without_a_certificate() {
        let path =
            std::env::temp_dir().join(format!("ferrometer-tls-test-empty-{}", std::process::id()));
        let mut errors = Vec::new();
        for content in ["", "# no certificate\n"] {
            std::fs::write(&path, content).unwrap();
            let config = TlsConfig {
                ca_cert_file: Some(path.clone()),
                ..Default::default()
            };
            let configured = configure(reqwest::Client::builder(), &config).await;
            errors.push(configured.unwrap_err().to_string());
        }
        std::fs::remove_file(&path).unwrap();

        let reason = format!("ca-cert-file {}: holds no certificate", path.display());
        for error in errors {
            assert!(error.ends_with(&reason), "no `{reason}` in: {error}");
        }
    }
}
