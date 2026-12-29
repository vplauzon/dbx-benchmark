use std::time::Duration;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::config::Config;

const IMDS_TOKEN_URL: &str = "http://169.254.169.254/metadata/identity/oauth2/token";
const ATTEMPTS: u32 = 5;

/// Deliberately has no Debug implementation, so it cannot be logged by accident.
pub struct Credentials {
    pub client_id: String,
    pub client_secret: String,
}

#[derive(Deserialize)]
struct ImdsToken {
    access_token: String,
}

#[derive(Deserialize)]
struct KeyVaultSecret {
    value: String,
}

/// Environment variables win (local development); otherwise managed identity + Key Vault.
pub async fn load(config: &Config) -> Result<Credentials> {
    if let (Ok(client_id), Ok(client_secret)) = (
        std::env::var("ZEROBUS_CLIENT_ID"),
        std::env::var("ZEROBUS_CLIENT_SECRET"),
    ) {
        return Ok(Credentials {
            client_id,
            client_secret,
        });
    }

    let vault = config
        .key_vault_url
        .as_deref()
        .context("set KEY_VAULT_URL, or both ZEROBUS_CLIENT_ID and ZEROBUS_CLIENT_SECRET")?
        .trim_end_matches('/');
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;

    let mut attempt = 1;
    loop {
        match load_from_key_vault(&http, vault, config.managed_identity_client_id.as_deref()).await
        {
            Ok(credentials) => return Ok(credentials),
            Err(error) if attempt < ATTEMPTS => {
                tracing::warn!(attempt, "reading credentials failed, retrying: {error:#}");
                tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn load_from_key_vault(
    http: &reqwest::Client,
    vault: &str,
    identity: Option<&str>,
) -> Result<Credentials> {
    let mut query = vec![
        ("api-version", "2018-02-01"),
        ("resource", "https://vault.azure.net"),
    ];
    if let Some(client_id) = identity {
        query.push(("client_id", client_id));
    }
    let token: ImdsToken = http
        .get(IMDS_TOKEN_URL)
        .header("Metadata", "true")
        .query(&query)
        .send()
        .await
        .context("calling the managed identity endpoint")?
        .error_for_status()?
        .json()
        .await?;

    Ok(Credentials {
        client_id: get_secret(http, vault, "zerobus-client-id", &token.access_token).await?,
        client_secret: get_secret(http, vault, "zerobus-client-secret", &token.access_token)
            .await?,
    })
}

async fn get_secret(
    http: &reqwest::Client,
    vault: &str,
    name: &str,
    token: &str,
) -> Result<String> {
    let secret: KeyVaultSecret = http
        .get(format!("{vault}/secrets/{name}"))
        .query(&[("api-version", "7.4")])
        .bearer_auth(token)
        .send()
        .await
        .with_context(|| format!("reading secret {name}"))?
        .error_for_status()
        .with_context(|| format!("reading secret {name}"))?
        .json()
        .await?;
    Ok(secret.value)
}
