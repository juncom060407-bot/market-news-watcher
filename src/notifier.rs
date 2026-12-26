use crate::{config::Config, feed::Item, filter::RuleMatch};
use anyhow::{bail, ensure, Context, Result};
use hmac::{Hmac, Mac};
use reqwest::{header::CONTENT_TYPE, redirect::Policy, Client, StatusCode};
use serde::Serialize;
use sha2::Sha256;
use std::{
    env,
    io::{self, Write},
    time::Duration,
};

#[derive(Serialize)]
pub struct Event<'a> {
    pub source: &'a str,
    #[serde(flatten)]
    pub item: &'a Item,
    pub matches: Vec<RuleMatch<'a>>,
}

struct Webhook {
    client: Client,
    url: String,
    signer: Option<Hmac<Sha256>>,
    max_attempts: u32,
}

impl Webhook {
    async fn send(&self, body: &[u8]) -> Result<()> {
        let signature = self.signer.clone().map(|mut mac| {
            mac.update(body);
            format!("sha256={:x}", mac.finalize().into_bytes())
        });
        for attempt in 1..=self.max_attempts {
            let mut request = self
                .client
                .post(&self.url)
                .header(CONTENT_TYPE, "application/json")
                .body(body.to_vec());
            if let Some(value) = &signature {
                request = request.header("X-Signature-256", value);
            }
            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    if status.is_success() {
                        return Ok(());
                    }
                    if attempt == self.max_attempts
                        || !(status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS)
                    {
                        bail!("webhook returned {status} on attempt {attempt}");
                    }
                }
                Err(error) if attempt == self.max_attempts || error.is_builder() => {
                    return Err(error.without_url()).context("webhook request failed");
                }
                Err(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(100 << (attempt - 1))).await;
        }
        bail!("no webhook attempts configured")
    }
}

pub struct Notifier(Option<Webhook>);

impl Notifier {
    pub fn new(config: &Config, dry_run: bool) -> Result<Self> {
        let Some(url) = config.webhook_url.as_ref().filter(|_| !dry_run) else {
            return Ok(Self(None));
        };
        let signer = if let Some(name) = &config.secret_env {
            let secret =
                env::var(name).map_err(|_| anyhow::anyhow!("cannot read secret from {name}"))?;
            ensure!(!secret.is_empty(), "empty secret in {name}");
            Some(Hmac::<Sha256>::new_from_slice(secret.as_bytes())?)
        } else {
            None
        };
        let client = Client::builder()
            .user_agent(&config.user_agent)
            .timeout(Duration::from_secs(config.timeout_secs))
            .redirect(Policy::none())
            .build()?;
        Ok(Self(Some(Webhook {
            client,
            url: url.clone(),
            signer,
            max_attempts: config.max_attempts,
        })))
    }

    pub async fn emit(&self, event: &Event<'_>) -> Result<()> {
        let body = serde_json::to_string(event)?;
        if let Some(webhook) = &self.0 {
            webhook.send(body.as_bytes()).await?;
        }
        writeln!(io::stdout().lock(), "{body}")?;
        Ok(())
    }
}
