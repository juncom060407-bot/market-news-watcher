use crate::{config::Config, feed::Item, filter::RuleMatch};
use anyhow::{bail, ensure, Context, Result};
use hmac::{Hmac, Mac};
use reqwest::{
    header::{HeaderMap, CONTENT_TYPE, RETRY_AFTER},
    redirect::Policy,
    Client, StatusCode,
};
use serde::Serialize;
use sha2::Sha256;
use std::{
    env,
    io::{self, Write},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Upper bound on server-supplied integer `Retry-After` delays.
const MAX_RETRY_AFTER_SECS: u64 = 60;

#[derive(Serialize)]
pub struct Event<'a> {
    pub source: &'a str,
    #[serde(flatten)]
    pub item: &'a Item,
    pub matches: Vec<RuleMatch<'a>>,
}

/// Parse an integer-seconds `Retry-After` header, capped at `MAX_RETRY_AFTER_SECS`.
/// Non-integer values (e.g., HTTP-date) return `None` so the caller falls back to
/// exponential backoff.
pub(crate) fn parse_retry_after(headers: &HeaderMap) -> Option<Duration> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    let secs: u64 = raw.parse().ok()?;
    Some(Duration::from_secs(secs.min(MAX_RETRY_AFTER_SECS)))
}

struct Webhook {
    client: Client,
    url: String,
    signer: Option<Hmac<Sha256>>,
    max_attempts: u32,
}

impl Webhook {
    async fn send(&self, body: &[u8]) -> Result<()> {
        for attempt in 1..=self.max_attempts {
            let mut request = self
                .client
                .post(&self.url)
                .header(CONTENT_TYPE, "application/json")
                .body(body.to_vec());
            if let Some(base_mac) = &self.signer {
                let ts = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    .to_string();
                let mut mac = base_mac.clone();
                mac.update(ts.as_bytes());
                mac.update(b".");
                mac.update(body);
                let signature = format!("sha256={:x}", mac.finalize().into_bytes());
                request = request
                    .header("X-Watcher-Timestamp", ts)
                    .header("X-Signature-256", signature);
            }
            let mut retry_delay = Duration::from_millis(100 << (attempt - 1));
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
                    if let Some(delay) = parse_retry_after(response.headers()) {
                        retry_delay = delay;
                    }
                }
                Err(error) if attempt == self.max_attempts || error.is_builder() => {
                    return Err(error.without_url()).context("webhook request failed");
                }
                Err(_) => {}
            }
            tokio::time::sleep(retry_delay).await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    #[test]
    fn parses_and_caps_integer_retry_after() {
        let mut headers = HeaderMap::new();
        assert_eq!(parse_retry_after(&headers), None);

        headers.insert(RETRY_AFTER, HeaderValue::from_static("5"));
        assert_eq!(parse_retry_after(&headers), Some(Duration::from_secs(5)));

        headers.insert(RETRY_AFTER, HeaderValue::from_static("3600"));
        assert_eq!(
            parse_retry_after(&headers),
            Some(Duration::from_secs(MAX_RETRY_AFTER_SECS))
        );

        headers.insert(
            RETRY_AFTER,
            HeaderValue::from_static("Wed, 21 Oct 2026 07:28:00 GMT"),
        );
        assert_eq!(parse_retry_after(&headers), None);
    }
}
