use crate::filter::Rule;
use anyhow::{bail, ensure, Context, Result};
use reqwest::header::HeaderValue;
use serde::Deserialize;
use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};
use url::Url;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Feed {
    pub name: String,
    pub url: String,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub feeds: Vec<Feed>,
    pub rules: Vec<Rule>,
    pub state_file: PathBuf,
    pub timeout_secs: u64,
    pub max_concurrency: usize,
    pub user_agent: String,
    pub ttl_secs: u64,
    pub extra_tracking_params: Vec<String>,
    pub emit_unmatched: bool,
    pub webhook_url: Option<String>,
    pub secret_env: Option<String>,
    pub max_attempts: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            feeds: vec![],
            rules: vec![],
            state_file: "./state/seen.json".into(),
            timeout_secs: 15,
            max_concurrency: 4,
            user_agent: concat!("market-news-watcher/", env!("CARGO_PKG_VERSION")).into(),
            ttl_secs: 604800,
            extra_tracking_params: vec![],
            emit_unmatched: false,
            webhook_url: None,
            secret_env: None,
            max_attempts: 3,
        }
    }
}

pub(crate) fn http_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw)?;
    ensure!(
        matches!(url.scheme(), "https" | "http")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none(),
        "expected an HTTP(S) URL without credentials"
    );
    Ok(url)
}

pub(crate) fn local_path(raw: &str) -> Result<Option<PathBuf>> {
    if raw.starts_with("file:") {
        let path = Url::parse(raw)?
            .to_file_path()
            .map_err(|_| anyhow::anyhow!("invalid local file URL"))?;
        Ok(Some(path))
    } else if raw.contains("://") || raw.starts_with("http:") || raw.starts_with("https:") {
        http_url(raw)?;
        Ok(None)
    } else {
        Ok(Some(raw.into()))
    }
}

impl Config {
    pub fn load(path: &Path, state_override: Option<PathBuf>) -> Result<Self> {
        let text = fs::read_to_string(path).context("cannot read config")?;
        // Avoid echoing the input line, which may contain sensitive values.
        let mut config: Self = toml::from_str(&text)
            .map_err(|e| anyhow::anyhow!("invalid TOML config: {}", e.message()))?;
        if let Some(path) = state_override {
            config.state_file = path;
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(self.state_file.file_name().is_some(), "invalid state_file");
        ensure!(
            (1..=86400).contains(&self.timeout_secs),
            "timeout_secs must be 1..=86400"
        );
        ensure!(
            (1..=1024).contains(&self.max_concurrency),
            "max_concurrency must be 1..=1024"
        );
        ensure!(self.ttl_secs > 0, "ttl_secs must be positive");
        ensure!(
            (1..=10).contains(&self.max_attempts),
            "max_attempts must be 1..=10"
        );
        ensure!(
            !self.user_agent.trim().is_empty() && HeaderValue::from_str(&self.user_agent).is_ok(),
            "invalid user_agent"
        );
        if let Some(url) = &self.webhook_url {
            http_url(url).context("invalid webhook_url")?;
        }
        if let Some(name) = &self.secret_env {
            ensure!(
                self.webhook_url.is_some(),
                "secret_env requires webhook_url"
            );
            ensure!(
                !name.is_empty()
                    && name.bytes().enumerate().all(|(i, b)| b == b'_'
                        || b.is_ascii_alphabetic()
                        || (i > 0 && b.is_ascii_digit())),
                "invalid secret_env name"
            );
        }
        ensure!(!self.feeds.is_empty(), "at least one feed is required");
        let mut feeds = HashSet::new();
        for feed in &self.feeds {
            ensure!(
                !feed.name.trim().is_empty() && feeds.insert(&feed.name),
                "empty or duplicate feed name"
            );
            ensure!(!feed.url.trim().is_empty(), "missing feed URL");
            local_path(&feed.url)
                .with_context(|| format!("invalid URL for feed {:?}", feed.name))?;
        }
        if self.rules.is_empty() && !self.emit_unmatched {
            bail!("configure rules or enable emit_unmatched");
        }
        let mut names = HashSet::new();
        for rule in &self.rules {
            ensure!(
                !rule.name.trim().is_empty() && names.insert(&rule.name),
                "empty or duplicate rule name"
            );
            ensure!(
                rule.sources.iter().all(|s| feeds.contains(s)),
                "unknown source in rule {:?}",
                rule.name
            );
            ensure!(
                rule.tickers
                    .iter()
                    .chain(&rule.include_keywords)
                    .chain(&rule.exclude_keywords)
                    .all(|s| !s.trim().is_empty()),
                "empty match term in rule {:?}",
                rule.name
            );
        }
        Ok(())
    }
}
