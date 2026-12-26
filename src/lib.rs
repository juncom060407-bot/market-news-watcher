#![forbid(unsafe_code)]

pub mod cli;
pub mod config;
pub mod dedup;
pub mod feed;
pub mod filter;
pub mod notifier;
pub mod state;

use anyhow::{ensure, Context, Result};
use cli::Cli;
use config::Config;
use dedup::Keys;
use feed::Response;
use notifier::{Event, Notifier};
use reqwest::Client;
use state::State;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;

struct PollReport {
    delivered: bool,
    total_feeds: usize,
    failed_feeds: usize,
}

async fn poll(
    config: &Config,
    client: &Client,
    notifier: &Notifier,
    state: &mut State,
) -> Result<PollReport> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    state.prune(now, config.ttl_secs);
    let limit = Arc::new(Semaphore::new(config.max_concurrency));
    let mut pending = Vec::new();
    for feed in &config.feeds {
        let key = feed::feed_key(feed);
        let validators = state.validators.get(&key).cloned().unwrap_or_default();
        let client = client.clone();
        let limit = limit.clone();
        let source = feed.clone();
        let handle =
            tokio::spawn(async move { feed::fetch(&client, &source, validators, limit).await });
        pending.push((&feed.name, key, handle));
    }

    // Await in configuration order so the fastest server never decides a tie.
    let total_feeds = pending.len();
    let mut failed_feeds = 0usize;
    let mut delivered = true;
    for (source, key, handle) in pending {
        let (items, validators) = match handle.await.context("feed task failed")? {
            Ok(Response::Unchanged(validators)) => (vec![], validators),
            Ok(Response::Updated(items, validators)) => (items, validators),
            Err(error) => {
                eprintln!("feed {source:?}: {error:#}");
                failed_feeds += 1;
                continue;
            }
        };
        let mut complete = true;
        for item in &items {
            let keys = Keys::for_item(item, &config.extra_tracking_params);
            if keys.seen(state) {
                keys.record(state, now);
                continue;
            }
            let matches = filter::matches(item, source, &config.rules);
            if matches.is_empty() && !config.emit_unmatched {
                continue;
            }
            let event = Event {
                source,
                item,
                matches,
            };
            match notifier.emit(&event).await {
                Ok(()) => keys.record(state, now),
                Err(error) => {
                    eprintln!("notification for {source:?}: {error:#}");
                    complete = false;
                    delivered = false;
                }
            }
        }
        // A failed delivery must not be hidden behind a 304 on the next poll.
        if complete && validators != state::Validators::default() {
            state.validators.insert(key, validators);
        } else {
            state.validators.remove(&key);
        }
    }
    Ok(PollReport {
        delivered,
        total_feeds,
        failed_feeds,
    })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

pub async fn run(cli: Cli) -> Result<()> {
    let config = Config::load(&cli.config, cli.state_file)?;
    if cli.validate_config {
        println!("Configuration valid");
        return Ok(());
    }
    let mut state = State::load(&config.state_file)?;
    let client = Client::builder()
        .timeout(Duration::from_secs(config.timeout_secs))
        .user_agent(&config.user_agent)
        .build()?;
    let notifier = Notifier::new(&config, cli.dry_run)?;
    loop {
        let report = poll(&config, &client, &notifier, &mut state).await?;
        if !cli.dry_run {
            state
                .save(&config.state_file)
                .context("cannot save state")?;
        }
        if report.failed_feeds > 0 && report.failed_feeds < report.total_feeds {
            eprintln!(
                "warning: partial_feed_failure failed_feeds={} total_feeds={}",
                report.failed_feeds, report.total_feeds
            );
        }
        let Some(interval) = cli.interval_secs else {
            ensure!(
                !(report.total_feeds > 0 && report.failed_feeds == report.total_feeds),
                "all {} feeds failed to fetch",
                report.total_feeds
            );
            ensure!(
                !cli.strict || report.failed_feeds == 0,
                "{} of {} feeds failed (--strict)",
                report.failed_feeds,
                report.total_feeds
            );
            ensure!(report.delivered, "some alerts could not be delivered");
            return Ok(());
        };
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(interval.get())) => {}
            _ = shutdown_signal() => {
                return Ok(());
            }
        }
    }
}
