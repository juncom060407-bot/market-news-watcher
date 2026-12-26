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

async fn poll(
    config: &Config,
    client: &Client,
    notifier: &Notifier,
    state: &mut State,
) -> Result<bool> {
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
    let mut delivered = true;
    for (source, key, handle) in pending {
        let (items, validators) = match handle.await.context("feed task failed")? {
            Ok(Response::Unchanged(validators)) => (vec![], validators),
            Ok(Response::Updated(items, validators)) => (items, validators),
            Err(error) => {
                eprintln!("feed {source:?}: {error:#}");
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
    Ok(delivered)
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
        let delivered = poll(&config, &client, &notifier, &mut state).await?;
        if !cli.dry_run {
            state
                .save(&config.state_file)
                .context("cannot save state")?;
        }
        let Some(interval) = cli.interval_secs else {
            ensure!(delivered, "some alerts could not be delivered");
            return Ok(());
        };
        tokio::time::sleep(Duration::from_secs(interval.get())).await;
    }
}
