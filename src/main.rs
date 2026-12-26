#![forbid(unsafe_code)]

use clap::Parser;
use market_news_watcher::{cli::Cli, run};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    run(Cli::parse()).await
}
