use clap::Parser;
use std::{num::NonZeroU64, path::PathBuf};

#[derive(Debug, Parser)]
#[command(version, about)]
pub struct Cli {
    /// TOML configuration file
    #[arg(long)]
    pub config: PathBuf,
    /// Run a single poll (the default)
    #[arg(long, conflicts_with = "interval_secs")]
    pub once: bool,
    /// Repeat after this many seconds between completed polls
    #[arg(long)]
    pub interval_secs: Option<NonZeroU64>,
    /// Print JSON lines without sending webhooks or saving state
    #[arg(long)]
    pub dry_run: bool,
    /// Check configuration and exit without reading feeds or state
    #[arg(long)]
    pub validate_config: bool,
    /// Override the configured state file
    #[arg(long)]
    pub state_file: Option<PathBuf>,
    /// Exit non-zero if any feed fails to fetch (by default, partial failures warn and only total failure exits non-zero)
    #[arg(long)]
    pub strict: bool,
}
