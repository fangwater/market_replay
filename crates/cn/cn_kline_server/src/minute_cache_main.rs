use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    check: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.check {
        cn_kline_server::minute_cache::check(args.config.as_deref())
    } else {
        cn_kline_server::minute_cache::run(args.config.as_deref())
    }
}
