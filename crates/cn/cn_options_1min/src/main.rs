use anyhow::{ensure, Context, Result};
use chrono::NaiveDate;
use clap::{Parser, Subcommand};
use cn_options_1min::config::Config;
use cn_options_1min::parse::Exchange;
use cn_options_1min::pipeline::{backfill_daily, backfill_hist, run_daily, verify_overlap};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "cn-options-1min",
    about = "Clean domestic commodity & stock-index option 1-min data into baseline_data_1min parquet layout"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Backfill historical zip days (TradDay <= cutoff_day)
    BackfillHist {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        workers: Option<usize>,
        #[arg(long)]
        overwrite: bool,
        /// Optional single-exchange filter (e.g. ccfx, xdce, xgfe, xsge, xsie, xzce).
        /// Does not modify state_file when set.
        #[arg(long)]
        exchange: Option<String>,
    },
    /// Backfill daily MDL days (TradDay > cutoff_day)
    BackfillDaily {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        workers: Option<usize>,
        #[arg(long)]
        overwrite: bool,
        /// Optional single-exchange filter (e.g. ccfx, xdce, xgfe, xsge, xsie, xzce).
        /// Does not modify state_file when set.
        #[arg(long)]
        exchange: Option<String>,
    },
    /// Incremental daily job (for market-replay-server schedule)
    Run {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        workers: Option<usize>,
    },
    /// Compare historical zip vs daily MDL on an overlap TradDay
    VerifyOverlap {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        day: String,
    },
}

fn parse_opt_date(raw: Option<String>) -> Result<Option<NaiveDate>> {
    raw.map(|s| {
        NaiveDate::parse_from_str(&s, "%Y-%m-%d")
            .with_context(|| format!("invalid date {s:?}, expected YYYY-MM-DD"))
    })
    .transpose()
}

fn parse_opt_exchange(raw: Option<String>) -> Result<Option<Exchange>> {
    raw.map(|s| {
        Exchange::from_hist_market(&s).with_context(|| {
            format!("invalid --exchange {s:?}, expected one of ccfx/xdce/xgfe/xsge/xsie/xzce")
        })
    })
    .transpose()
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Command::BackfillHist {
            config,
            start,
            end,
            workers,
            overwrite,
            exchange,
        } => {
            let cfg = Config::load(config.as_deref())?;
            let w = workers.unwrap_or(cfg.default_workers);
            ensure!((1..=8).contains(&w), "--workers must be 1..=8");
            backfill_hist(
                &cfg,
                parse_opt_date(start)?,
                parse_opt_date(end)?,
                w,
                overwrite,
                parse_opt_exchange(exchange)?,
            )
        }
        Command::BackfillDaily {
            config,
            start,
            end,
            workers,
            overwrite,
            exchange,
        } => {
            let cfg = Config::load(config.as_deref())?;
            let w = workers.unwrap_or(cfg.default_workers);
            ensure!((1..=8).contains(&w), "--workers must be 1..=8");
            let _ = backfill_daily(
                &cfg,
                parse_opt_date(start)?,
                parse_opt_date(end)?,
                w,
                overwrite,
                parse_opt_exchange(exchange)?,
            )?;
            Ok(())
        }
        Command::Run { config, workers } => {
            let cfg = Config::load(config.as_deref())?;
            let w = workers.unwrap_or(cfg.default_workers);
            ensure!((1..=8).contains(&w), "--workers must be 1..=8");
            run_daily(&cfg, w)
        }
        Command::VerifyOverlap { config, day } => {
            let cfg = Config::load(config.as_deref())?;
            let d = NaiveDate::parse_from_str(&day, "%Y-%m-%d")
                .with_context(|| format!("invalid --day {day:?}, expected YYYY-MM-DD"))?;
            verify_overlap(&cfg, d)
        }
    }
}
