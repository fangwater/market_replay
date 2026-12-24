//! Bounded L2 RocksDB: `copy` seeds a new host, `prune` is the monthly retention job.
use anyhow::{Context, Result};
use chrono::{NaiveDate, Utc};
use clap::{Parser, Subcommand};
use cn_futures_l2::window::{copy_window, keep_from, prune};
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Copy all day watermarks and the records since --from into a new database.
    Copy {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        dest: PathBuf,
        #[arg(long)]
        from: NaiveDate,
        #[arg(long, default_value_t = 8)]
        workers: usize,
    },
    /// Delete records older than the previous --months complete calendar months.
    Prune {
        /// Default: $MR_CN_DATA/cn_l2_rocksdb.
        #[arg(long)]
        rocksdb_dir: Option<PathBuf>,
        #[arg(long, default_value_t = 2)]
        months: u32,
    },
}

fn main() -> Result<()> {
    match Args::parse().command {
        Command::Copy {
            source,
            dest,
            from,
            workers,
        } => {
            let rows = copy_window(&source, &dest, from, workers)?;
            println!("cn_l2_window copy ok from={from} rows={rows}");
        }
        Command::Prune {
            rocksdb_dir,
            months,
        } => {
            let dir = match rocksdb_dir {
                Some(dir) => dir,
                None => PathBuf::from(
                    std::env::var_os("MR_CN_DATA").context("--rocksdb-dir or MR_CN_DATA")?,
                )
                .join("cn_l2_rocksdb"),
            };
            let from = keep_from(
                Utc::now()
                    .with_timezone(&chrono_tz::Asia::Shanghai)
                    .date_naive(),
                months,
            )?;
            let (dropped, trimmed) = prune(&dir, from)?;
            println!("cn_l2_window prune ok from={from} dropped_cf={dropped} trimmed={trimmed}");
        }
    }
    Ok(())
}
