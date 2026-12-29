//! `cme-deadlines-backfill`: verifies deterministic exchange deadline formulas against live
//! IBKR PostgreSQL rows + audited `risk_days.csv`, and backfills 2020–2027 historical
//! deadlines (verified physical rules + LSEG HRD cash-settled LTDs) into
//! `market_metadata.cme_roll.contract_deadlines`.
use anyhow::{bail, Context, Result};
use clap::Parser;
use cme_roll::{
    deadline_rules::run_backfill,
    ibkr_delivery::{DEFAULT_DATABASE_URL, DEFAULT_SCHEMA},
};
use sqlx::postgres::PgPoolOptions;
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    about = "Verify exchange deadline rules against live IBKR data and backfill historical deadlines into cme_roll.contract_deadlines"
)]
struct Args {
    /// First contract delivery year to backfill.
    #[arg(long, default_value_t = 2020)]
    from_year: i32,
    /// Last contract delivery year to backfill.
    #[arg(long, default_value_t = 2027)]
    to_year: i32,
    /// Audited risk_days.csv for secondary regression checking.
    #[arg(
        long,
        default_value = "/home/fanghaizhou/market_replay/data/cme_roll/risk_days.csv"
    )]
    risk_days: PathBuf,
    /// LSEG HRD CSV for cash-settled Last Trading Days (optional; omit with --no-hrd).
    #[arg(
        long,
        default_value = "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/cme_causal_roll_inputs_20261023/hrd.csv"
    )]
    hrd: PathBuf,
    /// Delivered RIC -> (product, exchange_dir) catalog CSV.
    #[arg(
        long,
        default_value = "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/artifacts/lseg_terms_request_20261130/rics_all_with_product.csv"
    )]
    rics: PathBuf,
    /// Only these products (comma-separated; default: all).
    #[arg(long, value_delimiter = ',')]
    products: Vec<String>,
    /// Skip HRD cash-settled backfill (run physical rule verification & backfill only).
    #[arg(long)]
    no_hrd: bool,
    /// PostgreSQL URL (defaults to $IBKR_DELIVERY_DATABASE_URL, $LSEG_OI_DATABASE_URL, or local market_metadata socket).
    #[arg(long)]
    database_url: Option<String>,
    /// Target PostgreSQL schema (default: cme_roll).
    #[arg(long, default_value = DEFAULT_SCHEMA)]
    schema: String,
    /// Verify and print JSON report without writing to PostgreSQL.
    #[arg(long)]
    dry_run: bool,
    /// Fail with non-zero exit if any physical rule fails the verification gate.
    #[arg(long)]
    strict: bool,
}

fn resolve_database_url(cli_url: Option<&str>) -> String {
    if let Some(u) = cli_url {
        return u.to_string();
    }
    for key in ["IBKR_DELIVERY_DATABASE_URL", "LSEG_OI_DATABASE_URL"] {
        if let Ok(u) = std::env::var(key) {
            if !u.trim().is_empty() {
                return u;
            }
        }
    }
    DEFAULT_DATABASE_URL.to_string()
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    let db_url = resolve_database_url(args.database_url.as_deref());
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&db_url)
        .await
        .context("connect to PostgreSQL market_metadata")?;

    let (hrd_opt, rics_opt) = if args.no_hrd {
        (None, None)
    } else {
        (Some(args.hrd.as_path()), Some(args.rics.as_path()))
    };

    let summary = run_backfill(
        &pool,
        &args.schema,
        args.from_year,
        args.to_year,
        Some(args.risk_days.as_path()),
        hrd_opt,
        rics_opt,
        &args.products,
        args.dry_run,
    )
    .await?;

    println!("{}", serde_json::to_string_pretty(&summary)?);

    if args.strict && summary.physical_rules_rejected > 0 {
        bail!(
            "{} physical deadline rules failed verification",
            summary.physical_rules_rejected
        );
    }
    Ok(())
}
