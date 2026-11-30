//! `ibkr-delivery-sync`: scheduled daily sync of IBKR physical delivery cutoffs &
//! broker liquidation deadlines into PostgreSQL `market_metadata.cme_roll`.
//!
//! Run by `market-replay-server` as job `ibkr-delivery-daily` (config/market_replay_server.toml).
use anyhow::{bail, Context, Result};
use chrono::Utc;
use clap::Parser;
use cme_roll::ibkr_delivery::{
    archive_raw_snapshot, cross_check_risk_days, load_product_map, parse_payload, sync_to_db,
    validate_schema_name, write_atomic, CrossCheckReport, SyncSummary, DEFAULT_DATABASE_URL,
    DEFAULT_SCHEMA, DEFAULT_SOURCE_URL,
};
use sqlx::postgres::PgPoolOptions;
use std::{collections::BTreeSet, fs, path::PathBuf, time::Duration};

#[derive(Parser)]
#[command(
    about = "Daily sync of IBKR physical delivery cutoffs & broker liquidation deadlines into PostgreSQL cme_roll"
)]
struct Args {
    /// IBKR public physical delivery JSON endpoint.
    #[arg(long, default_value = DEFAULT_SOURCE_URL)]
    source_url: String,
    /// Optional local JSON file instead of fetching over HTTP (for offline verification/replay).
    #[arg(long)]
    from_file: Option<PathBuf>,
    /// Directory for immutable raw snapshots and `state.json`.
    #[arg(
        long,
        default_value = "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/runtime/ibkr_delivery"
    )]
    state_dir: PathBuf,
    /// Verified IBKR -> LSEG product mapping CSV.
    #[arg(
        long,
        default_value = "/home/fanghaizhou/market_replay/config/cme_roll/ibkr_product_map.csv"
    )]
    product_map: PathBuf,
    /// Optional risk_days.csv for automated cross-check.
    #[arg(
        long,
        default_value = "/home/fanghaizhou/market_replay/config/cme_roll/risk_days.csv"
    )]
    risk_days: PathBuf,
    /// PostgreSQL URL (defaults to $IBKR_DELIVERY_DATABASE_URL, $LSEG_OI_DATABASE_URL, or local market_metadata socket).
    #[arg(long)]
    database_url: Option<String>,
    /// Target PostgreSQL schema (default: cme_roll; tests may pass an isolated schema).
    #[arg(long, default_value = DEFAULT_SCHEMA)]
    schema: String,
    /// HTTP timeout per attempt in seconds.
    #[arg(long, default_value_t = 30)]
    timeout_seconds: u64,
    /// Number of retries after the initial HTTP attempt on transient failure.
    #[arg(long, default_value_t = 2)]
    retries: u32,
    /// DingTalk webhook env variable name.
    #[arg(long, default_value = "CN_FUTURES_DB_DINGTALK_WEBHOOK_URL")]
    dingtalk_webhook_env: String,
    /// DingTalk secret env variable name.
    #[arg(long, default_value = "CN_FUTURES_DB_DINGTALK_SECRET")]
    dingtalk_secret_env: String,
    /// Skip DingTalk notifications (useful for manual/test runs).
    #[arg(long)]
    no_dingtalk: bool,
    /// Fetch, parse, and cross-check only; do not write PostgreSQL, snapshots, or state.json.
    #[arg(long)]
    dry_run: bool,
}

fn resolve_database_url(cli_url: Option<&str>) -> String {
    if let Some(u) = cli_url {
        return u.to_string();
    }
    if let Ok(u) = std::env::var("IBKR_DELIVERY_DATABASE_URL") {
        if !u.trim().is_empty() {
            return u;
        }
    }
    if let Ok(u) = std::env::var("LSEG_OI_DATABASE_URL") {
        if !u.trim().is_empty() {
            return u;
        }
    }
    DEFAULT_DATABASE_URL.to_string()
}

fn notify(webhook_env: &str, secret_env: &str, text: &str) {
    match dingtalk::DingTalk::from_env(webhook_env, secret_env) {
        Ok(Some(d)) => {
            if let Err(e) = d.send_text(text) {
                eprintln!("ibkr-delivery-sync: DingTalk send failed: {e:#}");
            }
        }
        Ok(None) => {
            eprintln!("ibkr-delivery-sync: {webhook_env} unset; DingTalk notification skipped")
        }
        Err(e) => eprintln!("ibkr-delivery-sync: DingTalk config invalid: {e:#}"),
    }
}

async fn fetch_with_retry(url: &str, timeout_seconds: u64, retries: u32) -> Result<Vec<u8>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .user_agent("market-replay/ibkr-delivery-sync")
        .build()
        .context("build HTTP client")?;

    let mut last_err = None;
    for attempt in 0..=retries {
        if attempt > 0 {
            let backoff = Duration::from_secs(2u64.pow(attempt.min(4)));
            tokio::time::sleep(backoff).await;
        }
        match client
            .get(url)
            .header("Accept", "application/json")
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    let bytes = resp
                        .bytes()
                        .await
                        .context("read IBKR physicaldelivery response body")?;
                    return Ok(bytes.to_vec());
                }
                let retryable = status.as_u16() == 429 || status.is_server_error();
                let err = anyhow::anyhow!("HTTP {} from {}", status, url);
                if !retryable {
                    return Err(err);
                }
                last_err = Some(err);
            }
            Err(e) => {
                last_err = Some(anyhow::Error::new(e).context(format!("GET {url}")));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to fetch {url}")))
}

async fn run(args: &Args) -> Result<SyncSummary> {
    validate_schema_name(&args.schema)?;
    let fetched_utc = Utc::now();

    let (source_label, bytes) = match &args.from_file {
        Some(path) => (
            format!("file://{}", path.display()),
            fs::read(path).with_context(|| format!("read {}", path.display()))?,
        ),
        None => (
            args.source_url.clone(),
            fetch_with_retry(&args.source_url, args.timeout_seconds, args.retries).await?,
        ),
    };

    let (raw_sha256, rows) = parse_payload(&bytes)?;
    let product_map = load_product_map(&args.product_map)?;
    let cross_check = if args.risk_days.is_file() {
        cross_check_risk_days(&rows, &product_map, &args.risk_days)?
    } else {
        CrossCheckReport::default()
    };

    if args.dry_run {
        let mut exchanges = BTreeSet::new();
        let mut products = BTreeSet::new();
        let mut mapped_lseg = BTreeSet::new();
        let mut unmapped_exchanges = BTreeSet::new();
        let mut max_source_date = None;
        for row in &rows {
            exchanges.insert(row.exchange.clone());
            products.insert((row.exchange.clone(), row.trading_class.clone()));
            if row.exchange_tz.is_none() {
                unmapped_exchanges.insert(row.exchange.clone());
            }
            if let Some(m) = product_map.get(&(row.exchange.clone(), row.trading_class.clone())) {
                mapped_lseg.insert((m.lseg_exchange_dir.clone(), m.lseg_product.clone()));
            }
            if let Some(d) = row.source_date_utc {
                max_source_date =
                    Some(max_source_date.map_or(d, |cur: chrono::DateTime<Utc>| cur.max(d)));
            }
        }
        let status = if !cross_check.mismatches.is_empty() {
            "warning_mismatch"
        } else if !unmapped_exchanges.is_empty() {
            "warning_unmapped_exchange"
        } else {
            "dry_run_ok"
        };
        return Ok(SyncSummary {
            status: status.to_string(),
            updated_at_utc: fetched_utc,
            source_url: source_label,
            source_date_utc: max_source_date,
            raw_sha256,
            raw_path: None,
            row_count: rows.len(),
            exchange_count: exchanges.len(),
            product_count: products.len(),
            mapped_lseg_products: mapped_lseg.len(),
            unmapped_exchanges: unmapped_exchanges.into_iter().collect(),
            inserted: 0,
            modified: 0,
            unchanged: 0,
            deactivated: 0,
            deadlines_upserted: 0,
            cross_check_checked: cross_check.checked,
            cross_check_mismatches: cross_check.mismatches.len(),
            mismatch_details: cross_check.mismatches,
        });
    }

    let snapshot_path = archive_raw_snapshot(&args.state_dir, fetched_utc, &raw_sha256, &bytes)?;
    let snapshot_str = snapshot_path.to_string_lossy().into_owned();

    let db_url = resolve_database_url(args.database_url.as_deref());
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&db_url)
        .await
        .context("connect to PostgreSQL market_metadata")?;

    let summary = sync_to_db(
        &pool,
        &args.schema,
        &source_label,
        fetched_utc,
        &raw_sha256,
        &snapshot_str,
        &rows,
        &product_map,
        &cross_check,
    )
    .await?;

    let state_path = args.state_dir.join("state.json");
    let state_json = serde_json::to_vec_pretty(&summary)?;
    write_atomic(&state_path, &state_json)?;

    Ok(summary)
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();

    match run(&args).await {
        Ok(summary) => {
            println!("{}", serde_json::to_string(&summary)?);
            if !args.no_dingtalk && !args.dry_run {
                if summary.cross_check_mismatches > 0 {
                    let first = summary
                        .mismatch_details
                        .first()
                        .map(|m| {
                            format!(
                                "{} {} risk={} ibkr_L={:?} ibkr_S={:?}",
                                m.lseg_product,
                                m.contract_month,
                                m.risk_day,
                                m.ibkr_long_cutoff_date,
                                m.ibkr_short_cutoff_date
                            )
                        })
                        .unwrap_or_default();
                    notify(
                        &args.dingtalk_webhook_env,
                        &args.dingtalk_secret_env,
                        &dingtalk::truncate(
                            &format!(
                                "【IBKR 交割期限】对账不一致：{} 条（共核对 {} 条）。首条：{}",
                                summary.cross_check_mismatches, summary.cross_check_checked, first
                            ),
                            300,
                        ),
                    );
                } else if !summary.unmapped_exchanges.is_empty() {
                    notify(
                        &args.dingtalk_webhook_env,
                        &args.dingtalk_secret_env,
                        &format!(
                            "【IBKR 交割期限】发现未映射交易所（缺时区）：{}",
                            summary.unmapped_exchanges.join(", ")
                        ),
                    );
                } else if summary.modified > 0 {
                    notify(
                        &args.dingtalk_webhook_env,
                        &args.dingtalk_secret_env,
                        &format!(
                            "【IBKR 交割期限】已有合约期限发生修订：修订 {}，新增 {}，下线 {}（共 {} 合约）",
                            summary.modified, summary.inserted, summary.deactivated, summary.row_count
                        ),
                    );
                }
            }
            if summary.cross_check_mismatches > 0 {
                bail!(
                    "IBKR delivery cross-check found {} mismatches against risk_days.csv",
                    summary.cross_check_mismatches
                );
            }
            Ok(())
        }
        Err(e) => {
            if !args.no_dingtalk && !args.dry_run {
                notify(
                    &args.dingtalk_webhook_env,
                    &args.dingtalk_secret_env,
                    &dingtalk::truncate(
                        &format!(
                            "【IBKR 交割期限】同步失败：{}",
                            format!("{e:#}").lines().next().unwrap_or("")
                        ),
                        300,
                    ),
                );
            }
            Err(e)
        }
    }
}
