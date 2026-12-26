//! `cme-roll-hfq-offsets`: computes strictly causal forward-additive HFQ roll offsets
//! from `cme_roll.roll_daily` (single canonical overlay rule) and delivered
//! `baseline_data_1min` Parquet closing prices, and writes `cme_roll.hfq_offsets`.

use anyhow::{Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use cme_roll::{
    contract::{exchange_of_product, CME_GROUP_PRODUCTS},
    hfq_offsets::{compute_causal_offsets, load_product_baseline_closes, RollDayInput},
    ibkr_delivery::{validate_schema_name, DEFAULT_DATABASE_URL, DEFAULT_SCHEMA},
};
use sqlx::{postgres::PgPoolOptions, AssertSqlSafe, PgPool};
use std::path::PathBuf;

const HFQ_OFFSETS_SQL: &str = include_str!("../../sql/hfq_offsets.sql");

#[derive(Parser)]
#[command(
    about = "Compute strictly causal forward-additive HFQ roll offsets into PostgreSQL cme_roll.hfq_offsets"
)]
struct Args {
    /// Root of delivered contract-level baseline_data_1min Parquets (`{EXCHANGE}/{PRODUCT}/{YYYYMMDD}.parquet`).
    #[arg(long)]
    baseline_root: PathBuf,
    /// Products to build (comma-separated; default: all 53 CME Group products).
    #[arg(long, value_delimiter = ',')]
    products: Vec<String>,
    /// Maximum calendar-day lookback before roll effective day when searching for prior close.
    #[arg(long, default_value_t = 30)]
    max_lookback_days: i64,
    /// PostgreSQL URL.
    #[arg(long)]
    database_url: Option<String>,
    /// Target PostgreSQL schema (default: cme_roll).
    #[arg(long, default_value = DEFAULT_SCHEMA)]
    schema: String,
    /// Optional CSV export path for downstream `cme_baseline_hfq_1min --offsets-csv`.
    #[arg(long)]
    export_csv: Option<PathBuf>,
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

async fn ensure_schema(pool: &PgPool, schema: &str) -> Result<()> {
    let ddl = HFQ_OFFSETS_SQL.replace("cme_roll.", &format!("{schema}."));
    for stmt in ddl.split(';') {
        let s = stmt.trim();
        if s.is_empty() {
            continue;
        }
        sqlx::query(AssertSqlSafe(s.to_string()))
            .execute(pool)
            .await
            .with_context(|| format!("DDL failed: {s}"))?;
    }
    Ok(())
}

async fn load_roll_daily(pool: &PgPool, schema: &str, product: &str) -> Result<Vec<RollDayInput>> {
    let sql = format!(
        "SELECT trading_day, long_contract, long_ric, long_action \
         FROM {schema}.roll_daily WHERE product = $1 ORDER BY trading_day ASC"
    );
    let rows: Vec<(NaiveDate, Option<String>, Option<String>, String)> =
        sqlx::query_as(AssertSqlSafe(sql))
            .bind(product)
            .fetch_all(pool)
            .await?;
    Ok(rows
        .into_iter()
        .map(|(trading_day, contract, ric, action)| RollDayInput {
            trading_day,
            contract,
            ric,
            action,
        })
        .collect())
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Args::parse();
    validate_schema_name(&args.schema)?;
    let url = resolve_database_url(args.database_url.as_deref());
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await?;
    ensure_schema(&pool, &args.schema).await?;

    let products: Vec<String> = if args.products.is_empty() {
        CME_GROUP_PRODUCTS
            .iter()
            .map(|(p, _)| (*p).to_string())
            .collect()
    } else {
        args.products
            .iter()
            .map(|p| p.trim().to_ascii_uppercase())
            .collect()
    };

    let mut total_rows = 0usize;
    let mut total_rolls = 0usize;
    let mut total_unbridged = 0usize;
    let mut csv_writer = if let Some(ref csv_path) = args.export_csv {
        if let Some(parent) = csv_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut w = csv::Writer::from_path(csv_path)?;
        w.write_record([
            "exchange",
            "product",
            "trading_day",
            "contract",
            "ric",
            "segment_id",
            "offset_e9",
        ])?;
        Some(w)
    } else {
        None
    };

    for product in &products {
        let ex_lower = exchange_of_product(product)
            .with_context(|| format!("unknown CME product {product}"))?;
        let ex_upper = ex_lower.to_ascii_uppercase();
        let roll_days = load_roll_daily(&pool, &args.schema, product).await?;
        if roll_days.is_empty() {
            eprintln!(
                "WARN product={product} has 0 rows in {}.roll_daily",
                args.schema
            );
            continue;
        }
        let closes = load_product_baseline_closes(
            &args.baseline_root,
            &ex_upper,
            product,
            &roll_days,
            args.max_lookback_days,
        )?;
        let offsets = compute_causal_offsets(&roll_days, &closes, args.max_lookback_days);

        let rolls = offsets.iter().filter(|r| r.gap_delta_e9.is_some()).count();
        let fallback = offsets
            .iter()
            .filter(|r| r.ref_source.as_deref() == Some("fallback_latest_prior_close"))
            .count();
        let unbridged = offsets
            .iter()
            .filter(|r| {
                r.ref_source
                    .as_deref()
                    .is_some_and(|s| s.starts_with("unbridged"))
            })
            .count();

        let mut tx = pool.begin().await?;
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM {}.hfq_offsets WHERE product = $1",
            args.schema
        )))
        .bind(product)
        .execute(&mut *tx)
        .await?;

        let insert_sql = format!(
            "INSERT INTO {}.hfq_offsets \
             (product, trading_day, contract, ric, segment_id, offset_e9, roll_event, \
              ref_day, ref_price_old_e9, ref_price_new_e9, gap_delta_e9, ref_source) \
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
            args.schema
        );
        for r in &offsets {
            sqlx::query(AssertSqlSafe(insert_sql.clone()))
                .bind(product)
                .bind(r.trading_day)
                .bind(&r.contract)
                .bind(&r.ric)
                .bind(r.segment_id)
                .bind(r.offset_e9)
                .bind(&r.roll_event)
                .bind(r.ref_day)
                .bind(r.ref_price_old_e9)
                .bind(r.ref_price_new_e9)
                .bind(r.gap_delta_e9)
                .bind(&r.ref_source)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;

        if let Some(w) = csv_writer.as_mut() {
            for r in &offsets {
                w.write_record([
                    ex_upper.as_str(),
                    product.as_str(),
                    &r.trading_day.to_string(),
                    r.contract.as_deref().unwrap_or(""),
                    r.ric.as_deref().unwrap_or(""),
                    &r.segment_id.to_string(),
                    &r.offset_e9.to_string(),
                ])?;
            }
        }

        total_rows += offsets.len();
        total_rolls += rolls;
        total_unbridged += unbridged;
        eprintln!(
            "hfq_offsets product={product:<4} ex={ex_upper:<5} days={} close_days={} rolls={} fallback={} unbridged={}",
            offsets.len(),
            closes.len(),
            rolls,
            fallback,
            unbridged
        );
    }

    if let Some(mut w) = csv_writer {
        w.flush()?;
    }

    println!(
        "cme-roll-hfq-offsets complete: products={} rows={} bridged_rolls={} unbridged={}",
        products.len(),
        total_rows,
        total_rolls,
        total_unbridged
    );
    Ok(())
}
