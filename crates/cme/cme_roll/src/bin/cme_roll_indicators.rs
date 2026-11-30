//! Daily roll indicators (docs/cme_roll.md section 1A) for the 15 roll products, 2020 on:
//! per contract and CME trade date, volume / trades from the delivered `kline.parquet` and
//! the L2 top-5 depth over TRADING minutes from `l2_250ms.parquet`, written to PostgreSQL
//! `market_metadata.cme_roll.daily_indicators` (schema `sql/cme_roll.sql`; only this schema).
//!
//! Read-only on the delivery disk. Contracts are found by directory name
//! (`<exchange>/<UTC year>/<RIC>`, outright RICs of the product root). A contract is written
//! as one transaction (its old rows deleted first), so a rerun gives the same table.
//! Fixed budget: `--workers` (at most `limits::AGGREGATION_WORKERS`) read and aggregate, one
//! connection writes; files are read one at a time per worker, only the needed columns.
use anyhow::{bail, ensure, Context, Result};
use arrow_array::{Array, Float64Array, StringArray, UInt32Array, UInt64Array};
use chrono::{NaiveDate, NaiveTime};
use clap::Parser;
use cme_roll::{
    contract::{parse_ric, Month},
    indicators::{Accumulator, Book, Minute},
};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use sqlx::postgres::PgPoolOptions;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    path::{Path, PathBuf},
    sync::{mpsc, Mutex},
};

const METHOD: &str = "cme_roll_indicators_v1";
const AGGREGATION_WORKERS: usize = 2; // lseg_delivery::limits::AGGREGATION_WORKERS

/// The 15 roll products (CL deferred) and their exchange directory.
const PRODUCTS: [(&str, &str); 15] = [
    ("ES", "cme"),
    ("NQ", "cme"),
    ("RTY", "cme"),
    ("YM", "cbot"),
    ("URO", "cme"),
    ("JY", "cme"),
    ("GC", "comex"),
    ("SI", "comex"),
    ("HG", "comex"),
    ("TU", "cbot"),
    ("FV", "cbot"),
    ("TY", "cbot"),
    ("TN", "cbot"),
    ("US", "cbot"),
    ("AUL", "cbot"),
];

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "/mnt/nfs/30.100_cta_data/lseg")]
    delivery: PathBuf,
    /// Default: all 15.
    #[arg(long, value_delimiter = ',')]
    products: Vec<String>,
    #[arg(long, default_value_t = 2020)]
    from_year: i32,
    #[arg(long, default_value_t = 2026)]
    to_year: i32,
    #[arg(long, default_value_t = AGGREGATION_WORKERS)]
    workers: usize,
    /// Default: $LSEG_OI_DATABASE_URL (the market_metadata socket URL).
    #[arg(long)]
    database_url: Option<String>,
    /// Only list the contracts and day directories.
    #[arg(long)]
    dry_run: bool,
}

/// One contract: its RIC directories (`<exchange>/<year>/<RIC>`), oldest first.
struct Contract {
    product: String,
    month: Month,
    dirs: Vec<(String, PathBuf)>,
}

fn contracts(a: &Args) -> Result<Vec<Contract>> {
    let mut out: BTreeMap<(String, Month), Vec<(String, PathBuf)>> = BTreeMap::new();
    for (p, ex) in PRODUCTS {
        if !a.products.is_empty() && !a.products.iter().any(|x| x == p) {
            continue;
        }
        for y in a.from_year..=a.to_year {
            let dir = a.delivery.join(ex).join(y.to_string());
            let Ok(rd) = std::fs::read_dir(&dir) else {
                continue;
            };
            for e in rd {
                let e = e?;
                let ric = e.file_name().to_string_lossy().into_owned();
                // the contract seen in its first data month decides a one-digit year
                let Some(first) = days_of(&e.path())?.into_iter().next() else {
                    continue;
                };
                if let Some(m) = parse_ric(p, &ric, Month::of(first)) {
                    out.entry((p.to_string(), m))
                        .or_default()
                        .push((ric, e.path()));
                }
            }
        }
    }
    Ok(out
        .into_iter()
        .map(|((product, month), mut dirs)| {
            dirs.sort_by(|a, b| a.1.cmp(&b.1));
            Contract {
                product,
                month,
                dirs,
            }
        })
        .collect())
}

fn days_of(dir: &Path) -> Result<Vec<NaiveDate>> {
    let mut days: Vec<NaiveDate> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| NaiveDate::parse_from_str(&e.file_name().to_string_lossy(), "%Y%m%d").ok())
        .collect();
    days.sort();
    Ok(days)
}

fn reader(
    path: &Path,
    cols: &[&str],
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let b = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path).with_context(|| format!("open {}", path.display()))?,
    )?;
    let schema = b.parquet_schema();
    let idx: Vec<usize> = cols
        .iter()
        .map(|c| {
            (0..schema.num_columns())
                .find(|i| schema.column(*i).name() == *c)
                .with_context(|| format!("{} lacks column {c}", path.display()))
        })
        .collect::<Result<_>>()?;
    let mask = ProjectionMask::leaves(schema, idx);
    Ok(b.with_projection(mask).with_batch_size(65_536).build()?)
}

fn col<'a, T: 'static>(b: &'a arrow_array::RecordBatch, name: &str) -> Result<&'a T> {
    b.column_by_name(name)
        .with_context(|| format!("column {name}"))?
        .as_any()
        .downcast_ref::<T>()
        .with_context(|| format!("column {name} type"))
}

fn minutes(path: &Path) -> Result<Vec<Minute>> {
    let mut out = Vec::with_capacity(1440);
    for b in reader(path, &["ts_utc_ns", "volume", "trade_count", "status"])? {
        let b = b?;
        let ts = col::<UInt64Array>(&b, "ts_utc_ns")?;
        let vol = col::<UInt64Array>(&b, "volume")?;
        let tc = col::<UInt64Array>(&b, "trade_count")?;
        let st = col::<StringArray>(&b, "status")?;
        for i in 0..b.num_rows() {
            out.push(Minute {
                ts_ns: ts.value(i) as i64,
                trading: !st.is_null(i) && st.value(i) == "TRADING",
                volume: if vol.is_null(i) { 0 } else { vol.value(i) },
                trades: if tc.is_null(i) { 0 } else { tc.value(i) },
            });
        }
    }
    Ok(out)
}

fn books(path: &Path) -> Result<Vec<Book>> {
    let sizes: Vec<String> = (1..=5)
        .flat_map(|l| [format!("l{l}_bid_size"), format!("l{l}_ask_size")])
        .collect();
    let mut cols: Vec<&str> = vec!["ts_utc_ns", "l1_bid", "l1_ask"];
    cols.extend(sizes.iter().map(String::as_str));
    let mut out = Vec::new();
    for b in reader(path, &cols)? {
        let b = b?;
        let ts = col::<UInt64Array>(&b, "ts_utc_ns")?;
        let bid = col::<Float64Array>(&b, "l1_bid")?;
        let ask = col::<Float64Array>(&b, "l1_ask")?;
        let sz: Vec<&UInt32Array> = sizes
            .iter()
            .map(|n| col::<UInt32Array>(&b, n))
            .collect::<Result<_>>()?;
        for i in 0..b.num_rows() {
            let depth: f64 = sz
                .iter()
                .map(|a| if a.is_null(i) { 0.0 } else { a.value(i) as f64 })
                .sum();
            let spread = (!bid.is_null(i) && !ask.is_null(i)).then(|| ask.value(i) - bid.value(i));
            out.push(Book {
                ts_ns: ts.value(i) as i64,
                depth,
                spread,
            });
        }
    }
    Ok(out)
}

struct Row {
    ric: String,
    date: NaiveDate,
    v: cme_roll::indicators::DayValues,
}

struct Done {
    product: String,
    month: Month,
    rows: Vec<Row>,
    days: usize,
    l2_days: usize,
    duplicate_days: Vec<String>,
}

fn aggregate(c: &Contract) -> Result<Done> {
    let mut acc = Accumulator::default();
    let mut owner: BTreeMap<NaiveDate, String> = BTreeMap::new();
    let mut seen: BTreeSet<NaiveDate> = BTreeSet::new();
    let (mut days, mut l2_days, mut dup) = (0, 0, Vec::new());
    // (day, ric, dir) over every RIC directory of the contract, in day order
    let mut all: Vec<(NaiveDate, String, PathBuf)> = Vec::new();
    for (ric, dir) in &c.dirs {
        for d in days_of(dir)? {
            all.push((d, ric.clone(), dir.join(d.format("%Y%m%d").to_string())));
        }
    }
    all.sort();
    for (d, ric, dir) in all {
        if !seen.insert(d) {
            // the same delivery month under two RIC names on one day: never counted twice
            dup.push(format!("{ric} {d}"));
            continue;
        }
        let k = dir.join("kline.parquet");
        if !k.exists() {
            continue;
        }
        let mins = minutes(&k)?;
        let l2 = dir.join("l2_250ms.parquet");
        let bk = if l2.exists() { Some(books(&l2)?) } else { None };
        days += 1;
        l2_days += bk.is_some() as usize;
        let start = d
            .and_time(NaiveTime::MIN)
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap();
        acc.day(start, &mins, bk.as_deref());
        for m in &mins {
            owner
                .entry(cme_roll::indicators::trade_date(m.ts_ns))
                .or_insert_with(|| ric.clone());
        }
    }
    let rows = acc
        .dates
        .into_iter()
        // a date without a session (Friday 17:00 CT onwards counts toward Saturday)
        .filter(|(_, v)| v.trading_minutes > 0 || v.volume > 0)
        .map(|(date, v)| Row {
            ric: owner.get(&date).cloned().unwrap_or_default(),
            date,
            v,
        })
        .collect();
    Ok(Done {
        product: c.product.clone(),
        month: c.month,
        rows,
        days,
        l2_days,
        duplicate_days: dup,
    })
}

async fn write(pool: &sqlx::PgPool, d: &Done) -> Result<()> {
    let mut tx = pool.begin().await?;
    let month = d.month.to_string();
    sqlx::query("DELETE FROM cme_roll.daily_indicators WHERE product = $1 AND contract_month = $2")
        .bind(&d.product)
        .bind(&month)
        .execute(&mut *tx)
        .await?;
    for chunk in d.rows.chunks(5_000) {
        let col = |f: &dyn Fn(&Row) -> i64| chunk.iter().map(f).collect::<Vec<i64>>();
        let colf =
            |f: &dyn Fn(&Row) -> Option<f64>| chunk.iter().map(f).collect::<Vec<Option<f64>>>();
        sqlx::query(
            "INSERT INTO cme_roll.daily_indicators (product, contract_month, ric, trade_date, volume, trades, \
             trading_minutes, l2_seconds, depth_twa, l2_updates, spread_twa, method) \
             SELECT $1, $2, r, t, v, n, m::int, s, dp, u, sp, $3 FROM UNNEST($4::text[], $5::date[], $6::int8[], \
             $7::int8[], $8::int8[], $9::float8[], $10::float8[], $11::int8[], $12::float8[]) AS x(r, t, v, n, m, s, dp, u, sp)",
        )
        .bind(&d.product)
        .bind(&month)
        .bind(METHOD)
        .bind(chunk.iter().map(|r| r.ric.clone()).collect::<Vec<String>>())
        .bind(chunk.iter().map(|r| r.date).collect::<Vec<NaiveDate>>())
        .bind(col(&|r| r.v.volume as i64))
        .bind(col(&|r| r.v.trades as i64))
        .bind(col(&|r| r.v.trading_minutes as i64))
        .bind(chunk.iter().map(|r| r.v.l2_seconds()).collect::<Vec<f64>>())
        .bind(colf(&|r| r.v.depth_twa()))
        .bind(col(&|r| r.v.l2_updates as i64))
        .bind(colf(&|r| r.v.spread_twa()))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let a = Args::parse();
    ensure!(
        (1..=AGGREGATION_WORKERS).contains(&a.workers),
        "--workers must be 1..={AGGREGATION_WORKERS}"
    );
    for p in &a.products {
        if !PRODUCTS.iter().any(|(x, _)| x == p) {
            bail!("unknown product {p}");
        }
    }
    let list = contracts(&a)?;
    log::info!("{} contracts", list.len());
    if a.dry_run {
        for c in &list {
            let n: usize = c
                .dirs
                .iter()
                .map(|(_, d)| days_of(d).map(|v| v.len()).unwrap_or(0))
                .sum();
            println!(
                "{} {} {} {n}",
                c.product,
                c.month,
                c.dirs
                    .iter()
                    .map(|(r, _)| r.as_str())
                    .collect::<Vec<_>>()
                    .join("+")
            );
        }
        return Ok(());
    }
    let url = match &a.database_url {
        Some(u) => u.clone(),
        None => std::env::var("LSEG_OI_DATABASE_URL")
            .context("--database-url or LSEG_OI_DATABASE_URL")?,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let pool = rt.block_on(PgPoolOptions::new().max_connections(1).connect(&url))?;
    rt.block_on(sqlx::raw_sql(include_str!("../../sql/cme_roll.sql")).execute(&pool))?;
    let queue = Mutex::new(list.iter().collect::<std::collections::VecDeque<_>>());
    let (tx, rx) = mpsc::sync_channel::<Result<Done>>(4);
    let total = list.len();
    std::thread::scope(|s| -> Result<()> {
        for _ in 0..a.workers {
            let tx = tx.clone();
            let queue = &queue;
            s.spawn(move || loop {
                let Some(c) = queue.lock().unwrap().pop_front() else {
                    return;
                };
                let r = aggregate(c).with_context(|| format!("{} {}", c.product, c.month));
                if tx.send(r).is_err() {
                    return;
                }
            });
        }
        drop(tx);
        let (mut n, mut rows) = (0usize, 0usize);
        for r in rx {
            let d = r?;
            rt.block_on(write(&pool, &d))?;
            n += 1;
            rows += d.rows.len();
            if !d.duplicate_days.is_empty() {
                log::warn!(
                    "{} {}: {} days under a second RIC name skipped: {}",
                    d.product,
                    d.month,
                    d.duplicate_days.len(),
                    d.duplicate_days
                        .iter()
                        .take(5)
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            log::info!(
                "[{n}/{total}] {} {}: {} trade dates, {} days, {} with L2",
                d.product,
                d.month,
                d.rows.len(),
                d.days,
                d.l2_days
            );
        }
        log::info!("{n} contracts, {rows} rows");
        Ok(())
    })
}
