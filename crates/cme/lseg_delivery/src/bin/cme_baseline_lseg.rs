//! `cme_baseline_lseg`: Unified CME Group (53 products) contract-level `baseline_data_1min`
//! builder reading 100% from delivered NFS Parquets (`/mnt/nfs/30.100_cta_data/lseg/`),
//! `WitnessStore` (`correction_policy_version=1`), and PostgreSQL (`cme_research_product_multipliers`
//! + `cme_roll.roll_daily`).
//!
//! - Exact 84-column `baseline_data_1min` schema (ZSTD Parquet, sorted by `(ts, contract_id, ric)`).
//! - Minute grid: Chicago trading day `[T-1 17:00 CT, T 17:00 CT)` using `kline.parquet` status
//!   when present and standard CME Globex session windows on status-absent historical days (2020).
//! - Trades: `trade.parquet` netted with `correction_policy_version=1`, default strictly-causal
//!   `Publication` time basis (`ts_utc_ns`).
//! - Special prints: `special.parquet` (`KIND_CME_SPECIAL = 2` -> `special_count`, `special_volume`).
//! - L2 book: `l2_250ms.parquet` right-closed snapshot at `ts + 60s`, carried within continuous
//!   segments; never drops a trading minute when L2 is absent.
//! - Size buckets (unique canonical rule = 口径 B): previous calendar month dominant-contract-by-day
//!   (`cme_roll.roll_daily.long_contract`) merged printable trade amounts linear P50/P90, persisted
//!   to `<thresholds_dir>/<YYYYMM>/<PRODUCT>.json`. Strictly causal (no future lookahead).

use anyhow::{bail, Context, Result};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use chrono::{Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Weekday};
use chrono_tz::America::Chicago;
use clap::Parser;
use cme_roll::contract::{exchange_of_product, parse_ric, Month, CME_GROUP_PRODUCTS};
use cme_roll::ibkr_delivery::DEFAULT_DATABASE_URL;
use cme_roll::indicators::ExchangeSession;
use cme_tas_replay::baseline_1min::{
    build_minutes_lseg, BaselineMinute, BaselineSpecial, BaselineTrade, Book10, SizeThresholds,
    BASELINE_DEPTH_LEVELS,
};
use cme_tas_replay::trade_timing::{bar_time, TimeBasis};
use cme_tas_replay::{AGGRESSOR_IMPLIED, MISSING_PRICE, MISSING_VOLUME, PRICE_SCALE};
use lseg_delivery::native_kline::netting::{
    self, Candidate, Insertion, Patch, PatchAction, WitnessStore,
};
use mimalloc::MiMalloc;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, SqliteConnection};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const DEFAULT_LSEG_ROOT: &str = "/mnt/nfs/30.100_cta_data/lseg";
const DEFAULT_CATALOG: &str = "/mnt/nfs/30.100_cta_data/lseg/meta/catalog.sqlite";
const DEFAULT_WITNESSES: &str =
    "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/artifacts/tas_trade_witnesses_20261110";
const DEFAULT_THRESHOLDS: &str =
    "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/size_thresholds/dominant_by_day";
const NS_PER_SEC: u64 = 1_000_000_000;

#[derive(Parser, Debug)]
#[command(name = "cme_baseline_lseg")]
struct Args {
    #[arg(long, default_value = DEFAULT_LSEG_ROOT)]
    lseg_root: PathBuf,
    #[arg(long, default_value = DEFAULT_CATALOG)]
    catalog: PathBuf,
    #[arg(long, default_value = DEFAULT_WITNESSES)]
    witnesses: PathBuf,
    #[arg(long)]
    database_url: Option<String>,
    #[arg(long)]
    output_root: PathBuf,
    #[arg(long, default_value = DEFAULT_THRESHOLDS)]
    thresholds_dir: PathBuf,
    /// Comma-separated product list; omit for all 53 CME Group products.
    #[arg(long, value_delimiter = ',')]
    products: Vec<String>,
    /// Inclusive start Chicago trading day.
    #[arg(long, default_value = "2020-01-02")]
    start: NaiveDate,
    /// Exclusive end Chicago trading day.
    #[arg(long, default_value = "2026-12-01")]
    end: NaiveDate,
    /// Trade timestamp basis (`publication` = strictly causal default).
    #[arg(long, value_enum, default_value_t = TimeBasis::Publication)]
    time_basis: TimeBasis,
    /// Number of parallel product workers (<= 16 recommended for NFS/HDD I/O).
    #[arg(long, default_value_t = 8)]
    workers: usize,
    /// Overwrite existing output Parquets (default: skip existing days cleanly).
    #[arg(long)]
    overwrite: bool,
    /// Read existing monthly size-bucket thresholds without writing/overwriting threshold JSONs
    /// (safe for single-day or partial-month targeted repairs).
    #[arg(long)]
    no_write_thresholds: bool,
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

#[derive(Clone, Debug)]
struct RicDir {
    utc_year: i32,
    ric: String,
    dir: PathBuf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ThresholdRecord {
    rule: String,
    product: String,
    exchange: String,
    target_month: String,
    source_month: String,
    source_days: usize,
    source_contracts: Vec<String>,
    volume_multiple: f64,
    trade_count: usize,
    p50: Option<f64>,
    p90: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    carried_from_month: Option<String>,
}

#[derive(Clone, Debug, Default)]
struct RicNetting {
    /// Starting global row index per UTC date string (`YYYYMMDD`) inside this `(utc_year, ric)`.
    day_offsets: HashMap<String, u64>,
    /// Patches keyed by `(published_ns, global_row_idx)`.
    patches: HashMap<(u64, u64), Patch>,
    insertions: Vec<Insertion>,
}

/// Convert Chicago local `(date, h, m)` to UTC epoch seconds, resolving DST unambiguously.
fn chicago_to_utc_sec(date: NaiveDate, hour: u32, min: u32) -> Result<i64> {
    let dt = date.and_time(NaiveTime::from_hms_opt(hour, min, 0).context("invalid time")?);
    let local = Chicago
        .from_local_datetime(&dt)
        .earliest()
        .or_else(|| Chicago.from_local_datetime(&dt).latest())
        .with_context(|| format!("cannot resolve Chicago time {dt}"))?;
    Ok(local.timestamp())
}

/// Trading day `T` in UTC seconds: `[T-1 17:00 CT, T 17:00 CT)`, or the 24/7 session of a cryptocurrency.
fn chicago_trading_day_bounds(product: &str, day: NaiveDate) -> Result<(i64, i64)> {
    let session = ExchangeSession::for_product(product, "cme");
    let sec = NS_PER_SEC as i64;
    Ok((
        session.session_open_ns(day) / sec,
        session.session_end_ns(day) / sec,
    ))
}

/// Standard CME Globex trading session windows `[start_sec, end_sec)` (end exclusive)
/// for one Chicago trading day `T`.
fn standard_session_windows(product: &str, day: NaiveDate) -> Result<Vec<(i64, i64)>> {
    let prev = day - Duration::days(1);
    if ExchangeSession::for_product(product, "cme").is_continuous(day) {
        // 24/7: everything but the Saturday maintenance (02:00-04:00 CT)
        let (start, end) = chicago_trading_day_bounds(product, day)?;
        let mut out = Vec::new();
        let mut from = start;
        for d in utc_dates_covering(start, end)? {
            if d.weekday() == Weekday::Sat {
                out.push((from, chicago_to_utc_sec(d, 2, 0)?));
                from = chicago_to_utc_sec(d, 4, 0)?;
            }
        }
        out.push((from, end));
        return Ok(out);
    }
    match product {
        // CBOT Grains & Oilseeds: 19:00–07:45 CT + 08:30–13:20 CT
        "C" | "S" | "W" | "KW" | "BO" | "SM" => Ok(vec![
            (
                chicago_to_utc_sec(prev, 19, 0)?,
                chicago_to_utc_sec(day, 7, 45)?,
            ),
            (
                chicago_to_utc_sec(day, 8, 30)?,
                chicago_to_utc_sec(day, 13, 20)?,
            ),
        ]),
        // CME Livestock: 08:30–13:05 CT
        "LH" | "FC" => Ok(vec![(
            chicago_to_utc_sec(day, 8, 30)?,
            chicago_to_utc_sec(day, 13, 5)?,
        )]),
        // Standard 23h CME Globex: 17:00 CT prev day – 16:00 CT trading day
        _ => Ok(vec![(
            chicago_to_utc_sec(prev, 17, 0)?,
            chicago_to_utc_sec(day, 16, 0)?,
        )]),
    }
}

fn utc_dates_covering(start_sec: i64, end_sec: i64) -> Result<Vec<NaiveDate>> {
    let d0 = chrono::DateTime::from_timestamp(start_sec, 0)
        .context("bad start_sec")?
        .date_naive();
    let d1 = chrono::DateTime::from_timestamp((end_sec - 1).max(start_sec), 0)
        .context("bad end_sec")?
        .date_naive();
    let mut out = Vec::new();
    let mut cur = d0;
    while cur <= d1 {
        out.push(cur);
        cur += Duration::days(1);
    }
    Ok(out)
}

#[derive(Default, Clone, Copy)]
struct MinuteStatus {
    has_trading: bool,
    has_partial: bool,
    has_closed: bool,
    has_trade: bool,
}

/// Group sorted minute timestamps (UTC seconds) into contiguous inclusive `(start, end)` segments.
fn contiguous_segments(minutes: &[i64]) -> Vec<(i64, i64)> {
    let mut segs = Vec::new();
    let mut iter = minutes.iter().copied();
    let Some(first) = iter.next() else {
        return segs;
    };
    let mut seg_start = first;
    let mut seg_end = first;
    for m in iter {
        if m == seg_end + 60 {
            seg_end = m;
        } else {
            segs.push((seg_start, seg_end));
            seg_start = m;
            seg_end = m;
        }
    }
    segs.push((seg_start, seg_end));
    segs
}

/// Minimum distinct traded minutes inside a `standard_session_windows` stuck-status run
/// (`HALTED` / `SCHEDULED_CLOSED`) required to treat the run as a live session where LSEG
/// dropped the `RESUME`/`OPEN` status transition (e.g. 2024-10-23 CBOT Treasuries,
/// 2025-11-28 Black Friday CME outage, 2026-06-01 BTC). Isolated 1–4 minute post-close
/// settlement prints never trigger recovery.
const STUCK_STATUS_MIN_TRADED_MINS: usize = 5;

/// Silent gap threshold (seconds) separating distinct trading clusters inside a stuck-status run
/// so genuine multi-hour halts stay excluded while quiet 0-volume minutes inside an active session
/// remain continuous.
const STUCK_STATUS_BREAK_GAP_SEC: i64 = 30 * 60;

/// Derive product-level open minute segments for one Chicago trading day from `kline.parquet`
/// status observations + standard CME Globex session windows fallback (for 2020 `UNKNOWN` days)
/// + automatic stuck-status self-healing when LSEG misses a `RESUME`/`OPEN` status message.
fn derive_day_segments(
    product: &str,
    day: NaiveDate,
    day_start_sec: i64,
    day_end_sec: i64,
    minute_flags: &BTreeMap<i64, MinuteStatus>,
) -> Result<Vec<(i64, i64)>> {
    let std_windows = standard_session_windows(product, day)?;
    let in_std = |m: i64| std_windows.iter().any(|&(a, b)| m >= a && m < b);
    let any_trading = minute_flags.values().any(|s| s.has_trading);
    let any_trade = minute_flags.values().any(|s| s.has_trade);

    if !any_trading && !any_trade {
        return Ok(Vec::new());
    }

    let mut kept_set = BTreeSet::new();
    if any_trading {
        let mut m = day_start_sec;
        while m < day_end_sec {
            let st = minute_flags.get(&m).copied().unwrap_or_default();
            let open_edge_unknown = m == day_start_sec
                && !st.has_closed
                && minute_flags.get(&(m + 60)).is_some_and(|n| n.has_trading);
            let keep = st.has_trading
                || (st.has_partial && (st.has_trade || in_std(m)))
                || (!st.has_closed && st.has_trade)
                || open_edge_unknown;
            if keep {
                kept_set.insert(m);
            }
            m += 60;
        }

        // Self-heal stuck `HALTED`/`SCHEDULED_CLOSED` intervals inside standard session windows
        // where sustained trading proves the market was open despite a missing LSEG status flip.
        for &(w_start, w_end) in &std_windows {
            let mut clusters: Vec<Vec<i64>> = Vec::new();
            let mut m = w_start.max(day_start_sec);
            let lim = w_end.min(day_end_sec);
            while m < lim {
                if !kept_set.contains(&m) && minute_flags.get(&m).is_some_and(|s| s.has_trade) {
                    match clusters.last_mut() {
                        Some(cur) if m - *cur.last().unwrap() < STUCK_STATUS_BREAK_GAP_SEC => {
                            cur.push(m);
                        }
                        _ => clusters.push(vec![m]),
                    }
                }
                m += 60;
            }
            let total_unkept_traded: usize = clusters.iter().map(Vec::len).sum();
            if total_unkept_traded >= STUCK_STATUS_MIN_TRADED_MINS {
                for cluster in clusters {
                    let first = *cluster.first().unwrap();
                    let last = *cluster.last().unwrap();
                    let mut cm = first;
                    while cm <= last {
                        kept_set.insert(cm);
                        cm += 60;
                    }
                }
            }
        }
    } else {
        // Status-absent day (e.g. 2020 where all kline rows have status='UNKNOWN').
        // Keep each standard window if the window has trades (or it's the only window),
        // plus any minute with actual trades so no print is ever dropped.
        let active_windows: Vec<(i64, i64)> = if std_windows.len() > 1 {
            std_windows
                .iter()
                .copied()
                .filter(|&(a, b)| minute_flags.range(a..b).any(|(_, s)| s.has_trade))
                .collect()
        } else {
            std_windows.clone()
        };
        let mut m = day_start_sec;
        while m < day_end_sec {
            let st = minute_flags.get(&m).copied().unwrap_or_default();
            let in_active_win = active_windows.iter().any(|&(a, b)| m >= a && m < b);
            if in_active_win || st.has_trade {
                kept_set.insert(m);
            }
            m += 60;
        }
    }
    let kept: Vec<i64> = kept_set.into_iter().collect();
    Ok(contiguous_segments(&kept))
}

/// Fast O(N) exact linear-interpolated percentile (matching NumPy default & `linear_percentile`).
fn fast_linear_percentile(values: &mut [f64], percentile: f64) -> Option<f64> {
    if values.is_empty() || !(0.0..=1.0).contains(&percentile) {
        return None;
    }
    if values.len() == 1 {
        return Some(values[0]);
    }
    let cmp = |a: &f64, b: &f64| a.total_cmp(b);
    let pos = percentile * (values.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    values.select_nth_unstable_by(lo, cmp);
    let v_lo = values[lo];
    if lo == hi {
        return Some(v_lo);
    }
    let v_hi = values[hi..].iter().copied().min_by(cmp).unwrap_or(v_lo);
    let w = pos - lo as f64;
    Some(v_lo * (1.0 - w) + v_hi * w)
}

fn next_month(year: i32, month: u32) -> (i32, u32) {
    if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    }
}

fn prev_month(year: i32, month: u32) -> (i32, u32) {
    if month == 1 {
        (year - 1, 12)
    } else {
        (year, month - 1)
    }
}

fn threshold_path(dir: &Path, target_year: i32, target_month: u32, product: &str) -> PathBuf {
    dir.join(format!("{target_year:04}{target_month:02}"))
        .join(format!("{product}.json"))
}

fn load_threshold_file(path: &Path) -> Result<Option<ThresholdRecord>> {
    if !path.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(path).with_context(|| format!("read {}", path.display()))?;
    let rec: ThresholdRecord =
        serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))?;
    Ok(Some(rec))
}

fn save_threshold_file(path: &Path, rec: &ThresholdRecord) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(rec)?)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Read `kline.parquet` status & volume flags inside `[day_start_sec, day_end_sec)`.
fn scan_kline_file(
    path: &Path,
    day_start_sec: i64,
    day_end_sec: i64,
    flags: &mut BTreeMap<i64, MinuteStatus>,
) -> Result<bool> {
    if !path.is_file() {
        return Ok(false);
    }
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("kline metadata {}", path.display()))?;
    let schema = builder.schema().clone();
    let ts_i = schema.index_of("ts_utc_ns")?;
    let vol_i = schema.index_of("volume")?;
    let st_i = schema.index_of("status")?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [ts_i, vol_i, st_i]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(8192)
        .build()?;
    let mut had_volume = false;
    for batch in reader {
        let batch = batch?;
        let ts_arr = batch
            .column_by_name("ts_utc_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("kline ts_utc_ns not UInt64")?;
        let vol_arr = batch
            .column_by_name("volume")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("kline volume not UInt64")?;
        let st_arr = batch
            .column_by_name("status")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .context("kline status not Utf8")?;
        for i in 0..batch.num_rows() {
            let m = (ts_arr.value(i) / NS_PER_SEC) as i64;
            if m < day_start_sec || m >= day_end_sec {
                continue;
            }
            let vol = vol_arr.value(i);
            let st = st_arr.value(i);
            let entry = flags.entry(m).or_default();
            if vol > 0 {
                entry.has_trade = true;
                had_volume = true;
            }
            match st {
                "TRADING" => entry.has_trading = true,
                "PARTIAL" => entry.has_partial = true,
                "SCHEDULED_CLOSED" | "HALTED" | "EXPIRED" => entry.has_closed = true,
                _ => {}
            }
        }
    }
    Ok(had_volume)
}

/// Build `correction_policy_version=1` netting ledger for one `(utc_year, ric)` using `trade.parquet`
/// and `WitnessStore`. Only called for the tiny subset of RICs that have witnesses.
fn build_ric_netting(ric_dir: &Path, witnesses: &[netting::Witness]) -> Result<RicNetting> {
    let mut targets: HashSet<(i64, i64)> = HashSet::new();
    let mut max_pub = 0u64;
    for w in witnesses {
        if w.kind == netting::Kind::Correction {
            max_pub = max_pub.max(w.published_ns);
            if let (Some(p), Some(v)) = (w.original_price, w.original_volume) {
                targets.insert((p, v));
            }
            if let (Some(p), Some(v)) = (w.price, w.volume) {
                targets.insert((p, v));
            }
        }
    }
    let mut day_dirs: Vec<(String, PathBuf)> = Vec::new();
    if ric_dir.is_dir() {
        for e in fs::read_dir(ric_dir)? {
            let e = e?;
            if !e.file_type()?.is_dir() {
                continue;
            }
            let name = e.file_name().to_string_lossy().into_owned();
            if name.len() == 8 && name.bytes().all(|b| b.is_ascii_digit()) {
                let tp = e.path().join("trade.parquet");
                if tp.is_file() {
                    day_dirs.push((name, tp));
                }
            }
        }
    }
    day_dirs.sort_by(|a, b| a.0.cmp(&b.0));

    let mut day_offsets = HashMap::new();
    let mut candidates = Vec::new();
    let mut seq = 0u64;
    for (day_str, tp) in day_dirs {
        day_offsets.insert(day_str, seq);
        let file = File::open(&tp)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = builder.schema().clone();
        let ts_i = schema.index_of("ts_utc_ns")?;
        let hms_i = schema.index_of("exch_hms_ns")?;
        let p_i = schema.index_of("price")?;
        let v_i = schema.index_of("volume")?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), [ts_i, hms_i, p_i, v_i]);
        let reader = builder
            .with_projection(mask)
            .with_batch_size(65_536)
            .build()?;
        for batch in reader {
            let batch = batch?;
            let ts_arr = batch
                .column_by_name("ts_utc_ns")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let hms_arr = batch
                .column_by_name("exch_hms_ns")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let p_arr = batch
                .column_by_name("price")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let v_arr = batch
                .column_by_name("volume")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                let pub_ns = ts_arr.value(i);
                let price = p_arr.value(i);
                let vol = v_arr.value(i) as i64;
                if pub_ns <= max_pub && targets.contains(&(price, vol)) {
                    let hms = hms_arr.value(i);
                    let ev = netting::event_time(
                        pub_ns,
                        (hms != netting::MISSING_CLOCK).then_some(hms as i64),
                    );
                    candidates.push(Candidate {
                        id: (0, pub_ns, seq),
                        published_ns: pub_ns,
                        event_ns: ev,
                        exch_hms_ns: hms,
                        price,
                        volume: vol,
                    });
                }
                seq += 1;
            }
        }
    }
    let ledger = netting::resolve(&candidates, witnesses);
    let mut patches = HashMap::new();
    for p in ledger.patches {
        patches.insert((p.id.1, p.id.2), p);
    }
    Ok(RicNetting {
        day_offsets,
        patches,
        insertions: ledger.insertions,
    })
}

/// Read netted printable trades from `trade.parquet` for one UTC day, filtering into
/// `[day_start_ns, day_end_ns)` according to `time_basis`.
#[allow(clippy::too_many_arguments)]
fn read_trades_day(
    path: &Path,
    utc_day_str: &str,
    day_start_ns: u64,
    day_end_ns: u64,
    time_basis: TimeBasis,
    netting: Option<&RicNetting>,
    out: &mut Vec<BaselineTrade>,
) -> Result<()> {
    if !path.is_file() {
        return Ok(());
    }
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("trade metadata {}", path.display()))?;
    let schema = builder.schema().clone();
    let ts_i = schema.index_of("ts_utc_ns")?;
    let hms_i = schema.index_of("exch_hms_ns")?;
    let p_i = schema.index_of("price")?;
    let v_i = schema.index_of("volume")?;
    let agg_i = schema.index_of("aggressor")?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [ts_i, hms_i, p_i, v_i, agg_i]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(65_536)
        .build()?;

    let base_seq = netting
        .and_then(|n| n.day_offsets.get(utc_day_str).copied())
        .unwrap_or(0);
    let mut local_idx = 0u64;

    for batch in reader {
        let batch = batch?;
        let ts_arr = batch
            .column_by_name("ts_utc_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let hms_arr = batch
            .column_by_name("exch_hms_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let p_arr = batch
            .column_by_name("price")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let v_arr = batch
            .column_by_name("volume")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let agg_arr = batch
            .column_by_name("aggressor")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();

        for i in 0..batch.num_rows() {
            let seq = base_seq + local_idx;
            local_idx += 1;
            let pub_ns = ts_arr.value(i);
            let hms = hms_arr.value(i);
            let mut price_e9 = p_arr.value(i);
            let mut volume = v_arr.value(i) as i64;
            let agg = agg_arr.value(i);

            if let Some(net) = netting {
                if let Some(patch) = net.patches.get(&(pub_ns, seq)) {
                    match patch.action {
                        PatchAction::Cancel => continue,
                        PatchAction::Replace => {
                            price_e9 = patch.price;
                            volume = patch.volume;
                        }
                    }
                }
            }
            if price_e9 == MISSING_PRICE || volume <= 0 || volume == MISSING_VOLUME as i64 {
                continue;
            }
            let ev_ns = bar_time(pub_ns, hms, time_basis)?;
            if ev_ns < day_start_ns || ev_ns >= day_end_ns {
                continue;
            }
            let price = price_e9 as f64 / PRICE_SCALE as f64;
            if !price.is_finite() {
                continue;
            }
            out.push(BaselineTrade {
                event_ns: ev_ns,
                source_order: seq.to_be_bytes().to_vec(),
                price,
                volume: volume as f64,
                aggressor: agg,
            });
        }
    }
    Ok(())
}

/// Append any netting-inserted trades falling inside `[day_start_ns, day_end_ns)`.
fn append_netting_insertions(
    netting: &RicNetting,
    day_start_ns: u64,
    day_end_ns: u64,
    time_basis: TimeBasis,
    out: &mut Vec<BaselineTrade>,
) -> Result<()> {
    for (idx, ins) in netting.insertions.iter().enumerate() {
        if ins.price == MISSING_PRICE || ins.volume <= 0 {
            continue;
        }
        let ev_ns = bar_time(ins.published_ns, ins.exch_hms_ns, time_basis)?;
        if ev_ns < day_start_ns || ev_ns >= day_end_ns {
            continue;
        }
        let price = ins.price as f64 / PRICE_SCALE as f64;
        if !price.is_finite() {
            continue;
        }
        // Sort after physical prints of the same nanosecond.
        let mut order = Vec::with_capacity(12);
        order.extend_from_slice(&u32::MAX.to_be_bytes());
        order.extend_from_slice(&(idx as u64).to_be_bytes());
        out.push(BaselineTrade {
            event_ns: ev_ns,
            source_order: order,
            price,
            volume: ins.volume as f64,
            aggressor: AGGRESSOR_IMPLIED,
        });
    }
    Ok(())
}

/// Read `special.parquet` (`KIND_CME_SPECIAL = 2`) rows falling inside `[day_start_ns, day_end_ns)`.
fn read_specials_day(
    path: &Path,
    day_start_ns: u64,
    day_end_ns: u64,
    time_basis: TimeBasis,
    out: &mut Vec<BaselineSpecial>,
) -> Result<()> {
    if !path.is_file() {
        return Ok(());
    }
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("special metadata {}", path.display()))?;
    let schema = builder.schema().clone();
    let ts_i = schema.index_of("ts_utc_ns")?;
    let hms_i = schema.index_of("exch_hms_ns")?;
    let v_i = schema.index_of("volume")?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [ts_i, hms_i, v_i]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(65_536)
        .build()?;
    for batch in reader {
        let batch = batch?;
        let ts_arr = batch
            .column_by_name("ts_utc_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let hms_arr = batch
            .column_by_name("exch_hms_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let v_arr = batch
            .column_by_name("volume")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let vol = v_arr.value(i);
            if vol == 0 || vol == MISSING_VOLUME {
                continue;
            }
            let ev_ns = bar_time(ts_arr.value(i), hms_arr.value(i), time_basis)?;
            if ev_ns < day_start_ns || ev_ns >= day_end_ns {
                continue;
            }
            out.push(BaselineSpecial {
                event_ns: ev_ns,
                volume: vol as f64,
            });
        }
    }
    Ok(())
}

/// Read `l2_250ms.parquet` rows in `[window_start_ns, window_end_ns]` into `(ts_utc_ns, Book10)`.
fn read_l2_day(
    path: &Path,
    window_start_ns: u64,
    window_end_ns: u64,
    out: &mut Vec<(u64, Book10)>,
) -> Result<()> {
    if !path.is_file() {
        return Ok(());
    }
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("l2 metadata {}", path.display()))?;
    let schema = builder.schema().clone();
    let mut indices = vec![schema.index_of("ts_utc_ns")?];
    let mut bp_names = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
    let mut bs_names = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
    let mut ap_names = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
    let mut as_names = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
    for lvl in 1..=BASELINE_DEPTH_LEVELS {
        let bp = format!("l{lvl}_bid");
        let bs = format!("l{lvl}_bid_size");
        let ap = format!("l{lvl}_ask");
        let a_s = format!("l{lvl}_ask_size");
        indices.push(schema.index_of(&bp)?);
        indices.push(schema.index_of(&bs)?);
        indices.push(schema.index_of(&ap)?);
        indices.push(schema.index_of(&a_s)?);
        bp_names.push(bp);
        bs_names.push(bs);
        ap_names.push(ap);
        as_names.push(a_s);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(65_536)
        .build()?;
    for batch in reader {
        let batch = batch?;
        let ts_arr = batch
            .column_by_name("ts_utc_ns")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let mut bp_cols = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
        let mut bs_cols = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
        let mut ap_cols = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
        let mut as_cols = Vec::with_capacity(BASELINE_DEPTH_LEVELS);
        for lvl in 0..BASELINE_DEPTH_LEVELS {
            bp_cols.push(
                batch
                    .column_by_name(&bp_names[lvl])
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap(),
            );
            bs_cols.push(
                batch
                    .column_by_name(&bs_names[lvl])
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .unwrap(),
            );
            ap_cols.push(
                batch
                    .column_by_name(&ap_names[lvl])
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap(),
            );
            as_cols.push(
                batch
                    .column_by_name(&as_names[lvl])
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .unwrap(),
            );
        }
        for i in 0..batch.num_rows() {
            let ts = ts_arr.value(i);
            if ts < window_start_ns || ts > window_end_ns {
                continue;
            }
            let mut book = Book10::default();
            for lvl in 0..BASELINE_DEPTH_LEVELS {
                if !bp_cols[lvl].is_null(i) {
                    let v = bp_cols[lvl].value(i);
                    if v.is_finite() {
                        book.bid_prices[lvl] = Some(v);
                    }
                }
                if !bs_cols[lvl].is_null(i) {
                    book.bid_sizes[lvl] = Some(bs_cols[lvl].value(i) as f64);
                }
                if !ap_cols[lvl].is_null(i) {
                    let v = ap_cols[lvl].value(i);
                    if v.is_finite() {
                        book.ask_prices[lvl] = Some(v);
                    }
                }
                if !as_cols[lvl].is_null(i) {
                    book.ask_sizes[lvl] = Some(as_cols[lvl].value(i) as f64);
                }
            }
            if book.valid_any_price() {
                out.push((ts, book));
            }
        }
    }
    Ok(())
}

/// Sample right-closed minute-end `Book10` snapshots (`ts_utc_ns <= (minute + 60) * 1e9`)
/// across all segments using a linear O(N) sweep, resetting state at each segment break.
fn sample_minute_books(
    segments: &[(i64, i64)],
    mut l2_rows: Vec<(u64, Book10)>,
) -> BTreeMap<i64, Book10> {
    let mut books = BTreeMap::new();
    if l2_rows.is_empty() || segments.is_empty() {
        return books;
    }
    l2_rows.sort_by_key(|(ts, _)| *ts);
    let mut cursor = 0usize;
    for &(seg_start, seg_end) in segments {
        // Carry an anchor from up to 60s before segment open (e.g. 16:59:xx CT pre-open book).
        let carry_floor_ns = (seg_start - 60).max(0) as u64 * NS_PER_SEC;
        while cursor < l2_rows.len() && l2_rows[cursor].0 < carry_floor_ns {
            cursor += 1;
        }
        let mut last_book: Option<Book10> = None;
        let mut minute = seg_start;
        while minute <= seg_end {
            let minute_end_ns = (minute + 60) as u64 * NS_PER_SEC;
            while cursor < l2_rows.len() && l2_rows[cursor].0 <= minute_end_ns {
                last_book = Some(l2_rows[cursor].1.clone());
                cursor += 1;
            }
            if let Some(ref b) = last_book {
                books.insert(minute, b.clone());
            }
            minute += 60;
        }
    }
    books
}

/// Build the exact 84-column `baseline_data_1min` Arrow schema.
fn baseline_schema() -> Arc<Schema> {
    let mut fields = vec![
        Field::new("contract_id", DataType::Utf8, false),
        Field::new("ric", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("open", DataType::Float64, true),
        Field::new("high", DataType::Float64, true),
        Field::new("low", DataType::Float64, true),
        Field::new("close", DataType::Float64, true),
        Field::new("volume", DataType::Float64, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("avg_amount", DataType::Float64, false),
        Field::new("count", DataType::Float64, false),
        Field::new("buy_count", DataType::Float64, false),
        Field::new("sell_count", DataType::Float64, false),
        Field::new("buy_amount", DataType::Float64, false),
        Field::new("sell_amount", DataType::Float64, false),
        Field::new("buy_volume", DataType::Float64, false),
        Field::new("sell_volume", DataType::Float64, false),
        Field::new("vwap", DataType::Float64, true),
        Field::new("buy_vwap", DataType::Float64, true),
        Field::new("sell_vwap", DataType::Float64, true),
        Field::new("twap", DataType::Float64, true),
        Field::new("mid_price", DataType::Float64, true),
        Field::new("net_buy_amount", DataType::Float64, false),
        Field::new("net_buy_volume", DataType::Float64, false),
        Field::new("net_buy_pct", DataType::Float64, true),
        Field::new("large_order", DataType::Float64, false),
        Field::new("medium_order", DataType::Float64, false),
        Field::new("small_order", DataType::Float64, false),
        Field::new("large_buy", DataType::Float64, false),
        Field::new("large_sell", DataType::Float64, false),
        Field::new("medium_buy", DataType::Float64, false),
        Field::new("medium_sell", DataType::Float64, false),
        Field::new("small_buy", DataType::Float64, false),
        Field::new("small_sell", DataType::Float64, false),
        Field::new("net_buy_large", DataType::Float64, false),
        Field::new("net_buy_medium", DataType::Float64, false),
        Field::new("net_buy_small", DataType::Float64, false),
        Field::new("special_count", DataType::Float64, false),
        Field::new("special_volume", DataType::Float64, false),
        Field::new("implied_count", DataType::Float64, false),
        Field::new("implied_volume", DataType::Float64, false),
        Field::new("implied_amount", DataType::Float64, false),
        Field::new("implied_vwap", DataType::Float64, true),
        Field::new("implied_twap", DataType::Float64, true),
    ];
    for lvl in 0..BASELINE_DEPTH_LEVELS {
        fields.push(Field::new(format!("bid{lvl}p"), DataType::Float64, true));
        fields.push(Field::new(format!("bid{lvl}v"), DataType::Float64, true));
    }
    for lvl in 0..BASELINE_DEPTH_LEVELS {
        fields.push(Field::new(format!("ask{lvl}p"), DataType::Float64, true));
        fields.push(Field::new(format!("ask{lvl}v"), DataType::Float64, true));
    }
    debug_assert_eq!(fields.len(), 84);
    Arc::new(Schema::new(fields))
}

fn write_baseline_parquet(
    path: &Path,
    rows: &[BaselineMinute],
    schema: &Arc<Schema>,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let f64_opt = |f: fn(&BaselineMinute) -> Option<f64>| -> ArrayRef {
        Arc::new(Float64Array::from_iter(rows.iter().map(f)))
    };
    let f64_req = |f: fn(&BaselineMinute) -> f64| -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(rows.iter().map(f)))
    };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(84);
    cols.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.contract_id.as_str()),
    )));
    cols.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.ric.as_str()),
    )));
    cols.push(Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|r| r.ts),
    )));
    cols.push(f64_opt(|r| r.open));
    cols.push(f64_opt(|r| r.high));
    cols.push(f64_opt(|r| r.low));
    cols.push(f64_opt(|r| r.close));
    cols.push(f64_req(|r| r.volume));
    cols.push(f64_req(|r| r.amount));
    cols.push(f64_req(|r| r.avg_amount));
    cols.push(f64_req(|r| r.count));
    cols.push(f64_req(|r| r.buy_count));
    cols.push(f64_req(|r| r.sell_count));
    cols.push(f64_req(|r| r.buy_amount));
    cols.push(f64_req(|r| r.sell_amount));
    cols.push(f64_req(|r| r.buy_volume));
    cols.push(f64_req(|r| r.sell_volume));
    cols.push(f64_opt(|r| r.vwap));
    cols.push(f64_opt(|r| r.buy_vwap));
    cols.push(f64_opt(|r| r.sell_vwap));
    cols.push(f64_opt(|r| r.twap));
    cols.push(f64_opt(|r| r.mid_price));
    cols.push(f64_req(|r| r.net_buy_amount));
    cols.push(f64_req(|r| r.net_buy_volume));
    cols.push(f64_opt(|r| r.net_buy_pct));
    cols.push(f64_req(|r| r.large_order));
    cols.push(f64_req(|r| r.medium_order));
    cols.push(f64_req(|r| r.small_order));
    cols.push(f64_req(|r| r.large_buy));
    cols.push(f64_req(|r| r.large_sell));
    cols.push(f64_req(|r| r.medium_buy));
    cols.push(f64_req(|r| r.medium_sell));
    cols.push(f64_req(|r| r.small_buy));
    cols.push(f64_req(|r| r.small_sell));
    cols.push(f64_req(|r| r.net_buy_large));
    cols.push(f64_req(|r| r.net_buy_medium));
    cols.push(f64_req(|r| r.net_buy_small));
    cols.push(f64_req(|r| r.special_count));
    cols.push(f64_req(|r| r.special_volume));
    cols.push(f64_req(|r| r.implied_count));
    cols.push(f64_req(|r| r.implied_volume));
    cols.push(f64_req(|r| r.implied_amount));
    cols.push(f64_opt(|r| r.implied_vwap));
    cols.push(f64_opt(|r| r.implied_twap));
    for lvl in 0..BASELINE_DEPTH_LEVELS {
        cols.push(Arc::new(Float64Array::from_iter(
            rows.iter().map(|r| r.book.bid_prices[lvl]),
        )));
        cols.push(Arc::new(Float64Array::from_iter(
            rows.iter().map(|r| r.book.bid_sizes[lvl]),
        )));
    }
    for lvl in 0..BASELINE_DEPTH_LEVELS {
        cols.push(Arc::new(Float64Array::from_iter(
            rows.iter().map(|r| r.book.ask_prices[lvl]),
        )));
        cols.push(Arc::new(Float64Array::from_iter(
            rows.iter().map(|r| r.book.ask_sizes[lvl]),
        )));
    }
    let batch = RecordBatch::try_new(schema.clone(), cols)?;
    let tmp = path.with_extension("parquet.tmp");
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_max_row_group_size(262_144)
        .build();
    let res = (|| -> Result<()> {
        let mut writer = ArrowWriter::try_new(File::create(&tmp)?, schema.clone(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
        fs::rename(&tmp, path)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

#[derive(Serialize)]
struct ProductSummary {
    product: String,
    exchange: String,
    days_written: usize,
    days_skipped_existing: usize,
    days_empty: usize,
    total_rows: u64,
    netted_rics: usize,
    elapsed_s: f64,
}

#[allow(clippy::too_many_arguments)]
fn process_product(
    product: &str,
    exchange_upper: &str,
    volume_multiple: f64,
    ric_dirs: &[RicDir],
    dominants: &BTreeMap<NaiveDate, String>,
    witness_store: Option<&WitnessStore>,
    args: &Args,
    schema: &Arc<Schema>,
) -> Result<ProductSummary> {
    let started = Instant::now();
    // Group ric_dirs by utc_year -> Vec<&RicDir>.
    let mut dirs_by_year: HashMap<i32, Vec<&RicDir>> = HashMap::new();
    for rd in ric_dirs {
        dirs_by_year.entry(rd.utc_year).or_default().push(rd);
    }

    // Precompute netting ledgers ONLY for (utc_year, ric) that have witnesses.
    let mut netting_map: HashMap<(i32, String), RicNetting> = HashMap::new();
    if let Some(store) = witness_store {
        for rd in ric_dirs {
            if let Some((witnesses, _)) = store.load(rd.utc_year, &rd.ric)? {
                let net = build_ric_netting(&rd.dir, &witnesses)?;
                if !net.patches.is_empty() || !net.insertions.is_empty() {
                    netting_map.insert((rd.utc_year, rd.ric.clone()), net);
                }
            }
        }
    }

    // Determine initial size thresholds for args.start's month (from persisted JSON if available).
    let mut cur_ym = (args.start.year(), args.start.month());
    let mut cur_thresholds: Option<SizeThresholds> = None;
    let mut last_nonempty_thr: Option<(SizeThresholds, String)> = None;
    let init_thr_path = threshold_path(&args.thresholds_dir, cur_ym.0, cur_ym.1, product);
    if let Some(rec) = load_threshold_file(&init_thr_path)? {
        if let (Some(p50), Some(p90)) = (rec.p50, rec.p90) {
            if let Ok(t) = SizeThresholds::new(p50, p90) {
                cur_thresholds = Some(t);
                let src = rec.carried_from_month.unwrap_or(rec.source_month);
                last_nonempty_thr = Some((t, src));
            }
        }
    }

    let mut month_dom_amounts: Vec<f64> = Vec::new();
    let mut month_dom_days: usize = 0;
    let mut month_dom_contracts: BTreeSet<String> = BTreeSet::new();

    let mut days_written = 0usize;
    let mut days_skipped_existing = 0usize;
    let mut days_empty = 0usize;
    let mut total_rows = 0u64;

    let mut day = args.start;
    while day < args.end {
        let day_ym = (day.year(), day.month());
        if day_ym != cur_ym {
            // Finalize cur_ym -> persist thresholds for next month (and handle any skipped empty months).
            let (ny, nm) = next_month(cur_ym.0, cur_ym.1);
            let source_month_str = format!("{:04}-{:02}", cur_ym.0, cur_ym.1);
            let target_month_str = format!("{ny:04}-{nm:02}");
            let (p50, p90, carried_from) = if !month_dom_amounts.is_empty() {
                let p50 = fast_linear_percentile(&mut month_dom_amounts, 0.50);
                let p90 = fast_linear_percentile(&mut month_dom_amounts, 0.90);
                if let (Some(a), Some(b)) = (p50, p90) {
                    if let Ok(t) = SizeThresholds::new(a, b) {
                        cur_thresholds = Some(t);
                        last_nonempty_thr = Some((t, source_month_str.clone()));
                    }
                }
                (p50, p90, None)
            } else if let Some((t, ref src)) = last_nonempty_thr {
                cur_thresholds = Some(t);
                (Some(t.p50), Some(t.p90), Some(src.clone()))
            } else {
                cur_thresholds = None;
                (None, None, None)
            };
            let rec = ThresholdRecord {
                rule: "prev_calendar_month_dominant_by_day".to_string(),
                product: product.to_string(),
                exchange: exchange_upper.to_string(),
                target_month: target_month_str,
                source_month: source_month_str,
                source_days: month_dom_days,
                source_contracts: month_dom_contracts.iter().cloned().collect(),
                volume_multiple,
                trade_count: month_dom_amounts.len(),
                p50,
                p90,
                carried_from_month: carried_from,
            };
            if !args.no_write_thresholds {
                save_threshold_file(&threshold_path(&args.thresholds_dir, ny, nm, product), &rec)?;
            }
            month_dom_amounts.clear();
            month_dom_days = 0;
            month_dom_contracts.clear();
            cur_ym = day_ym;
        }

        // CME Globex trading days are Mon–Fri (Sunday evening 17:00 CT belongs to Monday!).
        // In 24/7 trading holidays belong to the next business day as well.
        if matches!(day.weekday(), Weekday::Sat | Weekday::Sun)
            || !ExchangeSession::for_product(product, "cme").is_trade_date(day)
        {
            day += Duration::days(1);
            continue;
        }

        let out_path = args
            .output_root
            .join(exchange_upper)
            .join(product)
            .join(format!("{}.parquet", day.format("%Y%m%d")));
        let dom_contract_ym = dominants.get(&day).cloned();
        let next_ym_pair = next_month(cur_ym.0, cur_ym.1);
        let next_thr_exists = threshold_path(
            &args.thresholds_dir,
            next_ym_pair.0,
            next_ym_pair.1,
            product,
        )
        .is_file();

        // Fast skip if output already exists AND we won't need this day's trades for next month's threshold.
        if !args.overwrite && out_path.is_file() && next_thr_exists {
            days_skipped_existing += 1;
            day += Duration::days(1);
            continue;
        }

        let (day_start_sec, day_end_sec) = chicago_trading_day_bounds(product, day)?;
        let day_start_ns = day_start_sec as u64 * NS_PER_SEC;
        let day_end_ns = day_end_sec as u64 * NS_PER_SEC;
        let utc_dates = utc_dates_covering(day_start_sec, day_end_sec)?;
        let seen_month = Month::of(day);

        // Collect all outright contracts present across utc_dates, keyed by canonical `YYYY-MM`.
        // Value: list of `(utc_date, utc_day_str, RicDir)` sorted by date; deduplicate RIC collision
        // (e.g. ADV24 vs ADV4) by preferring 2-digit year RIC.
        let mut by_contract: BTreeMap<String, (String, Vec<(NaiveDate, String, &RicDir)>)> =
            BTreeMap::new();
        for &ud in &utc_dates {
            let uy = ud.year();
            let ud_str = ud.format("%Y%m%d").to_string();
            let Some(year_dirs) = dirs_by_year.get(&uy) else {
                continue;
            };
            for &rd in year_dirs {
                let Some(m) = parse_ric(product, &rd.ric, seen_month) else {
                    continue;
                };
                let day_dir = rd.dir.join(&ud_str);
                if !day_dir.is_dir() {
                    continue;
                }
                let ym = m.to_string();
                let entry = by_contract
                    .entry(ym)
                    .or_insert_with(|| (rd.ric.clone(), Vec::new()));
                // If two RIC spellings (1-digit vs 2-digit) collide on same utc_date, prefer 2-digit.
                let new_is_2digit = rd.ric.len() > product.len() + 2;
                let cur_is_2digit = entry.0.len() > product.len() + 2;
                if rd.ric == entry.0 {
                    entry.1.push((ud, ud_str.clone(), rd));
                } else if new_is_2digit && !cur_is_2digit {
                    entry.0 = rd.ric.clone();
                    entry.1.retain(|(prev_ud, _, _)| *prev_ud != ud);
                    entry.1.push((ud, ud_str.clone(), rd));
                }
            }
        }

        if by_contract.is_empty() {
            days_empty += 1;
            day += Duration::days(1);
            continue;
        }

        // Pass 1: scan kline.parquet across all outright contracts to derive product minute grid.
        let mut minute_flags: BTreeMap<i64, MinuteStatus> = BTreeMap::new();
        let mut contract_has_kline_vol: HashSet<String> = HashSet::new();
        for (ym, (_, parts)) in &by_contract {
            for (_, ud_str, rd) in parts {
                let kp = rd.dir.join(ud_str).join("kline.parquet");
                if scan_kline_file(&kp, day_start_sec, day_end_sec, &mut minute_flags)? {
                    contract_has_kline_vol.insert(ym.clone());
                }
            }
        }

        let segments =
            derive_day_segments(product, day, day_start_sec, day_end_sec, &minute_flags)?;
        if segments.is_empty() {
            days_empty += 1;
            day += Duration::days(1);
            continue;
        }

        // Pass 2: build BaselineMinute rows for each active outright contract on day `T`.
        let mut day_rows: Vec<BaselineMinute> = Vec::new();
        let l2_window_start_ns = day_start_ns.saturating_sub(60 * NS_PER_SEC);
        let need_write = args.overwrite || !out_path.is_file();

        for (ym, (ric_label, parts)) in &by_contract {
            let is_dominant = dom_contract_ym.as_deref() == Some(ym.as_str());
            if !need_write && !is_dominant {
                continue;
            }
            let has_any_file = parts.iter().any(|(_, ud_str, rd)| {
                let d = rd.dir.join(ud_str);
                d.join("trade.parquet").is_file()
                    || d.join("special.parquet").is_file()
                    || d.join("l2_250ms.parquet").is_file()
            });
            if !is_dominant && !contract_has_kline_vol.contains(ym) && !has_any_file {
                continue;
            }

            let mut trades = Vec::new();
            let mut seen_net_keys: HashSet<(i32, String)> = HashSet::new();
            for (_, ud_str, rd) in parts {
                let tp = rd.dir.join(ud_str).join("trade.parquet");
                let net_key = (rd.utc_year, rd.ric.clone());
                let net = netting_map.get(&net_key);
                read_trades_day(
                    &tp,
                    ud_str,
                    day_start_ns,
                    day_end_ns,
                    args.time_basis,
                    net,
                    &mut trades,
                )?;
                if let Some(net) = net {
                    if seen_net_keys.insert(net_key) {
                        append_netting_insertions(
                            net,
                            day_start_ns,
                            day_end_ns,
                            args.time_basis,
                            &mut trades,
                        )?;
                    }
                }
            }

            if is_dominant {
                let mut had_dom_trade = false;
                for t in &trades {
                    let notional = t.price * t.volume * volume_multiple;
                    if notional.is_finite() && notional > 0.0 {
                        month_dom_amounts.push(notional);
                        had_dom_trade = true;
                    }
                }
                if had_dom_trade {
                    month_dom_days += 1;
                    month_dom_contracts.insert(ym.clone());
                }
            }

            if !need_write {
                continue;
            }

            let mut specials = Vec::new();
            let mut l2_rows = Vec::new();
            for (_, ud_str, rd) in parts {
                let sp = rd.dir.join(ud_str).join("special.parquet");
                read_specials_day(
                    &sp,
                    day_start_ns,
                    day_end_ns,
                    args.time_basis,
                    &mut specials,
                )?;
                let lp = rd.dir.join(ud_str).join("l2_250ms.parquet");
                read_l2_day(&lp, l2_window_start_ns, day_end_ns, &mut l2_rows)?;
            }

            if !is_dominant && trades.is_empty() && specials.is_empty() && l2_rows.is_empty() {
                continue;
            }

            let books = sample_minute_books(&segments, l2_rows);
            let contract_id = format!("{exchange_upper}:{product}:{ym}");
            let mins = build_minutes_lseg(
                &contract_id,
                ric_label,
                &segments,
                &trades,
                &specials,
                Some(&books),
                volume_multiple,
                cur_thresholds,
            )?;
            day_rows.extend(mins);
        }

        if need_write {
            if day_rows.is_empty() {
                days_empty += 1;
            } else {
                day_rows.sort_by(|a, b| {
                    a.ts.cmp(&b.ts)
                        .then_with(|| a.contract_id.cmp(&b.contract_id))
                        .then_with(|| a.ric.cmp(&b.ric))
                });
                write_baseline_parquet(&out_path, &day_rows, schema)?;
                total_rows += day_rows.len() as u64;
                days_written += 1;
            }
        } else {
            days_skipped_existing += 1;
        }

        day += Duration::days(1);
    }

    // Flush the final month's threshold JSON (for the month following args.end - 1).
    if !month_dom_amounts.is_empty() || last_nonempty_thr.is_some() {
        let (ny, nm) = next_month(cur_ym.0, cur_ym.1);
        let source_month_str = format!("{:04}-{:02}", cur_ym.0, cur_ym.1);
        let target_month_str = format!("{ny:04}-{nm:02}");
        let (p50, p90, carried_from) = if !month_dom_amounts.is_empty() {
            (
                fast_linear_percentile(&mut month_dom_amounts, 0.50),
                fast_linear_percentile(&mut month_dom_amounts, 0.90),
                None,
            )
        } else if let Some((t, ref src)) = last_nonempty_thr {
            (Some(t.p50), Some(t.p90), Some(src.clone()))
        } else {
            (None, None, None)
        };
        let rec = ThresholdRecord {
            rule: "prev_calendar_month_dominant_by_day".to_string(),
            product: product.to_string(),
            exchange: exchange_upper.to_string(),
            target_month: target_month_str,
            source_month: source_month_str,
            source_days: month_dom_days,
            source_contracts: month_dom_contracts.iter().cloned().collect(),
            volume_multiple,
            trade_count: month_dom_amounts.len(),
            p50,
            p90,
            carried_from_month: carried_from,
        };
        if !args.no_write_thresholds {
            save_threshold_file(&threshold_path(&args.thresholds_dir, ny, nm, product), &rec)?;
        }
    }

    let elapsed_s = started.elapsed().as_secs_f64();
    eprintln!(
        "baseline_done product={product:<4} ex={exchange_upper:<5} written={days_written} skipped={days_skipped_existing} empty={days_empty} rows={total_rows} netted_rics={} seconds={elapsed_s:.1}",
        netting_map.len()
    );
    Ok(ProductSummary {
        product: product.to_string(),
        exchange: exchange_upper.to_string(),
        days_written,
        days_skipped_existing,
        days_empty,
        total_rows,
        netted_rics: netting_map.len(),
        elapsed_s,
    })
}

async fn load_metadata(
    args: &Args,
    products: &[String],
) -> Result<(
    HashMap<String, (String, f64)>,
    HashMap<String, BTreeMap<NaiveDate, String>>,
    HashMap<String, Vec<RicDir>>,
)> {
    let db_url = resolve_database_url(args.database_url.as_deref());
    let pg = PgPoolOptions::new()
        .max_connections(2)
        .connect(&db_url)
        .await
        .context("connect PostgreSQL")?;

    let mult_rows: Vec<(String, String, f64)> = sqlx::query_as(
        "SELECT product_root, exchange, volume_multiple::double precision \
         FROM public.cme_research_product_multipliers",
    )
    .fetch_all(&pg)
    .await
    .context("query cme_research_product_multipliers")?;
    let mut multipliers: HashMap<String, (String, f64)> = HashMap::new();
    for (p, ex, m) in mult_rows {
        multipliers.insert(p.to_ascii_uppercase(), (ex.to_ascii_uppercase(), m));
    }

    let roll_rows: Vec<(String, NaiveDate, String)> = sqlx::query_as(
        "SELECT product, trading_day, long_contract \
         FROM cme_roll.roll_daily \
         WHERE product = ANY($1) AND long_contract IS NOT NULL \
         ORDER BY product, trading_day",
    )
    .bind(products)
    .fetch_all(&pg)
    .await
    .context("query cme_roll.roll_daily")?;
    let mut dominants: HashMap<String, BTreeMap<NaiveDate, String>> = HashMap::new();
    for (p, d, c) in roll_rows {
        dominants.entry(p).or_default().insert(d, c);
    }
    pg.close().await;

    let opts = SqliteConnectOptions::new()
        .filename(&args.catalog)
        .read_only(true)
        .immutable(true);
    let mut sq = SqliteConnection::connect_with(&opts)
        .await
        .with_context(|| format!("open catalog {}", args.catalog.display()))?;
    let mut catalog: HashMap<String, Vec<RicDir>> = HashMap::new();
    for product in products {
        let rows: Vec<(i32, String, String)> = sqlx::query_as(
            "SELECT DISTINCT utc_year, ric, directory \
             FROM directories WHERE product = ? AND utc_year >= 2019 \
             ORDER BY utc_year, ric",
        )
        .bind(product)
        .fetch_all(&mut sq)
        .await?;
        let dirs = rows
            .into_iter()
            .map(|(utc_year, ric, dir)| RicDir {
                utc_year,
                ric,
                dir: PathBuf::from(dir),
            })
            .collect();
        catalog.insert(product.clone(), dirs);
    }
    sq.close().await?;
    Ok((multipliers, dominants, catalog))
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args = Arc::new(Args::parse());
    if args.workers == 0 || args.workers > 32 || args.end <= args.start {
        bail!("invalid workers or date range");
    }
    let products: Vec<String> = if args.products.is_empty() {
        CME_GROUP_PRODUCTS
            .iter()
            .map(|(p, _)| (*p).to_string())
            .collect()
    } else {
        args.products
            .iter()
            .map(|p| p.trim().to_ascii_uppercase())
            .filter(|p| !p.is_empty())
            .collect()
    };

    let (multipliers, dominants, catalog) = load_metadata(&args, &products).await?;
    for p in &products {
        if !multipliers.contains_key(p) {
            bail!("missing verified multiplier in public.cme_research_product_multipliers for {p}");
        }
    }
    let witness_store = if args.witnesses.is_dir() {
        Some(Arc::new(WitnessStore::open(&args.witnesses)?))
    } else {
        None
    };

    // Check previous-month threshold requirement if starting mid-history.
    let (py, pm) = prev_month(args.start.year(), args.start.month());
    eprintln!(
        "cme_baseline_lseg start: products={} range=[{}, {}) time_basis={:?} workers={} output={} prev_month={py:04}-{pm:02}",
        products.len(),
        args.start,
        args.end,
        args.time_basis,
        args.workers,
        args.output_root.display(),
    );

    let schema = baseline_schema();
    let started = Instant::now();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(args.workers)
        .stack_size(16 * 1024 * 1024)
        .build()?;

    let summaries: Vec<ProductSummary> = pool.install(|| {
        products
            .par_iter()
            .map(|product| {
                let (ex_pg, mult) = multipliers
                    .get(product)
                    .with_context(|| format!("missing multiplier for {product}"))?;
                let ex_upper = exchange_of_product(product)
                    .map(|e| e.to_ascii_uppercase())
                    .unwrap_or_else(|| ex_pg.clone());
                let ric_dirs = catalog.get(product).map(Vec::as_slice).unwrap_or(&[]);
                let empty_dom = BTreeMap::new();
                let doms = dominants.get(product).unwrap_or(&empty_dom);
                process_product(
                    product,
                    &ex_upper,
                    *mult,
                    ric_dirs,
                    doms,
                    witness_store.as_deref(),
                    &args,
                    &schema,
                )
            })
            .collect::<Result<_>>()
    })?;

    let audit_dir = args.output_root.join("_audit");
    fs::create_dir_all(&audit_dir)?;
    let total_written: usize = summaries.iter().map(|s| s.days_written).sum();
    let total_rows: u64 = summaries.iter().map(|s| s.total_rows).sum();
    let report = serde_json::json!({
        "status": "complete",
        "products_count": summaries.len(),
        "start": args.start.to_string(),
        "end": args.end.to_string(),
        "time_basis": format!("{:?}", args.time_basis),
        "size_bucket_rule": "prev_calendar_month_dominant_by_day",
        "days_written": total_written,
        "total_rows": total_rows,
        "elapsed_s": started.elapsed().as_secs_f64(),
        "products": summaries,
    });
    fs::write(
        audit_dir.join("summary.json"),
        serde_json::to_vec_pretty(&report)?,
    )?;
    println!(
        "cme_baseline_lseg complete: products={} days_written={} total_rows={} elapsed={:.1}s",
        summaries.len(),
        total_written,
        total_rows,
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    #[test]
    fn chicago_bounds_span_exact_24h_outside_sunday_dst_transition() {
        // Winter CST (UTC-6): 2025-01-02 -> 2025-01-01 23:00 UTC .. 2025-01-02 23:00 UTC
        let (s, e) = chicago_trading_day_bounds("ES", d(2025, 1, 2)).unwrap();
        assert_eq!(e - s, 86_400);
        // Summer CDT (UTC-5): 2025-07-02 -> 2025-07-01 22:00 UTC .. 2025-07-02 22:00 UTC
        let (s2, e2) = chicago_trading_day_bounds("ES", d(2025, 7, 2)).unwrap();
        assert_eq!(e2 - s2, 86_400);
        // Standard ES window is 1380 minutes (23h).
        let wins = standard_session_windows("ES", d(2025, 1, 2)).unwrap();
        assert_eq!(wins.len(), 1);
        assert_eq!((wins[0].1 - wins[0].0) / 60, 1380);
        // CBOT Corn has 2 sessions: 765m night + 290m day = 1055m.
        let cwins = standard_session_windows("C", d(2025, 1, 2)).unwrap();
        assert_eq!(cwins.len(), 2);
        assert_eq!((cwins[0].1 - cwins[0].0) / 60, 765);
        assert_eq!((cwins[1].1 - cwins[1].0) / 60, 290);
        // CME Lean Hogs has 1 daytime session: 275m.
        let lwins = standard_session_windows("LH", d(2025, 1, 2)).unwrap();
        assert_eq!(lwins.len(), 1);
        assert_eq!((lwins[0].1 - lwins[0].0) / 60, 275);
    }

    #[test]
    fn crypto_monday_covers_the_weekend_without_the_saturday_maintenance() {
        let (s, e) = chicago_trading_day_bounds("BTC", d(2026, 12, 21)).unwrap();
        assert_eq!(s, chicago_to_utc_sec(d(2026, 12, 18), 16, 0).unwrap());
        assert_eq!(e, chicago_to_utc_sec(d(2026, 12, 21), 16, 0).unwrap());
        let w = standard_session_windows("HTE", d(2026, 12, 21)).unwrap();
        assert_eq!(w.len(), 2);
        assert_eq!((w[0].0, w[1].1), (s, e));
        assert_eq!(w[0].1, chicago_to_utc_sec(d(2026, 12, 19), 2, 0).unwrap());
        assert_eq!(w[1].0, chicago_to_utc_sec(d(2026, 12, 19), 4, 0).unwrap());
        let tue = standard_session_windows("BTC", d(2026, 12, 22)).unwrap();
        assert_eq!(tue, [(e, e + 86_400)]);
    }

    #[test]
    fn derive_segments_handles_2020_unknown_and_2025_status() {
        let day = d(2020, 1, 2);
        let (s, e) = chicago_trading_day_bounds("ES", day).unwrap();
        let mut flags = BTreeMap::new();
        flags.insert(
            s + 600,
            MinuteStatus {
                has_trade: true,
                ..Default::default()
            },
        );
        let segs = derive_day_segments("ES", day, s, e, &flags).unwrap();
        assert_eq!(segs.len(), 1);
        assert_eq!((segs[0].1 - segs[0].0) / 60 + 1, 1380);

        // Status-informed day where 17:00 CT is UNKNOWN and 17:01..15:59 CT is TRADING,
        // 16:00 CT is PARTIAL with 0 volume -> still yields exact 1380 minutes.
        let mut flags2 = BTreeMap::new();
        for k in 1..1380 {
            flags2.insert(
                s + k * 60,
                MinuteStatus {
                    has_trading: true,
                    ..Default::default()
                },
            );
        }
        flags2.insert(
            s + 1380 * 60,
            MinuteStatus {
                has_partial: true,
                ..Default::default()
            },
        );
        let segs2 = derive_day_segments("ES", day, s, e, &flags2).unwrap();
        assert_eq!(segs2, vec![(s, s + 1379 * 60)]);
    }

    #[test]
    fn fast_percentile_matches_exact_linear_interpolation() {
        let mut v = vec![40.0, 10.0, 30.0, 20.0];
        assert_eq!(fast_linear_percentile(&mut v, 0.5), Some(25.0));
        assert!((fast_linear_percentile(&mut v, 0.9).unwrap() - 37.0).abs() < 1e-12);
    }

    #[test]
    fn sample_books_resets_across_segment_break() {
        let mut b1 = Book10::default();
        b1.bid_prices[0] = Some(100.0);
        b1.bid_sizes[0] = Some(5.0);
        b1.ask_prices[0] = Some(100.25);
        b1.ask_sizes[0] = Some(5.0);

        let mut b2 = b1.clone();
        b2.bid_prices[0] = Some(105.0);
        b2.ask_prices[0] = Some(105.25);

        let sampled = sample_minute_books(
            &[(600, 660), (1200, 1260)],
            vec![
                (630 * NS_PER_SEC, b1.clone()),
                (1280 * NS_PER_SEC, b2.clone()),
            ],
        );
        assert_eq!(sampled.get(&600).unwrap().bid_prices[0], Some(100.0));
        assert_eq!(sampled.get(&660).unwrap().bid_prices[0], Some(100.0));
        // Second segment starts at 1200; b1 from 630 MUST NOT leak across the break!
        assert!(!sampled.contains_key(&1200));
        assert_eq!(sampled.get(&1260).unwrap().bid_prices[0], Some(105.0));
    }

    #[test]
    fn derive_segments_self_heals_stuck_halted_and_ignores_isolated_close_print() {
        // Black Friday outage pattern (2025-11-28):
        // - 0..224 min: TRADING
        // - 225..876 min: HALTED, 0 trades (genuine outage -> must stay excluded)
        // - 877..1154 min: HALTED, active trades (missed RESUME -> must recover continuously)
        // - 1155 min: PARTIAL, 0 trades (early close -> connects cleanly)
        // - 1400 min (outside 23h std window): SCHEDULED_CLOSED with 1 late print -> must stay excluded
        let day = d(2025, 11, 28);
        let (s, e) = chicago_trading_day_bounds("ES", day).unwrap();
        let mut flags = BTreeMap::new();
        for k in 0..225 {
            flags.insert(
                s + k * 60,
                MinuteStatus {
                    has_trading: true,
                    has_trade: true,
                    ..Default::default()
                },
            );
        }
        for k in 225..877 {
            flags.insert(
                s + k * 60,
                MinuteStatus {
                    has_closed: true,
                    ..Default::default()
                },
            );
        }
        for k in 877..1155 {
            // Leave a 2-minute quiet gap at 900..902 to verify quiet minutes stay continuous.
            let traded = !(900..902).contains(&k);
            flags.insert(
                s + k * 60,
                MinuteStatus {
                    has_closed: true,
                    has_trade: traded,
                    ..Default::default()
                },
            );
        }
        flags.insert(
            s + 1155 * 60,
            MinuteStatus {
                has_partial: true,
                ..Default::default()
            },
        );
        // Isolated late print outside standard window (1400 > 1380)
        flags.insert(
            s + 1400 * 60,
            MinuteStatus {
                has_closed: true,
                has_trade: true,
                ..Default::default()
            },
        );
        // On a normal day with NO stuck-status session, an isolated 2-minute print under
        // SCHEDULED_CLOSED inside the window must NOT trigger recovery.
        let mut normal_flags = BTreeMap::new();
        for k in 0..200 {
            normal_flags.insert(
                s + k * 60,
                MinuteStatus {
                    has_trading: true,
                    has_trade: true,
                    ..Default::default()
                },
            );
        }
        for k in 1200..1202 {
            normal_flags.insert(
                s + k * 60,
                MinuteStatus {
                    has_closed: true,
                    has_trade: true,
                    ..Default::default()
                },
            );
        }
        assert_eq!(
            derive_day_segments("ES", day, s, e, &normal_flags).unwrap(),
            vec![(s, s + 199 * 60)]
        );

        let segs = derive_day_segments("ES", day, s, e, &flags).unwrap();
        assert_eq!(segs, vec![(s, s + 224 * 60), (s + 877 * 60, s + 1155 * 60)]);
    }

    #[test]
    fn baseline_schema_has_exact_84_columns() {
        let s = baseline_schema();
        assert_eq!(s.fields().len(), 84);
        assert_eq!(s.field(0).name(), "contract_id");
        assert_eq!(s.field(43).name(), "implied_twap");
        assert_eq!(s.field(44).name(), "bid0p");
        assert_eq!(s.field(83).name(), "ask9v");
    }
}
