//! `lseg_hfq_kline`: Export causal forward-additive HFQ 1-minute K-lines from delivered LSEG
//! `kline.parquet` + PostgreSQL `cme_roll.hfq_offsets` into
//! `/mnt/nfs/30.100_cta_data/lseg/hfq_kline/{EXCHANGE}/{PRODUCT}/{YYYYMMDD}.parquet`,
//! with comprehensive 4-part cross-check auditing (source coverage, OHLC/grid integrity,
//! roll-boundary continuity, and day-by-day cross-check against `baseline_data_1min_hfq`).

use anyhow::{anyhow, bail, Context, Result};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use chrono::{Duration, NaiveDate, NaiveTime, TimeZone};
use chrono_tz::America::Chicago;
use clap::Parser;
use cme_roll::contract::exchange_of_product;
use cme_roll::ibkr_delivery::DEFAULT_DATABASE_URL;
use mimalloc::MiMalloc;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rayon::prelude::*;
use serde::Serialize;
use sqlx::postgres::PgPoolOptions;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, SqliteConnection};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const NS_PER_SEC: u64 = 1_000_000_000;
const PRICE_SCALE_F64: f64 = 1_000_000_000.0;

const DEFAULT_CATALOG: &str = "/mnt/nfs/30.100_cta_data/lseg/meta/catalog.sqlite";
const DEFAULT_OUTPUT: &str = "/mnt/nfs/30.100_cta_data/lseg/hfq_kline";
const DEFAULT_BASELINE_HFQ: &str =
    "/mnt/hdd-raid5-72t/liang_torch/lseg_data/baseline_data_1min_hfq";

#[derive(Parser, Debug)]
#[command(name = "lseg_hfq_kline")]
struct Args {
    #[arg(long, default_value = DEFAULT_CATALOG)]
    catalog: PathBuf,
    #[arg(long)]
    database_url: Option<String>,
    #[arg(long, default_value = DEFAULT_OUTPUT)]
    output_root: PathBuf,
    /// Optional `baseline_data_1min_hfq` root for day-by-day cross-check auditing.
    #[arg(long, default_value = DEFAULT_BASELINE_HFQ)]
    baseline_hfq_root: PathBuf,
    /// Skip cross-check against `baseline_data_1min_hfq`.
    #[arg(long)]
    no_baseline_check: bool,
    /// Comma-separated product list; omit for all products in `cme_roll.hfq_offsets`.
    #[arg(long, value_delimiter = ',')]
    products: Vec<String>,
    /// Inclusive start Chicago trading day (optional filter).
    #[arg(long)]
    start: Option<NaiveDate>,
    /// Inclusive end Chicago trading day (optional filter).
    #[arg(long)]
    end: Option<NaiveDate>,
    #[arg(long, default_value_t = 16)]
    workers: usize,
    #[arg(long)]
    overwrite: bool,
}

#[derive(Clone, Debug)]
struct HfqDay {
    trading_day: NaiveDate,
    contract: Option<String>,
    ric: Option<String>,
    segment_id: i64,
    offset_e9: i64,
    roll_event: Option<String>,
    gap_delta_e9: Option<i64>,
    ref_source: Option<String>,
}

#[derive(Clone, Debug)]
struct KlineRow {
    ric: String,
    ts_utc_ns: u64,
    open: Option<f64>,
    high: Option<f64>,
    low: Option<f64>,
    close: Option<f64>,
    volume: u64,
    trade_count: u64,
    is_ffill: bool,
    status: String,
}

#[derive(Debug, Serialize, Clone)]
struct RollContinuityItem {
    product: String,
    trading_day: String,
    roll_event: String,
    from_contract: String,
    to_contract: String,
    prev_day: String,
    prev_close_hfq: Option<f64>,
    curr_open_hfq: Option<f64>,
    curr_first_traded_open_hfq: Option<f64>,
    gap_delta: Option<f64>,
    hfq_jump: Option<f64>,
    raw_jump: Option<f64>,
    ref_source: String,
    jump_reduced: Option<bool>,
}

#[derive(Debug, Serialize, Clone)]
struct BaselineMismatchItem {
    product: String,
    trading_day: String,
    contract: String,
    kind: String,
    kline_rows: usize,
    baseline_rows: usize,
    kline_vol: u64,
    baseline_vol: f64,
    vol_diff_pct: Option<f64>,
    matched_traded_mins: usize,
    max_close_diff: Option<f64>,
    day_close_diff: Option<f64>,
    detail: String,
}

#[derive(Debug, Serialize, Clone)]
struct IntegrityAnomaly {
    product: String,
    trading_day: String,
    contract: String,
    kind: String,
    detail: String,
}

#[derive(Debug, Serialize)]
struct ProductAudit {
    product: String,
    exchange: String,
    total_schedule_days: usize,
    active_schedule_days: usize,
    flat_days: usize,
    files_written: usize,
    files_skipped_existing: usize,
    missing_kline_days: usize,
    total_rows: u64,
    first_day: Option<String>,
    last_day: Option<String>,
    integrity_errors: usize,
    bridged_rolls_checked: usize,
    rolls_jump_reduced: usize,
    baseline_days_checked: usize,
    baseline_only_days: usize,
    kline_only_days: usize,
    baseline_offset_mismatches: usize,
    baseline_seg_mismatches: usize,
    baseline_vol_flags: usize,
    baseline_close_flags: usize,
    elapsed_s: f64,
}

fn resolve_database_url(cli: Option<&str>) -> String {
    if let Some(u) = cli {
        return u.to_string();
    }
    if let Ok(u) = std::env::var("CME_ROLL_DATABASE_URL") {
        if !u.is_empty() {
            return u;
        }
    }
    if let Ok(u) = std::env::var("DATABASE_URL") {
        if !u.is_empty() {
            return u;
        }
    }
    DEFAULT_DATABASE_URL.to_string()
}

fn chicago_to_utc_sec(date: NaiveDate, hour: u32, min: u32) -> Result<i64> {
    let naive = date.and_time(
        NaiveTime::from_hms_opt(hour, min, 0)
            .ok_or_else(|| anyhow!("invalid time {hour}:{min}"))?,
    );
    let dt = Chicago
        .from_local_datetime(&naive)
        .earliest()
        .ok_or_else(|| anyhow!("unmappable Chicago local time {naive}"))?;
    Ok(dt.timestamp())
}

/// Chicago trading day `T` spans `[T-1 17:00 America/Chicago, T 17:00 America/Chicago)`.
fn chicago_trading_day_bounds(day: NaiveDate) -> Result<(i64, i64)> {
    let prev = day - Duration::days(1);
    let start = chicago_to_utc_sec(prev, 17, 0)?;
    let end = chicago_to_utc_sec(day, 17, 0)?;
    Ok((start, end))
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

fn month_code(month: u32) -> Option<char> {
    match month {
        1 => Some('F'),
        2 => Some('G'),
        3 => Some('H'),
        4 => Some('J'),
        5 => Some('K'),
        6 => Some('M'),
        7 => Some('N'),
        8 => Some('Q'),
        9 => Some('U'),
        10 => Some('V'),
        11 => Some('X'),
        12 => Some('Z'),
        _ => None,
    }
}

/// Candidate LSEG RIC strings (2-digit and 1-digit year suffixes) for `(product, "YYYY-MM")`.
fn candidate_rics(product: &str, contract: &str) -> Vec<String> {
    let Some((ys, ms)) = contract.split_once('-') else {
        return Vec::new();
    };
    let (Ok(y), Ok(m)) = (ys.parse::<u32>(), ms.parse::<u32>()) else {
        return Vec::new();
    };
    let Some(mc) = month_code(m) else {
        return Vec::new();
    };
    vec![
        format!("{product}{mc}{:02}", y % 100),
        format!("{product}{mc}{}", y % 10),
    ]
}

fn hfq_kline_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("trading_day", DataType::Utf8, false),
        Field::new("contract", DataType::Utf8, false),
        Field::new("ric", DataType::Utf8, false),
        Field::new("ts_utc_ns", DataType::UInt64, false),
        Field::new("open", DataType::Float64, true),
        Field::new("high", DataType::Float64, true),
        Field::new("low", DataType::Float64, true),
        Field::new("close", DataType::Float64, true),
        Field::new("volume", DataType::UInt64, false),
        Field::new("trade_count", DataType::UInt64, false),
        Field::new("is_ffill", DataType::Boolean, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("offset", DataType::Float64, false),
        Field::new("offset_e9", DataType::Int64, false),
        Field::new("segment_id", DataType::Int64, false),
    ]))
}

fn read_kline_file(
    path: &Path,
    day_start_ns: u64,
    day_end_ns: u64,
    out: &mut BTreeMap<u64, KlineRow>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("parquet metadata {}", path.display()))?;
    let reader = builder.with_batch_size(4096).build()?;
    for batch in reader {
        let batch = batch?;
        let ric_arr = batch
            .column_by_name("ric")
            .context("missing ric")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("ric not Utf8")?;
        let ts_arr = batch
            .column_by_name("ts_utc_ns")
            .context("missing ts_utc_ns")?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("ts_utc_ns not UInt64")?;
        let o_arr = batch
            .column_by_name("open")
            .context("missing open")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("open not Float64")?;
        let h_arr = batch
            .column_by_name("high")
            .context("missing high")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("high not Float64")?;
        let l_arr = batch
            .column_by_name("low")
            .context("missing low")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("low not Float64")?;
        let c_arr = batch
            .column_by_name("close")
            .context("missing close")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("close not Float64")?;
        let v_arr = batch
            .column_by_name("volume")
            .context("missing volume")?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("volume not UInt64")?;
        let tc_arr = batch
            .column_by_name("trade_count")
            .context("missing trade_count")?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .context("trade_count not UInt64")?;
        let ff_arr = batch
            .column_by_name("is_ffill")
            .context("missing is_ffill")?
            .as_any()
            .downcast_ref::<BooleanArray>()
            .context("is_ffill not Boolean")?;
        let st_arr = batch
            .column_by_name("status")
            .context("missing status")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("status not Utf8")?;

        for i in 0..batch.num_rows() {
            let ts = ts_arr.value(i);
            if ts < day_start_ns || ts >= day_end_ns {
                continue;
            }
            let row = KlineRow {
                ric: ric_arr.value(i).to_string(),
                ts_utc_ns: ts,
                open: (!o_arr.is_null(i)).then(|| o_arr.value(i)),
                high: (!h_arr.is_null(i)).then(|| h_arr.value(i)),
                low: (!l_arr.is_null(i)).then(|| l_arr.value(i)),
                close: (!c_arr.is_null(i)).then(|| c_arr.value(i)),
                volume: v_arr.value(i),
                trade_count: tc_arr.value(i),
                is_ffill: ff_arr.value(i),
                status: st_arr.value(i).to_string(),
            };
            // Prefer row with higher volume if two directories ever overlap on the same minute.
            match out.get(&ts) {
                Some(prev) if prev.volume >= row.volume => {}
                _ => {
                    out.insert(ts, row);
                }
            }
        }
    }
    Ok(())
}

struct BaselineSummary {
    rows: usize,
    total_vol: f64,
    first_offset_e9: Option<i64>,
    first_segment_id: Option<i64>,
    first_ric: Option<String>,
    traded_closes: HashMap<u64, f64>,
    last_traded_close: Option<(u64, f64)>,
}

fn read_baseline_hfq_summary(path: &Path) -> Result<BaselineSummary> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("baseline parquet metadata {}", path.display()))?;
    let schema = builder.schema().clone();
    let ts_i = schema.index_of("ts")?;
    let c_i = schema.index_of("close")?;
    let v_i = schema.index_of("volume")?;
    let seg_i = schema.index_of("segment_id")?;
    let off_i = schema.index_of("offset_e9")?;
    let ric_i = schema.index_of("ric")?;
    let mask = ProjectionMask::roots(
        builder.parquet_schema(),
        [ts_i, c_i, v_i, seg_i, off_i, ric_i],
    );
    let reader = builder
        .with_projection(mask)
        .with_batch_size(4096)
        .build()?;

    let mut summary = BaselineSummary {
        rows: 0,
        total_vol: 0.0,
        first_offset_e9: None,
        first_segment_id: None,
        first_ric: None,
        traded_closes: HashMap::new(),
        last_traded_close: None,
    };

    for batch in reader {
        let batch = batch?;
        let ts_arr = batch
            .column_by_name("ts")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let c_arr = batch
            .column_by_name("close")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let v_arr = batch
            .column_by_name("volume")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let seg_arr = batch
            .column_by_name("segment_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let off_arr = batch
            .column_by_name("offset_e9")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ric_col = batch.column_by_name("ric").unwrap();

        for i in 0..batch.num_rows() {
            summary.rows += 1;
            if summary.first_offset_e9.is_none() {
                summary.first_offset_e9 = Some(off_arr.value(i));
                summary.first_segment_id = Some(seg_arr.value(i));
                if let Some(s) = ric_col.as_any().downcast_ref::<LargeStringArray>() {
                    summary.first_ric = Some(s.value(i).to_string());
                } else if let Some(s) = ric_col.as_any().downcast_ref::<StringArray>() {
                    summary.first_ric = Some(s.value(i).to_string());
                }
            }
            let vol = v_arr.value(i);
            if vol.is_finite() {
                summary.total_vol += vol;
            }
            if vol > 0.0 && !c_arr.is_null(i) {
                let c = c_arr.value(i);
                let ts_ns = (ts_arr.value(i) as u64) * NS_PER_SEC;
                summary.traded_closes.insert(ts_ns, c);
                match summary.last_traded_close {
                    Some((prev_ts, _)) if prev_ts >= ts_ns => {}
                    _ => summary.last_traded_close = Some((ts_ns, c)),
                }
            }
        }
    }
    Ok(summary)
}

#[allow(clippy::too_many_arguments)]
fn write_hfq_kline_parquet(
    path: &Path,
    schema: &Arc<Schema>,
    product: &str,
    exchange: &str,
    day: &HfqDay,
    contract: &str,
    day_start_ns: u64,
    day_end_ns: u64,
    rows: &[KlineRow],
) -> Result<()> {
    let n = rows.len();
    let day_str = day.trading_day.to_string();
    let offset = day.offset_e9 as f64 / PRICE_SCALE_F64;

    let td_arr = Arc::new(StringArray::from(vec![day_str.as_str(); n])) as ArrayRef;
    let con_arr = Arc::new(StringArray::from(vec![contract; n])) as ArrayRef;
    let ric_arr = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.ric.as_str()),
    )) as ArrayRef;
    let ts_arr = Arc::new(UInt64Array::from_iter_values(
        rows.iter().map(|r| r.ts_utc_ns),
    )) as ArrayRef;
    let o_arr = Arc::new(Float64Array::from_iter(
        rows.iter().map(|r| r.open.map(|v| v + offset)),
    )) as ArrayRef;
    let h_arr = Arc::new(Float64Array::from_iter(
        rows.iter().map(|r| r.high.map(|v| v + offset)),
    )) as ArrayRef;
    let l_arr = Arc::new(Float64Array::from_iter(
        rows.iter().map(|r| r.low.map(|v| v + offset)),
    )) as ArrayRef;
    let c_arr = Arc::new(Float64Array::from_iter(
        rows.iter().map(|r| r.close.map(|v| v + offset)),
    )) as ArrayRef;
    let v_arr = Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.volume))) as ArrayRef;
    let tc_arr = Arc::new(UInt64Array::from_iter_values(
        rows.iter().map(|r| r.trade_count),
    )) as ArrayRef;
    let ff_arr = Arc::new(BooleanArray::from_iter(
        rows.iter().map(|r| Some(r.is_ffill)),
    )) as ArrayRef;
    let st_arr = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.status.as_str()),
    )) as ArrayRef;
    let off_arr = Arc::new(Float64Array::from(vec![offset; n])) as ArrayRef;
    let off_e9_arr = Arc::new(Int64Array::from(vec![day.offset_e9; n])) as ArrayRef;
    let seg_arr = Arc::new(Int64Array::from(vec![day.segment_id; n])) as ArrayRef;

    let mut meta = HashMap::new();
    meta.insert("product".to_string(), product.to_string());
    meta.insert("exchange".to_string(), exchange.to_string());
    meta.insert("trading_day".to_string(), day_str);
    meta.insert("contract".to_string(), contract.to_string());
    meta.insert("offset_e9".to_string(), day.offset_e9.to_string());
    meta.insert("segment_id".to_string(), day.segment_id.to_string());
    meta.insert(
        "adjustment_method".to_string(),
        "causal_forward_additive_hfq".to_string(),
    );
    meta.insert(
        "source".to_string(),
        "LSEG NFS kline.parquet + PostgreSQL cme_roll.hfq_offsets".to_string(),
    );
    meta.insert(
        "trading_day_window_utc_ns".to_string(),
        format!("[{day_start_ns}, {day_end_ns})"),
    );

    let schema_with_meta = Arc::new(Schema::new_with_metadata(
        schema.fields().iter().cloned().collect::<Vec<_>>(),
        meta,
    ));
    let batch = RecordBatch::try_new(
        schema_with_meta.clone(),
        vec![
            td_arr, con_arr, ric_arr, ts_arr, o_arr, h_arr, l_arr, c_arr, v_arr, tc_arr, ff_arr,
            st_arr, off_arr, off_e9_arr, seg_arr,
        ],
    )?;

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_max_row_group_size(n.max(1))
        .build();
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name().unwrap_or_default().to_string_lossy(),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);
    let write_res: Result<()> = (|| {
        let f = File::create(&tmp_path)?;
        let mut writer = ArrowWriter::try_new(f, schema_with_meta.clone(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    fs::rename(&tmp_path, path)
        .with_context(|| format!("rename {} -> {}", tmp_path.display(), path.display()))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn process_product(
    product: &str,
    exchange: &str,
    schedule: &[HfqDay],
    cat_dirs: &HashMap<(i32, String), BTreeSet<PathBuf>>,
    schema: &Arc<Schema>,
    args: &Args,
) -> Result<(
    ProductAudit,
    Vec<IntegrityAnomaly>,
    Vec<RollContinuityItem>,
    Vec<BaselineMismatchItem>,
)> {
    let started = Instant::now();
    let mut anomalies = Vec::new();
    let mut rolls = Vec::new();
    let mut baseline_flags = Vec::new();

    let mut active_schedule_days = 0usize;
    let mut flat_days = 0usize;
    let mut files_written = 0usize;
    let mut files_skipped_existing = 0usize;
    let mut missing_kline_days = 0usize;
    let mut total_rows = 0u64;
    let mut first_day: Option<String> = None;
    let mut last_day: Option<String> = None;
    let mut integrity_errors = 0usize;
    let mut bridged_rolls_checked = 0usize;
    let mut rolls_jump_reduced = 0usize;
    let mut baseline_days_checked = 0usize;
    let mut baseline_only_days = 0usize;
    let mut kline_only_days = 0usize;
    let mut baseline_offset_mismatches = 0usize;
    let mut baseline_seg_mismatches = 0usize;
    let mut baseline_vol_flags = 0usize;
    let mut baseline_close_flags = 0usize;

    // Track previous active day's last non-null close (both HFQ and raw) for roll continuity check.
    let mut prev_active: Option<(NaiveDate, String, f64, f64)> = None;
    let mut written_days_set: BTreeSet<String> = BTreeSet::new();

    for day in schedule {
        let Some(ref contract) = day.contract else {
            flat_days += 1;
            prev_active = None;
            continue;
        };
        active_schedule_days += 1;

        let (day_start_sec, day_end_sec) = chicago_trading_day_bounds(day.trading_day)?;
        let day_start_ns = day_start_sec as u64 * NS_PER_SEC;
        let day_end_ns = day_end_sec as u64 * NS_PER_SEC;
        let utc_dates = utc_dates_covering(day_start_sec, day_end_sec)?;
        let cands = candidate_rics(product, contract);
        let offset = day.offset_e9 as f64 / PRICE_SCALE_F64;

        let mut rows_map: BTreeMap<u64, KlineRow> = BTreeMap::new();
        for udate in &utc_dates {
            let y = chrono::Datelike::year(udate);
            let ymd = udate.format("%Y%m%d").to_string();
            let mut dirs_to_check: BTreeSet<&PathBuf> = BTreeSet::new();
            for cr in &cands {
                if let Some(ds) = cat_dirs.get(&(y, cr.clone())) {
                    for d in ds {
                        dirs_to_check.insert(d);
                    }
                }
            }
            if let Some(ref ric_pg) = day.ric {
                if let Some(ds) = cat_dirs.get(&(y, ric_pg.clone())) {
                    for d in ds {
                        dirs_to_check.insert(d);
                    }
                }
            }
            for d in dirs_to_check {
                let kp = d.join(&ymd).join("kline.parquet");
                if kp.is_file() {
                    read_kline_file(&kp, day_start_ns, day_end_ns, &mut rows_map)?;
                }
            }
        }

        let day_key = day.trading_day.format("%Y%m%d").to_string();
        let day_iso = day.trading_day.to_string();
        let baseline_path = args
            .baseline_hfq_root
            .join(exchange)
            .join(product)
            .join(format!("{day_key}.parquet"));

        if rows_map.is_empty() {
            missing_kline_days += 1;
            if !args.no_baseline_check && baseline_path.is_file() {
                baseline_only_days += 1;
            }
            anomalies.push(IntegrityAnomaly {
                product: product.to_string(),
                trading_day: day_iso,
                contract: contract.clone(),
                kind: "missing_kline".to_string(),
                detail: format!(
                    "no kline.parquet rows in [{day_start_sec}, {day_end_sec}) for cands={cands:?}"
                ),
            });
            continue;
        }

        let rows: Vec<KlineRow> = rows_map.into_values().collect();

        // Check 2: OHLC & Grid Integrity
        let mut prev_ts: Option<u64> = None;
        let mut day_vol = 0u64;
        let mut first_open_raw: Option<f64> = None;
        let mut first_traded_open_raw: Option<f64> = None;
        let mut last_close_raw: Option<f64> = None;
        let mut last_traded_close_hfq: Option<(u64, f64)> = None;
        let mut kline_traded_closes: HashMap<u64, f64> = HashMap::new();

        for r in &rows {
            if let Some(pt) = prev_ts {
                if r.ts_utc_ns <= pt {
                    integrity_errors += 1;
                    anomalies.push(IntegrityAnomaly {
                        product: product.to_string(),
                        trading_day: day_iso.clone(),
                        contract: contract.clone(),
                        kind: "non_monotonic_ts".to_string(),
                        detail: format!("ts {} <= prev {}", r.ts_utc_ns, pt),
                    });
                }
            }
            prev_ts = Some(r.ts_utc_ns);
            day_vol = day_vol.saturating_add(r.volume);

            match (r.open, r.high, r.low, r.close) {
                (Some(o), Some(h), Some(l), Some(c)) => {
                    if !(o.is_finite() && h.is_finite() && l.is_finite() && c.is_finite()) {
                        integrity_errors += 1;
                        anomalies.push(IntegrityAnomaly {
                            product: product.to_string(),
                            trading_day: day_iso.clone(),
                            contract: contract.clone(),
                            kind: "non_finite_ohlc".to_string(),
                            detail: format!("ts={} o={o} h={h} l={l} c={c}", r.ts_utc_ns),
                        });
                    } else if l > o + 1e-9 || l > c + 1e-9 || h + 1e-9 < o || h + 1e-9 < c {
                        integrity_errors += 1;
                        anomalies.push(IntegrityAnomaly {
                            product: product.to_string(),
                            trading_day: day_iso.clone(),
                            contract: contract.clone(),
                            kind: "ohlc_envelope_violation".to_string(),
                            detail: format!("ts={} o={o} h={h} l={l} c={c}", r.ts_utc_ns),
                        });
                    }
                    if first_open_raw.is_none() {
                        first_open_raw = Some(o);
                    }
                    if r.volume > 0 && first_traded_open_raw.is_none() {
                        first_traded_open_raw = Some(o);
                    }
                    last_close_raw = Some(c);
                    if r.volume > 0 {
                        let ch = c + offset;
                        kline_traded_closes.insert(r.ts_utc_ns, ch);
                        last_traded_close_hfq = Some((r.ts_utc_ns, ch));
                    }
                }
                _ => {
                    if r.volume > 0 {
                        integrity_errors += 1;
                        anomalies.push(IntegrityAnomaly {
                            product: product.to_string(),
                            trading_day: day_iso.clone(),
                            contract: contract.clone(),
                            kind: "null_ohlc_with_volume".to_string(),
                            detail: format!("ts={} volume={}", r.ts_utc_ns, r.volume),
                        });
                    }
                }
            }
        }

        // Check 3: Roll Continuity Audit
        if let Some(ref ev) = day.roll_event {
            if ev.starts_with("roll_") && day.gap_delta_e9.is_some() {
                if let Some((prev_day, ref prev_con, prev_c_hfq, prev_c_raw)) = prev_active {
                    bridged_rolls_checked += 1;
                    let curr_o_hfq = first_open_raw.map(|v| v + offset);
                    let curr_tr_o_hfq = first_traded_open_raw.map(|v| v + offset);
                    let ref_open_raw = first_traded_open_raw.or(first_open_raw);
                    let ref_open_hfq = ref_open_raw.map(|v| v + offset);
                    let hfq_jump = ref_open_hfq.map(|v| v - prev_c_hfq);
                    let raw_jump = ref_open_raw.map(|v| v - prev_c_raw);
                    let jump_reduced = match (hfq_jump, raw_jump) {
                        (Some(hj), Some(rj)) => Some(hj.abs() <= rj.abs() + 1e-9),
                        _ => None,
                    };
                    if jump_reduced == Some(true) {
                        rolls_jump_reduced += 1;
                    }
                    rolls.push(RollContinuityItem {
                        product: product.to_string(),
                        trading_day: day_iso.clone(),
                        roll_event: ev.clone(),
                        from_contract: prev_con.clone(),
                        to_contract: contract.clone(),
                        prev_day: prev_day.to_string(),
                        prev_close_hfq: Some(prev_c_hfq),
                        curr_open_hfq: curr_o_hfq,
                        curr_first_traded_open_hfq: curr_tr_o_hfq,
                        gap_delta: day.gap_delta_e9.map(|v| v as f64 / PRICE_SCALE_F64),
                        hfq_jump,
                        raw_jump,
                        ref_source: day.ref_source.clone().unwrap_or_default(),
                        jump_reduced,
                    });
                }
            }
        }
        if let Some(lc_raw) = last_close_raw {
            prev_active = Some((day.trading_day, contract.clone(), lc_raw + offset, lc_raw));
        }

        // Write HFQ kline Parquet atomically
        let out_path = args
            .output_root
            .join(exchange)
            .join(product)
            .join(format!("{day_key}.parquet"));
        if args.overwrite || !out_path.is_file() {
            write_hfq_kline_parquet(
                &out_path,
                schema,
                product,
                exchange,
                day,
                contract,
                day_start_ns,
                day_end_ns,
                &rows,
            )?;
            files_written += 1;
        } else {
            files_skipped_existing += 1;
        }
        written_days_set.insert(day_key.clone());
        total_rows += rows.len() as u64;
        if first_day.is_none() {
            first_day = Some(day_iso.clone());
        }
        last_day = Some(day_iso.clone());

        // Check 4: Cross-check vs `baseline_data_1min_hfq`
        if !args.no_baseline_check {
            if baseline_path.is_file() {
                baseline_days_checked += 1;
                let bs = read_baseline_hfq_summary(&baseline_path)?;
                if bs.first_offset_e9 != Some(day.offset_e9) {
                    baseline_offset_mismatches += 1;
                    baseline_flags.push(BaselineMismatchItem {
                        product: product.to_string(),
                        trading_day: day_iso.clone(),
                        contract: contract.clone(),
                        kind: "offset_mismatch".to_string(),
                        kline_rows: rows.len(),
                        baseline_rows: bs.rows,
                        kline_vol: day_vol,
                        baseline_vol: bs.total_vol,
                        vol_diff_pct: None,
                        matched_traded_mins: 0,
                        max_close_diff: None,
                        day_close_diff: None,
                        detail: format!(
                            "kline offset_e9={} vs baseline {:?}",
                            day.offset_e9, bs.first_offset_e9
                        ),
                    });
                }
                if bs.first_segment_id != Some(day.segment_id) {
                    baseline_seg_mismatches += 1;
                    baseline_flags.push(BaselineMismatchItem {
                        product: product.to_string(),
                        trading_day: day_iso.clone(),
                        contract: contract.clone(),
                        kind: "segment_mismatch".to_string(),
                        kline_rows: rows.len(),
                        baseline_rows: bs.rows,
                        kline_vol: day_vol,
                        baseline_vol: bs.total_vol,
                        vol_diff_pct: None,
                        matched_traded_mins: 0,
                        max_close_diff: None,
                        day_close_diff: None,
                        detail: format!(
                            "kline segment_id={} vs baseline {:?}",
                            day.segment_id, bs.first_segment_id
                        ),
                    });
                }

                // Volume parity check (flag if total vol >= 100 and differs by > 2%)
                let denom = (day_vol as f64).max(bs.total_vol);
                let vol_diff_pct = if denom > 0.0 {
                    Some(((day_vol as f64 - bs.total_vol).abs() / denom) * 100.0)
                } else {
                    Some(0.0)
                };
                if denom >= 100.0 && vol_diff_pct.unwrap_or(0.0) > 2.0 {
                    baseline_vol_flags += 1;
                    baseline_flags.push(BaselineMismatchItem {
                        product: product.to_string(),
                        trading_day: day_iso.clone(),
                        contract: contract.clone(),
                        kind: "volume_diff_gt_2pct".to_string(),
                        kline_rows: rows.len(),
                        baseline_rows: bs.rows,
                        kline_vol: day_vol,
                        baseline_vol: bs.total_vol,
                        vol_diff_pct,
                        matched_traded_mins: 0,
                        max_close_diff: None,
                        day_close_diff: None,
                        detail: format!(
                            "kline_vol={day_vol} vs baseline_vol={:.0} ({:.2}%)",
                            bs.total_vol,
                            vol_diff_pct.unwrap_or(0.0)
                        ),
                    });
                }

                // Close price parity on last traded minute (both Exchange vs Publication time converge at EOD)
                let mut matched = 0usize;
                let mut max_diff = 0.0f64;
                for (ts_ns, bc) in &bs.traded_closes {
                    if let Some(&kc) = kline_traded_closes.get(ts_ns) {
                        matched += 1;
                        let d = (kc - bc).abs();
                        if d > max_diff {
                            max_diff = d;
                        }
                    }
                }
                let day_close_diff = match (last_traded_close_hfq, bs.last_traded_close) {
                    (Some((_, kc)), Some((_, bc))) => Some((kc - bc).abs()),
                    _ => None,
                };
                // Flag if day close differs by > 0.5% of |price| (and > 1e-5)
                if let (Some(dcd), Some((_, bc))) = (day_close_diff, bs.last_traded_close) {
                    let scale = bc.abs().max(1.0);
                    if dcd > 1e-5 && (dcd / scale) > 0.005 {
                        baseline_close_flags += 1;
                        baseline_flags.push(BaselineMismatchItem {
                            product: product.to_string(),
                            trading_day: day_iso.clone(),
                            contract: contract.clone(),
                            kind: "day_close_diff_gt_0.5pct".to_string(),
                            kline_rows: rows.len(),
                            baseline_rows: bs.rows,
                            kline_vol: day_vol,
                            baseline_vol: bs.total_vol,
                            vol_diff_pct,
                            matched_traded_mins: matched,
                            max_close_diff: Some(max_diff),
                            day_close_diff: Some(dcd),
                            detail: format!(
                                "day_close_diff={dcd:.6} (scale={scale:.4}, matched_mins={matched})"
                            ),
                        });
                    }
                }
            } else {
                kline_only_days += 1;
            }
        }
    }

    // Check if baseline_data_1min_hfq has any extra days not in written_days_set
    if !args.no_baseline_check {
        let base_prod_dir = args.baseline_hfq_root.join(exchange).join(product);
        if let Ok(rd) = fs::read_dir(&base_prod_dir) {
            for ent in rd.flatten() {
                let name = ent.file_name().to_string_lossy().to_string();
                if let Some(stem) = name.strip_suffix(".parquet") {
                    if stem.len() == 8
                        && stem.bytes().all(|b| b.is_ascii_digit())
                        && !written_days_set.contains(stem)
                    {
                        baseline_only_days += 1;
                    }
                }
            }
        }
    }

    let elapsed_s = started.elapsed().as_secs_f64();
    eprintln!(
        "hfq_kline_done product={product:<4} ex={exchange:<5} written={files_written} skipped={files_skipped_existing} miss={missing_kline_days} rows={total_rows} err={integrity_errors} rolls={rolls_jump_reduced}/{bridged_rolls_checked} base_chk={baseline_days_checked} vol_flg={baseline_vol_flags} cls_flg={baseline_close_flags} sec={elapsed_s:.1}"
    );
    Ok((
        ProductAudit {
            product: product.to_string(),
            exchange: exchange.to_string(),
            total_schedule_days: schedule.len(),
            active_schedule_days,
            flat_days,
            files_written,
            files_skipped_existing,
            missing_kline_days,
            total_rows,
            first_day,
            last_day,
            integrity_errors,
            bridged_rolls_checked,
            rolls_jump_reduced,
            baseline_days_checked,
            baseline_only_days,
            kline_only_days,
            baseline_offset_mismatches,
            baseline_seg_mismatches,
            baseline_vol_flags,
            baseline_close_flags,
            elapsed_s,
        },
        anomalies,
        rolls,
        baseline_flags,
    ))
}

type LoadedMeta = (
    BTreeMap<String, Vec<HfqDay>>,
    HashMap<String, String>,
    HashMap<String, HashMap<(i32, String), BTreeSet<PathBuf>>>,
);

async fn load_metadata(args: &Args) -> Result<LoadedMeta> {
    let db_url = resolve_database_url(args.database_url.as_deref());
    let pg = PgPoolOptions::new()
        .max_connections(2)
        .connect(&db_url)
        .await
        .context("connect PostgreSQL")?;

    let ex_rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT product_root, exchange FROM public.cme_research_product_multipliers",
    )
    .fetch_all(&pg)
    .await
    .context("query cme_research_product_multipliers")?;
    let mut exchanges: HashMap<String, String> = HashMap::new();
    for (p, ex) in ex_rows {
        exchanges.insert(p.to_ascii_uppercase(), ex.to_ascii_uppercase());
    }

    type HfqRowTuple = (
        String,
        NaiveDate,
        Option<String>,
        Option<String>,
        i64,
        i64,
        Option<String>,
        Option<i64>,
        Option<String>,
    );
    let rows: Vec<HfqRowTuple> = sqlx::query_as(
        "SELECT product, trading_day, contract, ric, segment_id, offset_e9, \
                roll_event, gap_delta_e9, ref_source \
         FROM cme_roll.hfq_offsets \
         ORDER BY product, trading_day",
    )
    .fetch_all(&pg)
    .await
    .context("query cme_roll.hfq_offsets")?;
    pg.close().await;

    let filter_prods: Option<BTreeSet<String>> = if args.products.is_empty() {
        None
    } else {
        Some(
            args.products
                .iter()
                .map(|s| s.trim().to_ascii_uppercase())
                .filter(|s| !s.is_empty())
                .collect(),
        )
    };

    let mut schedules: BTreeMap<String, Vec<HfqDay>> = BTreeMap::new();
    for (p, td, con, ric, seg, off, rev, gd, rs) in rows {
        let pu = p.to_ascii_uppercase();
        if let Some(ref f) = filter_prods {
            if !f.contains(&pu) {
                continue;
            }
        }
        if let Some(s) = args.start {
            if td < s {
                continue;
            }
        }
        if let Some(e) = args.end {
            if td > e {
                continue;
            }
        }
        schedules.entry(pu).or_default().push(HfqDay {
            trading_day: td,
            contract: con,
            ric,
            segment_id: seg,
            offset_e9: off,
            roll_event: rev,
            gap_delta_e9: gd,
            ref_source: rs,
        });
    }

    if schedules.is_empty() {
        bail!("no matching rows found in cme_roll.hfq_offsets");
    }

    let opts = SqliteConnectOptions::new()
        .filename(&args.catalog)
        .read_only(true)
        .immutable(true);
    let mut sq = SqliteConnection::connect_with(&opts)
        .await
        .with_context(|| format!("open catalog {}", args.catalog.display()))?;

    let mut cat_map: HashMap<String, HashMap<(i32, String), BTreeSet<PathBuf>>> = HashMap::new();
    for prod in schedules.keys() {
        let dir_rows: Vec<(i32, String, String)> = sqlx::query_as(
            "SELECT DISTINCT utc_year, ric, directory \
             FROM directories WHERE product = ? AND utc_year >= 2019",
        )
        .bind(prod)
        .fetch_all(&mut sq)
        .await?;
        let entry = cat_map.entry(prod.clone()).or_default();
        for (yr, ric, dir) in dir_rows {
            entry
                .entry((yr, ric))
                .or_default()
                .insert(PathBuf::from(dir));
        }
    }
    sq.close().await?;

    Ok((schedules, exchanges, cat_map))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let started = Instant::now();
    let (schedules, exchanges, cat_map) = load_metadata(&args).await?;

    let products: Vec<String> = schedules.keys().cloned().collect();
    eprintln!(
        "lseg_hfq_kline start: products={} workers={} output={} baseline_check={}",
        products.len(),
        args.workers,
        args.output_root.display(),
        !args.no_baseline_check,
    );

    let schema = hfq_kline_schema();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(args.workers)
        .stack_size(16 * 1024 * 1024)
        .build()?;
    let empty_cat: HashMap<(i32, String), BTreeSet<PathBuf>> = HashMap::new();

    let results: Vec<(
        ProductAudit,
        Vec<IntegrityAnomaly>,
        Vec<RollContinuityItem>,
        Vec<BaselineMismatchItem>,
    )> = pool.install(|| {
        products
            .par_iter()
            .map(|prod| {
                let ex_upper = exchange_of_product(prod)
                    .map(|e| e.to_ascii_uppercase())
                    .or_else(|| exchanges.get(prod).cloned())
                    .unwrap_or_else(|| "CME".to_string());
                let sched = schedules.get(prod).map(Vec::as_slice).unwrap_or(&[]);
                let cat = cat_map.get(prod).unwrap_or(&empty_cat);
                process_product(prod, &ex_upper, sched, cat, &schema, &args)
            })
            .collect::<Result<_>>()
    })?;

    let mut audits = Vec::with_capacity(results.len());
    let mut all_anomalies = Vec::new();
    let mut all_rolls = Vec::new();
    let mut all_baseline_flags = Vec::new();
    for (a, an, rl, bf) in results {
        audits.push(a);
        all_anomalies.extend(an);
        all_rolls.extend(rl);
        all_baseline_flags.extend(bf);
    }

    let audit_dir = args.output_root.join("_audit");
    fs::create_dir_all(&audit_dir)?;

    let total_written: usize = audits.iter().map(|a| a.files_written).sum();
    let total_skipped: usize = audits.iter().map(|a| a.files_skipped_existing).sum();
    let total_missing: usize = audits.iter().map(|a| a.missing_kline_days).sum();
    let total_rows: u64 = audits.iter().map(|a| a.total_rows).sum();
    let total_integrity_err: usize = audits.iter().map(|a| a.integrity_errors).sum();
    let total_rolls: usize = audits.iter().map(|a| a.bridged_rolls_checked).sum();
    let total_rolls_reduced: usize = audits.iter().map(|a| a.rolls_jump_reduced).sum();
    let total_base_chk: usize = audits.iter().map(|a| a.baseline_days_checked).sum();
    let total_base_off_err: usize = audits.iter().map(|a| a.baseline_offset_mismatches).sum();
    let total_base_seg_err: usize = audits.iter().map(|a| a.baseline_seg_mismatches).sum();
    let total_base_vol_flg: usize = audits.iter().map(|a| a.baseline_vol_flags).sum();
    let total_base_cls_flg: usize = audits.iter().map(|a| a.baseline_close_flags).sum();
    let active_products = audits
        .iter()
        .filter(|a| a.files_written + a.files_skipped_existing > 0)
        .count();

    let summary = serde_json::json!({
        "status": "complete",
        "generated_utc": chrono::Utc::now().to_rfc3339(),
        "adjustment_method": "causal_forward_additive_hfq",
        "products_in_schedule": audits.len(),
        "active_products_delivered": active_products,
        "files_written": total_written,
        "files_skipped_existing": total_skipped,
        "missing_kline_days": total_missing,
        "total_rows": total_rows,
        "integrity_errors": total_integrity_err,
        "bridged_rolls_checked": total_rolls,
        "rolls_jump_reduced": total_rolls_reduced,
        "baseline_days_checked": total_base_chk,
        "baseline_offset_mismatches": total_base_off_err,
        "baseline_segment_mismatches": total_base_seg_err,
        "baseline_volume_flags_gt_2pct": total_base_vol_flg,
        "baseline_close_flags_gt_0_5pct": total_base_cls_flg,
        "elapsed_s": started.elapsed().as_secs_f64(),
        "products": audits,
    });
    fs::write(
        audit_dir.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    fs::write(
        audit_dir.join("anomalies.json"),
        serde_json::to_vec_pretty(&all_anomalies)?,
    )?;
    fs::write(
        audit_dir.join("roll_continuity.json"),
        serde_json::to_vec_pretty(&all_rolls)?,
    )?;
    fs::write(
        audit_dir.join("baseline_crosscheck.json"),
        serde_json::to_vec_pretty(&all_baseline_flags)?,
    )?;

    println!(
        "lseg_hfq_kline complete: prods={}/{} written={} skipped={} missing={} rows={} integrity_err={} rolls_reduced={}/{} base_chk={} off_err={} seg_err={} vol_flg={} cls_flg={} elapsed={:.1}s",
        active_products,
        audits.len(),
        total_written,
        total_skipped,
        total_missing,
        total_rows,
        total_integrity_err,
        total_rolls_reduced,
        total_rolls,
        total_base_chk,
        total_base_off_err,
        total_base_seg_err,
        total_base_vol_flg,
        total_base_cls_flg,
        started.elapsed().as_secs_f64(),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_rics_cover_two_and_one_digit_years() {
        assert_eq!(candidate_rics("ES", "2026-12"), vec!["ESZ26", "ESZ6"]);
        assert_eq!(candidate_rics("AD", "2020-03"), vec!["ADH20", "ADH0"]);
        assert_eq!(candidate_rics("CL", "2024-01"), vec!["CLF24", "CLF4"]);
        assert!(candidate_rics("ES", "bad").is_empty());
    }

    #[test]
    fn chicago_bounds_handle_cst_cdt_and_dst() {
        let d_cst = NaiveDate::from_ymd_opt(2025, 1, 2).unwrap();
        let (s, e) = chicago_trading_day_bounds(d_cst).unwrap();
        assert_eq!(e - s, 86_400);
        let d_cdt = NaiveDate::from_ymd_opt(2025, 7, 2).unwrap();
        let (s2, e2) = chicago_trading_day_bounds(d_cdt).unwrap();
        assert_eq!(e2 - s2, 86_400);
        let dates = utc_dates_covering(s, e).unwrap();
        assert_eq!(
            dates,
            vec![
                NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
                NaiveDate::from_ymd_opt(2025, 1, 2).unwrap(),
            ]
        );
    }
}
