//! Stitch dominant CME baseline minutes and apply strict additive back adjustment.

use anyhow::{anyhow, bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use mimalloc::MiMalloc;
use polars::prelude::{
    BooleanChunked, DataFrame, NamedFrom, NewChunkedArray, ParquetCompression, ParquetReader,
    ParquetWriter, SerReader, Series,
};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

const DEFAULT_INPUT: &str = "/mnt/hdd-raid5-72t/liang_torch/lseg_data/baseline_data_1min";
const DEFAULT_ROLL: &str = "/mnt/hdd-raid5-72t/liang_torch/lseg_data/cme_volume_roll_1d";
const DEFAULT_OUTPUT: &str = "/mnt/hdd-raid5-72t/liang_torch/lseg_data/baseline_data_1min_hfq";

const BASE_PRICE_COLUMNS: &[&str] = &[
    "open",
    "high",
    "low",
    "close",
    "vwap",
    "buy_vwap",
    "sell_vwap",
    "twap",
    "mid_price",
    "implied_vwap",
    "implied_twap",
];

#[derive(Parser, Debug)]
#[command(name = "cme_baseline_hfq_1min")]
struct Args {
    /// Read day-local offset_e9/segment_id; never apply future roll gaps.
    #[arg(long)]
    causal_roll: bool,
    /// Read unified causal offsets CSV exported by `cme-roll-hfq-offsets --export-csv`
    /// (`exchange,product,trading_day,contract,ric,segment_id,offset_e9`). Supports all products.
    #[arg(long)]
    offsets_csv: Option<PathBuf>,
    #[arg(long, default_value = DEFAULT_INPUT)]
    input_root: PathBuf,
    #[arg(long, default_value = DEFAULT_ROLL)]
    roll_root: PathBuf,
    #[arg(long, default_value = DEFAULT_OUTPUT)]
    output_root: PathBuf,
    #[arg(long, default_value = "2024-01-01")]
    start: NaiveDate,
    #[arg(long, default_value = "2026-06-01")]
    end: NaiveDate,
    #[arg(long, value_delimiter = ',', default_value = "ES,NQ,RTY,YM,GC,CL")]
    products: Vec<String>,
    #[arg(long, default_value_t = 4)]
    workers: usize,
    #[arg(long)]
    overwrite: bool,
    /// In --offsets-csv mode, skip (instead of failing) days where the dominant contract has 0 rows in baseline_data_1min.
    #[arg(long)]
    allow_missing_dominant: bool,
}

#[derive(Clone, Copy)]
struct ProductSpec {
    product: &'static str,
    exchange: &'static str,
}

const PRODUCTS: &[ProductSpec] = &[
    ProductSpec {
        product: "URO",
        exchange: "CME",
    },
    ProductSpec {
        product: "JY",
        exchange: "CME",
    },
    ProductSpec {
        product: "HG",
        exchange: "COMEX",
    },
    ProductSpec {
        product: "SI",
        exchange: "COMEX",
    },
    ProductSpec {
        product: "TU",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "FV",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "TY",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "TN",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "US",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "AUL",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "ES",
        exchange: "CME",
    },
    ProductSpec {
        product: "NQ",
        exchange: "CME",
    },
    ProductSpec {
        product: "RTY",
        exchange: "CME",
    },
    ProductSpec {
        product: "YM",
        exchange: "CBOT",
    },
    ProductSpec {
        product: "GC",
        exchange: "COMEX",
    },
    ProductSpec {
        product: "CL",
        exchange: "NYMEX",
    },
];

fn product_spec(product: &str) -> Result<ProductSpec> {
    PRODUCTS
        .iter()
        .copied()
        .find(|spec| spec.product == product)
        .ok_or_else(|| anyhow!("unsupported HFQ product {product:?}"))
}

#[derive(Clone, Debug)]
struct Adjustment {
    effective_day: NaiveDate,
    value: Option<f64>,
    skipped: bool,
}

#[derive(Clone)]
struct ProductInputs {
    dominants: BTreeMap<NaiveDate, String>,
    adjustments: Vec<Adjustment>,
}

#[derive(Clone)]
struct OffsetMeta {
    contract_id: String,
    segment_id: i64,
    offset_e9: i64,
}

#[derive(Clone)]
struct Job {
    product: String,
    day: NaiveDate,
    ric: String,
    gap: f64,
    causal: Option<cme_roll_metadata::Day>,
    offset_meta: Option<OffsetMeta>,
    input: PathBuf,
    output: PathBuf,
}

#[derive(Serialize)]
struct CoverageRow {
    exchange: String,
    product: String,
    trading_day: String,
    status: String,
    ric: String,
    gap: Option<f64>,
    input_file: String,
    output_file: String,
}

fn header_index(headers: &csv::StringRecord, name: &str) -> Result<usize> {
    headers
        .iter()
        .position(|value| value == name)
        .with_context(|| format!("CSV is missing column {name}"))
}

fn parse_bool(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "t" => Ok(true),
        "false" | "0" | "f" | "" => Ok(false),
        other => bail!("invalid boolean {other:?}"),
    }
}

fn load_product_inputs(root: &Path, spec: ProductSpec) -> Result<ProductInputs> {
    let dir = root.join(spec.exchange).join(spec.product);
    let dominant_path = dir.join("dominant.csv");
    let adjustment_path = dir.join("adjustment.csv");

    let mut dominant_reader = csv::Reader::from_path(&dominant_path)
        .with_context(|| format!("open {}", dominant_path.display()))?;
    let headers = dominant_reader.headers()?.clone();
    let day_index = header_index(&headers, "trading_day")?;
    let ric_index = header_index(&headers, "ric")?;
    let mut dominants = BTreeMap::new();
    for record in dominant_reader.records() {
        let record = record?;
        let day = NaiveDate::parse_from_str(record.get(day_index).unwrap_or(""), "%Y-%m-%d")?;
        let ric = record.get(ric_index).unwrap_or("").trim();
        if !ric.is_empty() {
            dominants.insert(day, ric.to_string());
        }
    }

    let mut adjustment_reader = csv::Reader::from_path(&adjustment_path)
        .with_context(|| format!("open {}", adjustment_path.display()))?;
    let headers = adjustment_reader.headers()?.clone();
    let effective_index = header_index(&headers, "effective_trading_day")?;
    let value_index = header_index(&headers, "adjustment_value")?;
    let skipped_index = header_index(&headers, "skipped")?;
    let mut adjustments = Vec::new();
    for record in adjustment_reader.records() {
        let record = record?;
        let text = record.get(value_index).unwrap_or("").trim();
        let value = if text.is_empty() {
            None
        } else {
            let value = text.parse::<f64>()?;
            if !value.is_finite() {
                bail!("non-finite adjustment in {}", adjustment_path.display());
            }
            Some(value)
        };
        adjustments.push(Adjustment {
            effective_day: NaiveDate::parse_from_str(
                record.get(effective_index).unwrap_or(""),
                "%Y-%m-%d",
            )?,
            value,
            skipped: parse_bool(record.get(skipped_index).unwrap_or(""))?,
        });
    }
    adjustments.sort_by_key(|row| row.effective_day);
    Ok(ProductInputs {
        dominants,
        adjustments,
    })
}

fn gap_before(adjustments: &[Adjustment], day: NaiveDate) -> Result<Option<f64>> {
    let mut gap = 0.0;
    for adjustment in adjustments {
        if day >= adjustment.effective_day {
            continue;
        }
        if adjustment.skipped {
            return Ok(None);
        }
        if let Some(value) = adjustment.value {
            gap += value;
        }
    }
    if !gap.is_finite() {
        bail!("HFQ gap is not finite for {day}");
    }
    Ok(Some(gap))
}

fn list_jobs(args: &Args) -> Result<(Vec<Job>, Vec<CoverageRow>)> {
    if args.end <= args.start || args.workers == 0 {
        bail!("invalid date range or worker count");
    }
    if args.output_root.to_string_lossy().contains("drop_special")
        || args.output_root == args.input_root
    {
        bail!("refusing unsafe HFQ output {}", args.output_root.display());
    }
    if args.offsets_csv.is_some() {
        return list_offsets_csv_jobs(args);
    }
    if args.causal_roll {
        if args.output_root == Path::new(DEFAULT_OUTPUT) {
            bail!("causal HFQ requires a separate --output-root");
        }
        return list_causal_jobs(args);
    }
    let mut jobs = Vec::new();
    let mut coverage = Vec::new();
    for requested in &args.products {
        let product = requested.trim().to_ascii_uppercase();
        let spec = product_spec(&product)?;
        if cme_roll_metadata::exchange(&product).is_some() {
            bail!("new products require --causal-roll");
        }
        let metadata = load_product_inputs(&args.roll_root, spec)?;
        let dir = args.input_root.join(spec.exchange).join(spec.product);
        for entry in fs::read_dir(&dir).with_context(|| format!("read {}", dir.display()))? {
            let input = entry?.path();
            if input.extension().and_then(|value| value.to_str()) != Some("parquet") {
                continue;
            }
            let stem = input
                .file_stem()
                .and_then(|value| value.to_str())
                .unwrap_or("");
            let Ok(day) = NaiveDate::parse_from_str(stem, "%Y%m%d") else {
                continue;
            };
            if day < args.start || day >= args.end {
                continue;
            }
            let output = args
                .output_root
                .join(spec.exchange)
                .join(spec.product)
                .join(format!("{stem}.parquet"));
            let mut row = CoverageRow {
                exchange: spec.exchange.to_string(),
                product: spec.product.to_string(),
                trading_day: day.to_string(),
                status: String::new(),
                ric: metadata.dominants.get(&day).cloned().unwrap_or_default(),
                gap: None,
                input_file: input.display().to_string(),
                output_file: output.display().to_string(),
            };
            let Some(ric) = metadata.dominants.get(&day) else {
                row.status = "no_dominant".to_string();
                coverage.push(row);
                continue;
            };
            let Some(gap) = gap_before(&metadata.adjustments, day)? else {
                row.status = "incomplete_adjustment_path".to_string();
                coverage.push(row);
                continue;
            };
            row.gap = Some(gap);
            if output.exists() && !args.overwrite {
                row.status = "existing".to_string();
                coverage.push(row);
                continue;
            }
            row.status = "ready".to_string();
            coverage.push(row);
            jobs.push(Job {
                product: spec.product.to_string(),
                day,
                ric: ric.clone(),
                gap,
                causal: None,
                offset_meta: None,
                input,
                output,
            });
        }
    }
    jobs.sort_by(|left, right| {
        left.day
            .cmp(&right.day)
            .then(left.product.cmp(&right.product))
    });
    coverage.sort_by(|left, right| {
        left.trading_day
            .cmp(&right.trading_day)
            .then(left.product.cmp(&right.product))
    });
    Ok((jobs, coverage))
}

fn list_causal_jobs(args: &Args) -> Result<(Vec<Job>, Vec<CoverageRow>)> {
    let mut jobs = Vec::new();
    let mut coverage = Vec::new();
    let mut products = std::collections::BTreeSet::new();
    for product in &args.products {
        let product = product.trim().to_ascii_uppercase();
        if !products.insert(product.clone()) {
            bail!("duplicate product {product}");
        }
        let spec = product_spec(&product)?;
        let dir = Path::new(spec.exchange).join(&product);
        let daily = cme_roll_metadata::read_daily(
            &args.roll_root.join(&dir).join("dominant.csv"),
            &product,
        )?;
        let mut selected = 0;
        for (day, meta) in daily.range(args.start..args.end) {
            let name = format!("{}.parquet", day.format("%Y%m%d"));
            let input = args.input_root.join(&dir).join(&name);
            let output = args.output_root.join(&dir).join(&name);
            if output.exists() && !args.overwrite {
                bail!("output exists: {}", output.display());
            }
            if meta.selected() {
                if !input.is_file() {
                    bail!("missing required causal baseline {}", input.display());
                }
                jobs.push(Job {
                    product: product.clone(),
                    day: *day,
                    ric: meta.ric.clone(),
                    gap: meta.offset(),
                    causal: Some(meta.clone()),
                    offset_meta: None,
                    input: input.clone(),
                    output: output.clone(),
                });
                selected += 1;
            } else if output.exists() {
                bail!("stale output on exit_only day: {}", output.display());
            }
            coverage.push(CoverageRow {
                exchange: spec.exchange.to_owned(),
                product: product.clone(),
                trading_day: day.to_string(),
                status: if meta.selected() {
                    "ready"
                } else {
                    "exit_only"
                }
                .to_owned(),
                ric: meta.ric.clone(),
                gap: meta.selected().then(|| meta.offset()),
                input_file: input.display().to_string(),
                output_file: output.display().to_string(),
            });
        }
        if selected == 0 {
            bail!("no selected causal days for {product} in requested range");
        }
    }
    jobs.sort_by_key(|j| (j.day, j.product.clone()));
    coverage.sort_by_key(|r| (r.trading_day.clone(), r.product.clone()));
    Ok((jobs, coverage))
}

fn list_offsets_csv_jobs(args: &Args) -> Result<(Vec<Job>, Vec<CoverageRow>)> {
    let csv_path = args.offsets_csv.as_ref().context("missing --offsets-csv")?;
    let filter_products: Option<std::collections::BTreeSet<String>> = if args.products.is_empty()
        || (args.products.len() == 1 && args.products[0].eq_ignore_ascii_case("ALL"))
    {
        None
    } else {
        Some(
            args.products
                .iter()
                .map(|p| p.trim().to_ascii_uppercase())
                .filter(|p| !p.is_empty())
                .collect(),
        )
    };
    let mut reader =
        csv::Reader::from_path(csv_path).with_context(|| format!("open {}", csv_path.display()))?;
    let headers = reader.headers()?.clone();
    let ex_i = header_index(&headers, "exchange")?;
    let prod_i = header_index(&headers, "product")?;
    let day_i = header_index(&headers, "trading_day")?;
    let contract_i = header_index(&headers, "contract")?;
    let ric_i = header_index(&headers, "ric")?;
    let seg_i = header_index(&headers, "segment_id")?;
    let off_i = header_index(&headers, "offset_e9")?;

    let mut jobs = Vec::new();
    let mut coverage = Vec::new();
    for record in reader.records() {
        let rec = record?;
        let exchange = rec.get(ex_i).unwrap_or("").trim().to_ascii_uppercase();
        let product = rec.get(prod_i).unwrap_or("").trim().to_ascii_uppercase();
        if let Some(ref allow) = filter_products {
            if !allow.contains(&product) {
                continue;
            }
        }
        let day = NaiveDate::parse_from_str(rec.get(day_i).unwrap_or("").trim(), "%Y-%m-%d")?;
        if day < args.start || day >= args.end {
            continue;
        }
        let contract = rec.get(contract_i).unwrap_or("").trim();
        let ric = rec.get(ric_i).unwrap_or("").trim().to_string();
        let segment_id: i64 = rec.get(seg_i).unwrap_or("0").trim().parse()?;
        let offset_e9: i64 = rec.get(off_i).unwrap_or("0").trim().parse()?;
        let name = format!("{}.parquet", day.format("%Y%m%d"));
        let input = args.input_root.join(&exchange).join(&product).join(&name);
        let output = args.output_root.join(&exchange).join(&product).join(&name);

        if contract.is_empty() {
            coverage.push(CoverageRow {
                exchange,
                product,
                trading_day: day.to_string(),
                status: "flat".to_string(),
                ric,
                gap: None,
                input_file: input.display().to_string(),
                output_file: output.display().to_string(),
            });
            continue;
        }
        let gap = offset_e9 as f64 / 1_000_000_000.0;
        if !input.is_file() {
            coverage.push(CoverageRow {
                exchange,
                product,
                trading_day: day.to_string(),
                status: "missing_baseline_input".to_string(),
                ric,
                gap: Some(gap),
                input_file: input.display().to_string(),
                output_file: output.display().to_string(),
            });
            continue;
        }
        if output.exists() && !args.overwrite {
            coverage.push(CoverageRow {
                exchange,
                product,
                trading_day: day.to_string(),
                status: "existing".to_string(),
                ric,
                gap: Some(gap),
                input_file: input.display().to_string(),
                output_file: output.display().to_string(),
            });
            continue;
        }
        let contract_id = format!("{exchange}:{product}:{contract}");
        coverage.push(CoverageRow {
            exchange,
            product: product.clone(),
            trading_day: day.to_string(),
            status: "ready".to_string(),
            ric: ric.clone(),
            gap: Some(gap),
            input_file: input.display().to_string(),
            output_file: output.display().to_string(),
        });
        jobs.push(Job {
            product,
            day,
            ric,
            gap,
            causal: None,
            offset_meta: Some(OffsetMeta {
                contract_id,
                segment_id,
                offset_e9,
            }),
            input,
            output,
        });
    }
    jobs.sort_by_key(|j| (j.day, j.product.clone()));
    coverage.sort_by_key(|r| (r.trading_day.clone(), r.product.clone()));
    Ok((jobs, coverage))
}

fn shift_column(df: &mut DataFrame, name: &str, gap: f64) -> Result<()> {
    let values = df
        .column(name)
        .with_context(|| format!("missing HFQ price column {name}"))?
        .f64()?
        .into_iter()
        .map(|value| value.map(|price| price + gap))
        .collect::<Vec<_>>();
    df.replace(name, Series::new(name.into(), values))?;
    Ok(())
}

fn valid_adjusted_l1(bid: f64, ask: f64) -> bool {
    bid.is_finite() && ask.is_finite() && ask >= bid
}

fn valid_adjusted_l1_pair(bid: Option<f64>, ask: Option<f64>) -> bool {
    matches!((bid, ask), (None, None))
        || matches!((bid, ask), (Some(bid), Some(ask)) if valid_adjusted_l1(bid, ask))
}

fn apply_hfq(mut df: DataFrame, job: &Job) -> Result<DataFrame> {
    if let Some(meta) = &job.offset_meta {
        let cid = df.column("contract_id")?.str()?;
        let mask = BooleanChunked::from_iter_values(
            "mask".into(),
            cid.into_iter()
                .map(|value| value == Some(meta.contract_id.as_str())),
        );
        df = df.filter(&mask)?;
        if df.height() == 0 {
            bail!(
                "{} {} dominant contract_id {} (ric={}) is absent",
                job.product,
                job.day,
                meta.contract_id,
                job.ric
            );
        }
        df.with_column(Series::new(
            "segment_id".into(),
            vec![meta.segment_id; df.height()],
        ))?;
        df.with_column(Series::new(
            "offset_e9".into(),
            vec![meta.offset_e9; df.height()],
        ))?;
    } else {
        let ric = df.column("ric")?.str()?;
        let mask = BooleanChunked::from_iter_values(
            "mask".into(),
            ric.into_iter().map(|value| value == Some(job.ric.as_str())),
        );
        df = df.filter(&mask)?;
        if df.height() == 0 {
            bail!(
                "{} {} dominant RIC {} is absent",
                job.product,
                job.day,
                job.ric
            );
        }
        if let Some(meta) = &job.causal {
            if df
                .column("contract_id")?
                .str()?
                .into_iter()
                .any(|v| v != Some(meta.contract_id.as_str()))
            {
                bail!(
                    "causal source contract_id mismatch for {} {}",
                    job.product,
                    job.day
                );
            }
            df.with_column(Series::new(
                "segment_id".into(),
                vec![meta.segment_id; df.height()],
            ))?;
            df.with_column(Series::new(
                "offset_e9".into(),
                vec![meta.offset_e9; df.height()],
            ))?;
        }
    }
    df.replace(
        "contract_id",
        Series::new("contract_id".into(), vec![job.product.clone(); df.height()]),
    )?;
    for &name in BASE_PRICE_COLUMNS {
        shift_column(&mut df, name, job.gap)?;
    }
    for side in ["bid", "ask"] {
        for level in 0..10 {
            shift_column(&mut df, &format!("{side}{level}p"), job.gap)?;
        }
    }
    let timestamps = df.column("ts")?.i64()?;
    let bids = df.column("bid0p")?.f64()?;
    let asks = df.column("ask0p")?.f64()?;
    let mut previous = None;
    for index in 0..df.height() {
        let ts = timestamps.get(index).context("null HFQ ts")?;
        if let Some(meta) = &job.causal {
            if ts
                .checked_mul(1_000_000_000)
                .is_none_or(|ns| ns < meta.effective_ns)
            {
                bail!(
                    "HFQ row precedes causal decision effectiveness {} {}",
                    job.product,
                    job.day
                );
            }
        }
        if previous.is_some_and(|value| ts <= value) {
            bail!("{} {} timestamps are not increasing", job.product, job.day);
        }
        previous = Some(ts);
        if !valid_adjusted_l1_pair(bids.get(index), asks.get(index)) {
            bail!(
                "{} {} invalid adjusted L1 row {index}",
                job.product,
                job.day
            );
        }
    }
    Ok(df)
}

fn write_parquet_atomic(path: &Path, mut df: DataFrame) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("parquet.tmp");
    let result = (|| -> Result<()> {
        ParquetWriter::new(File::create(&tmp)?)
            .with_compression(ParquetCompression::Zstd(None))
            .finish(&mut df)?;
        fs::rename(&tmp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn process_job(job: &Job, allow_missing: bool) -> Result<u64> {
    let file = File::open(&job.input).with_context(|| format!("open {}", job.input.display()))?;
    let df = ParquetReader::new(file)
        .set_low_memory(true)
        .finish()
        .with_context(|| format!("read {}", job.input.display()))?;
    let df = match apply_hfq(df, job) {
        Ok(df) => df,
        Err(err) if allow_missing && format!("{err:#}").contains("is absent") => {
            eprintln!(
                "hfq_skip_absent product={} day={} ric={}: {err:#}",
                job.product, job.day, job.ric
            );
            return Ok(0);
        }
        Err(err) => return Err(err),
    };
    let rows = df.height() as u64;
    write_parquet_atomic(&job.output, df)?;
    Ok(rows)
}

fn write_coverage(path: &Path, rows: &[CoverageRow]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut writer = csv::Writer::from_path(path)?;
    for row in rows {
        writer.serialize(row)?;
    }
    writer.flush()?;
    Ok(())
}

fn run() -> Result<()> {
    let args = Arc::new(Args::parse());
    let (jobs, coverage) = list_jobs(&args)?;
    let coverage_path = args.output_root.join("_audit").join("coverage.csv");
    write_coverage(&coverage_path, &coverage)?;
    let mut status_counts = HashMap::new();
    for row in &coverage {
        *status_counts.entry(row.status.as_str()).or_insert(0usize) += 1;
    }
    eprintln!(
        "hfq_start jobs={} coverage={} statuses={:?} output={}",
        jobs.len(),
        coverage.len(),
        status_counts,
        args.output_root.display()
    );
    if jobs.is_empty() {
        return Ok(());
    }
    // OS workers avoid reentrant rayon work stealing while Polars waits on its own pool.
    let allow_missing = args.allow_missing_dominant;
    let next = AtomicUsize::new(0);
    let done = AtomicUsize::new(0);
    let total_rows = AtomicU64::new(0);
    let total_jobs = jobs.len();
    std::thread::scope(|scope| -> Result<()> {
        let mut handles = Vec::new();
        for _ in 0..args.workers {
            handles.push(
                std::thread::Builder::new()
                    .name("cme-hfq-worker".to_string())
                    .stack_size(32 * 1024 * 1024)
                    .spawn_scoped(scope, || -> Result<()> {
                        loop {
                            let i = next.fetch_add(1, Ordering::Relaxed);
                            if i >= total_jobs {
                                break;
                            }
                            let r = process_job(&jobs[i], allow_missing)?;
                            total_rows.fetch_add(r, Ordering::Relaxed);
                            let n = done.fetch_add(1, Ordering::Relaxed) + 1;
                            if n.is_multiple_of(2000) {
                                eprintln!("hfq_progress done={n}/{total_jobs}");
                            }
                        }
                        Ok(())
                    })?,
            );
        }
        for h in handles {
            h.join().map_err(|_| anyhow!("HFQ worker panicked"))??;
        }
        Ok(())
    })?;
    let rows = total_rows.load(Ordering::Relaxed);
    eprintln!("hfq_complete files={} rows={rows}", jobs.len());
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("cme_baseline_hfq_1min failed: {error:#}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_gap_stops_before_skipped_roll() {
        let rows = vec![
            Adjustment {
                effective_day: NaiveDate::from_ymd_opt(2024, 12, 18).unwrap(),
                value: Some(-0.4),
                skipped: false,
            },
            Adjustment {
                effective_day: NaiveDate::from_ymd_opt(2025, 2, 18).unwrap(),
                value: None,
                skipped: true,
            },
            Adjustment {
                effective_day: NaiveDate::from_ymd_opt(2025, 3, 19).unwrap(),
                value: Some(-0.2),
                skipped: false,
            },
        ];
        assert_eq!(
            gap_before(&rows, NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()).unwrap(),
            None
        );
        assert_eq!(
            gap_before(&rows, NaiveDate::from_ymd_opt(2025, 2, 18).unwrap()).unwrap(),
            Some(-0.2)
        );
    }

    #[test]
    fn additive_adjusted_l1_may_cross_zero() {
        assert!(valid_adjusted_l1(-11.01, -10.99));
        assert!(valid_adjusted_l1(0.0, 0.01));
        assert!(!valid_adjusted_l1(-10.0, -10.01));
        assert!(!valid_adjusted_l1(f64::NAN, 1.0));
    }

    #[test]
    fn quote_free_baseline_rows_are_valid_hfq_input() {
        assert!(valid_adjusted_l1_pair(None, None));
        assert!(!valid_adjusted_l1_pair(Some(1.0), None));
    }
}
