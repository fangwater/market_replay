//! Daily CN futures post-market job.
//!
//! For every complete trading day not yet processed:
//!   1. `cn_futures_l2`                      Tonglian msg -> production RocksDB (done days are skipped)
//!   2. `export_baseline_1min`               RocksDB -> staging parquet (untrimmed)
//!   3. `trim_cn_futures_continuous_sessions` staging -> production baseline_data_1min
//!      (fixed session snapshot, the one recorded in the archive's _provenance)
//!   4. `fill_1min_size_buckets`             size buckets of exactly this run's days, thresholds =
//!      dominant-by-day P50/P90 of the complete preceding month (shared with the live bars)
//!   5. audit + DingTalk summary; any failure stops the run and is notified.

mod sessions_upgrade;
use anyhow::{bail, ensure, Context, Result};
use chrono::{NaiveDate, NaiveTime, Utc};
use chrono_tz::Asia::Shanghai;
use clap::{Parser, Subcommand};
use cn_futures_l2::export_1min::read_day_parquet;
use cn_futures_l2::multipliers::{load_multiplier_catalog, ProductMultiplier};
use cn_futures_l2::source::http::{Archive, Catalog};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Instant;

mod roll;

/// CFFEX trades day sessions only: its file marks a directory of an open day.
const DAY_MARKER: &str = "mdl_21_1_0.csv";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    msg_root: PathBuf,
    /// When set, msg_root is a private local cache populated before replay.
    msg_http_url: Option<String>,
    rocksdb_dir: PathBuf,
    /// Production baseline_data_1min (trim output root, holds _provenance).
    baseline_root: PathBuf,
    /// Untrimmed export staging; day files are removed after success.
    staging_root: PathBuf,
    log_dir: PathBuf,
    state_file: PathBuf,
    /// Directory with the pipeline binaries; default: next to cn-daily.
    #[serde(default)]
    bin_dir: Option<PathBuf>,
    session_api: String,
    /// Must equal the snapshot in baseline_root/_provenance (trim refuses otherwise).
    session_as_of: String,
    #[serde(default = "d_replay_workers")]
    replay_workers: usize,
    #[serde(default = "d_workers")]
    export_workers: usize,
    #[serde(default = "d_workers")]
    fill_workers: usize,
    /// Shanghai wall time after which the current day counts as complete.
    #[serde(default = "d_ready")]
    ready_after: String,
    #[serde(default = "d_host")]
    host_tag: String,
    dingtalk_webhook_env: String,
    dingtalk_secret_env: String,
    /// Size-class thresholds (`dominant_by_day/<YYYYMM>/<PRODUCT>.json`).
    #[serde(default)]
    threshold_dir: Option<PathBuf>,
    /// Dominant-contract maintenance (see roll.rs); disabled when unset.
    #[serde(default)]
    roll_root: Option<PathBuf>,
    #[serde(default = "d_roll_start")]
    roll_start: String,
    #[serde(default = "d_roll_rule")]
    roll_rule: String,
}
fn d_roll_start() -> String {
    "2019-01-01".into()
}
fn d_roll_rule() -> String {
    "local_rqdata_rule0".into()
}
/// `max`, but never more than the CPUs of this host.
fn host_workers(max: usize) -> usize {
    std::thread::available_parallelism().map_or(max, |n| n.get().min(max))
}
fn d_replay_workers() -> usize {
    host_workers(32)
}
fn d_workers() -> usize {
    host_workers(8)
}
fn d_ready() -> String {
    "16:00".into()
}
fn d_host() -> String {
    "market_replay".into()
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    last_done: Option<NaiveDate>,
    #[serde(default)]
    history: Vec<RunRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RunRecord {
    day: NaiveDate,
    finished_utc: String,
    ok: bool,
    detail: String,
}

#[derive(Parser)]
#[command(
    name = "cn-daily",
    about = "Daily CN futures RocksDB + baseline_data_1min job"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Process pending complete trading days (default), or an explicit range.
    Run {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        /// First day to process when there is no state yet (or to reprocess).
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        /// Re-trim even if the production file exists.
        #[arg(long)]
        overwrite: bool,
        #[arg(long)]
        no_notify: bool,
        /// Check HTTP source samples (if configured) and print the plan without writing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Audit already-produced days without running the pipeline.
    Audit {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        day: String,
    },
    /// Show state and the next pending days.
    Status {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Send a test DingTalk message.
    TestNotify {
        /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

fn parse_day(s: &str) -> Result<NaiveDate> {
    let c = s.trim().replace('-', "");
    NaiveDate::parse_from_str(&c, "%Y%m%d").with_context(|| format!("invalid date {s:?}"))
}

/// cn-daily of `config/market_replay.toml`: every path under `roots.cn_data`,
/// the production archive `roots.cn_archive` and its session snapshot.
fn load_config(path: Option<&Path>) -> Result<Config> {
    config_from_site(&mr_config::Site::load(path)?)
}

fn config_from_site(site: &mr_config::Site) -> Result<Config> {
    let cfg = Config {
        msg_root: site.cn("msg_http_daily"),
        msg_http_url: Some(site.sources.tonglian_msg.clone()),
        rocksdb_dir: site.cn("cn_l2_rocksdb"),
        baseline_root: site.roots.cn_archive.clone(),
        staging_root: site.cn("staging/baseline_data_1min_untrimmed"),
        log_dir: site.cn("logs/cn_daily"),
        state_file: site.cn("cn_daily_state.json"),
        bin_dir: None,
        session_api: site.session_api(),
        session_as_of: site.cn_session_as_of()?,
        replay_workers: d_replay_workers(),
        export_workers: d_workers(),
        fill_workers: d_workers(),
        ready_after: d_ready(),
        host_tag: site.host_tag(),
        dingtalk_webhook_env: mr_config::DINGTALK_WEBHOOK_ENV.into(),
        dingtalk_secret_env: mr_config::DINGTALK_SECRET_ENV.into(),
        threshold_dir: Some(site.cn("size_thresholds")),
        roll_root: Some(site.cn("roll")),
        roll_start: d_roll_start(),
        roll_rule: d_roll_rule(),
    };
    if let Some(url) = &cfg.msg_http_url {
        Archive::validate(url, &cfg.msg_root)?;
    }
    ensure!(
        cfg.replay_workers > 0 && cfg.export_workers > 0 && cfg.fill_workers > 0,
        "workers must be positive"
    );
    ensure!(
        cfg.staging_root != cfg.baseline_root,
        "staging_root must differ from baseline_root"
    );
    parse_day(&cfg.session_as_of)?;
    NaiveTime::parse_from_str(&cfg.ready_after, "%H:%M").context("ready_after must be HH:MM")?;
    Ok(cfg)
}

fn load_state(path: &Path) -> Result<State> {
    if !path.exists() {
        return Ok(State::default());
    }
    serde_json::from_slice(&fs::read(path)?).with_context(|| format!("parse {path:?}"))
}

fn save_state(path: &Path, state: &State) -> Result<()> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p)?;
    }
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(state)?)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Natural-day directories that hold a full open day.
fn trading_days(msg_root: &Path) -> Result<Vec<NaiveDate>> {
    let mut days: Vec<NaiveDate> = fs::read_dir(msg_root)
        .with_context(|| format!("list {msg_root:?}"))?
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let day = NaiveDate::parse_from_str(&name, "%Y%m%d").ok()?;
            e.path().join(DAY_MARKER).exists().then_some(day)
        })
        .collect();
    days.sort_unstable();
    Ok(days)
}

fn latest_complete(days: &[NaiveDate], ready_after: NaiveTime) -> Option<NaiveDate> {
    let now = Utc::now().with_timezone(&Shanghai);
    let today = now.date_naive();
    days.iter()
        .rev()
        .copied()
        .find(|d| *d < today || (*d == today && now.time() >= ready_after))
}

struct Inputs {
    days: Vec<NaiveDate>,
    http: Option<(Archive, Catalog)>,
}

impl Inputs {
    fn load(cfg: &Config, from: NaiveDate, end: Option<NaiveDate>) -> Result<Self> {
        if let Some(url) = &cfg.msg_http_url {
            let archive = Archive::new(url)?;
            let today = Utc::now().with_timezone(&Shanghai).date_naive();
            let catalog = archive.catalog(
                from,
                end.unwrap_or(today).min(today),
                cn_futures_l2::DEFAULT_LOOKBACK_DAYS,
            )?;
            Ok(Self {
                days: catalog.trading_days(),
                http: Some((archive, catalog)),
            })
        } else {
            Ok(Self {
                days: trading_days(&cfg.msg_root)?,
                http: None,
            })
        }
    }

    fn pending(
        &self,
        cfg: &Config,
        from: NaiveDate,
        end: Option<NaiveDate>,
    ) -> Result<Vec<NaiveDate>> {
        let ready = NaiveTime::parse_from_str(&cfg.ready_after, "%H:%M")?;
        let latest =
            latest_complete(&self.days, ready).context("no complete trading day in msg source")?;
        let end = end.unwrap_or(latest).min(latest);
        Ok(self
            .days
            .iter()
            .copied()
            .filter(|d| *d >= from && *d <= end)
            .collect())
    }
}

fn first_pending(state: &State, start: Option<NaiveDate>) -> Result<NaiveDate> {
    match (start, state.last_done) {
        (Some(s), _) => Ok(s),
        (None, Some(last)) => last.succ_opt().context("date overflow"),
        (None, None) => bail!("no state yet: pass --start for the first run"),
    }
}

/// A processed day: audit plus per-step timings (seconds).
type Done = (NaiveDate, DayAudit, Vec<(&'static str, f64)>);

struct Step {
    name: &'static str,
    bin: &'static str,
    args: Vec<String>,
}

fn steps(cfg: &Config, day: NaiveDate, overwrite: bool) -> Vec<Step> {
    let d = day.format("%Y-%m-%d").to_string();
    let p = |p: &Path| p.display().to_string();
    let mut trim = vec![
        "--dataset".into(),
        "baseline1min".into(),
        "--baseline-in-root".into(),
        p(&cfg.staging_root),
        "--baseline-out-root".into(),
        p(&cfg.baseline_root),
        "--start".into(),
        d.clone(),
        "--end".into(),
        d.clone(),
        "--session-api".into(),
        cfg.session_api.clone(),
        "--session-as-of".into(),
        cfg.session_as_of.clone(),
        "--workers".into(),
        cfg.export_workers.to_string(),
    ];
    if overwrite {
        trim.push("--overwrite".into());
    }
    vec![
        Step {
            name: "回放",
            bin: "cn_futures_l2",
            args: vec![
                "--msg-root".into(),
                p(&cfg.msg_root),
                "--rocksdb-dir".into(),
                p(&cfg.rocksdb_dir),
                "--start".into(),
                d.clone(),
                "--end".into(),
                d.clone(),
                "--workers".into(),
                cfg.replay_workers.to_string(),
            ],
        },
        Step {
            name: "导出",
            bin: "export_baseline_1min",
            args: vec![
                "--rocksdb-dir".into(),
                p(&cfg.rocksdb_dir),
                "--out-root".into(),
                p(&cfg.staging_root),
                "--start".into(),
                d.clone(),
                "--end".into(),
                d.clone(),
                "--workers".into(),
                cfg.export_workers.to_string(),
                "--overwrite".into(),
            ],
        },
        Step {
            name: "时段裁剪",
            bin: "trim_cn_futures_continuous_sessions",
            args: trim,
        },
    ]
    .into_iter()
    .chain(roll_extract_steps(cfg, day))
    .collect()
}

/// One EOD cross-section extraction per exchange for the dominant table.
fn roll_extract_steps(cfg: &Config, day: NaiveDate) -> Vec<Step> {
    let Some(root) = &cfg.roll_root else {
        return Vec::new();
    };
    let d = day.format("%Y-%m-%d").to_string();
    roll::EXCHANGES
        .iter()
        .map(|ex| Step {
            name: "主力截面",
            bin: "cn_futures_roll",
            args: vec![
                "--msg-root".into(),
                cfg.msg_root.display().to_string(),
                "--exchange".into(),
                ex.to_string(),
                "--start".into(),
                d.clone(),
                "--end".into(),
                d.clone(),
                "--workers".into(),
                "6".into(),
                "--output".into(),
                roll::staging_file(root, day, ex).display().to_string(),
            ],
        })
        .collect()
}

fn roll_replay_steps(cfg: &Config, root: &Path, end: NaiveDate) -> Vec<Step> {
    roll::EXCHANGES
        .iter()
        .map(|ex| Step {
            name: "主力重算",
            bin: "cn_roll_replay",
            args: vec![
                "--eod-input".into(),
                root.join("eod")
                    .join(format!("{ex}_eod.csv"))
                    .display()
                    .to_string(),
                "--exchange".into(),
                ex.to_string(),
                "--start".into(),
                cfg.roll_start.clone(),
                "--end".into(),
                end.format("%Y-%m-%d").to_string(),
                "--rule".into(),
                cfg.roll_rule.clone(),
                "--output-dir".into(),
                root.join("result.new").display().to_string(),
            ],
        })
        .collect()
}

/// Size buckets use the shared dominant-by-day thresholds of the complete
/// preceding month (`cn_futures_l2::size_thresholds`). The tool rewrites exactly
/// `[first, last]` — the days processed by this run — and nothing else, so days
/// filled by an older rule are never touched.
fn fill_step(cfg: &Config, first: NaiveDate, last: NaiveDate) -> Step {
    Step {
        name: "大小单分桶",
        bin: "fill_1min_size_buckets",
        args: [
            "--rocksdb-dir".into(),
            cfg.rocksdb_dir.display().to_string(),
            "--root".into(),
            cfg.baseline_root.display().to_string(),
            "--start".into(),
            first.format("%Y-%m-%d").to_string(),
            "--end".into(),
            last.format("%Y-%m-%d").to_string(),
            "--workers".into(),
            cfg.fill_workers.to_string(),
        ]
        .into_iter()
        .chain(size_inputs(cfg))
        .collect(),
    }
}

/// Threshold files and dominant tables of this site, never the tool's defaults.
fn size_inputs(cfg: &Config) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(dir) = &cfg.threshold_dir {
        args.extend(["--threshold-dir".into(), dir.display().to_string()]);
    }
    if let Some(root) = &cfg.roll_root {
        args.extend([
            "--dominant-dir".into(),
            root.join("result").display().to_string(),
        ]);
    }
    args
}

/// The one range this run fills: first and last processed day (the pending days
/// are consecutive trading days after `last_done`, so nothing else lies between).
fn fill_range(days: &[NaiveDate]) -> Option<(NaiveDate, NaiveDate)> {
    Some((*days.iter().min()?, *days.iter().max()?))
}

fn bin_dir(cfg: &Config) -> Result<PathBuf> {
    match &cfg.bin_dir {
        Some(d) => Ok(d.clone()),
        None => Ok(std::env::current_exe()?
            .parent()
            .context("exe has no dir")?
            .to_path_buf()),
    }
}

/// Runs one step, appending stdout/stderr to the day log; returns seconds.
fn run_step(bin: &Path, step: &Step, log: &Path) -> Result<f64> {
    let t = Instant::now();
    let mut f = OpenOptions::new().create(true).append(true).open(log)?;
    writeln!(
        f,
        "\n=== {} {} {}",
        Utc::now().to_rfc3339(),
        step.bin,
        step.args.join(" ")
    )?;
    let status = Command::new(bin.join(step.bin))
        .args(&step.args)
        .stdin(Stdio::null())
        .stdout(f.try_clone()?)
        .stderr(f.try_clone()?)
        .status()
        .with_context(|| format!("spawn {}", step.bin))?;
    ensure!(status.success(), "{} exited with {status}", step.bin);
    Ok(t.elapsed().as_secs_f64())
}

/// Products a failed 导出 / 时段裁剪 step names as not onboarded yet (no verified multiplier, or no
/// continuous sessions in the snapshot), read from this step's log text.
fn unready_products(log_text: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let word = |t: &str| -> String {
        t.chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect::<String>()
            .to_ascii_uppercase()
    };
    for line in log_text.lines() {
        if let Some(rest) = line
            .split("missing verified volume_multiple for product=")
            .nth(1)
        {
            let p = word(rest);
            if !p.is_empty() {
                out.insert(p);
            }
        }
        if let Some(rest) = line.split("has no active rows for ").nth(1) {
            if let Some((_, prod)) = rest.split_once('.') {
                let p = word(prod);
                if !p.is_empty() {
                    out.insert(p);
                }
            }
        }
    }
    out
}

/// Products already in the production archive (the ones that are onboarded).
fn archived_products(baseline_root: &Path) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for ex in fs::read_dir(baseline_root).into_iter().flatten().flatten() {
        if ex.file_name().to_string_lossy().starts_with('_') {
            continue;
        }
        for p in fs::read_dir(ex.path()).into_iter().flatten().flatten() {
            out.insert(p.file_name().to_string_lossy().to_ascii_uppercase());
        }
    }
    out
}

fn onboarding_text(day: NaiveDate, products: &BTreeSet<String>) -> String {
    format!(
        "{day} 新品种未就绪，已跳过（其余品种照常归档）：{}\n补齐：1) 乘数写入 PostgreSQL（交易所公告 + 成交额恒等式，增量 SQL 放 preprocess/database/）；2) cn_futures_core::segments::exchange_of 加映射；3) 参考数据里有该品种时段（OpenCTP 没有时用 LISTING_ALIASES 并带证据），升级 _provenance 和 session_as_of。补齐后用 cn-daily run --start {day} --end {day} --overwrite 补跑这一天。",
        products.iter().cloned().collect::<Vec<_>>().join(" ")
    )
}

fn tail(path: &Path, n: usize) -> String {
    let Ok(f) = File::open(path) else {
        return String::new();
    };
    let lines: Vec<String> = BufReader::new(f).lines().map_while(Result::ok).collect();
    lines[lines.len().saturating_sub(n)..].join("\n")
}

#[derive(Debug, Default, Serialize)]
struct DayAudit {
    day: NaiveDate,
    files: usize,
    rows: usize,
    traded_minutes: usize,
    contracts: usize,
    per_exchange: BTreeMap<String, usize>,
    products: BTreeSet<String>,
    vwap_checked: usize,
    vwap_outside: usize,
    no_multiplier: BTreeSet<String>,
    missing_vs_prev: Vec<String>,
    new_vs_prev: Vec<String>,
}

fn day_files(root: &Path, day: NaiveDate) -> Result<Vec<(String, String, PathBuf)>> {
    let name = format!("{}.parquet", day.format("%Y%m%d"));
    let mut out = Vec::new();
    if !root.exists() {
        return Ok(out);
    }
    for ex in fs::read_dir(root)?.filter_map(|e| e.ok()) {
        let exn = ex.file_name().to_string_lossy().into_owned();
        if exn.starts_with('_') || !ex.path().is_dir() {
            continue;
        }
        for prod in fs::read_dir(ex.path())?.filter_map(|e| e.ok()) {
            let f = prod.path().join(&name);
            if f.exists() {
                out.push((
                    exn.clone(),
                    prod.file_name().to_string_lossy().into_owned(),
                    f,
                ));
            }
        }
    }
    out.sort();
    Ok(out)
}

fn audit(
    cfg: &Config,
    day: NaiveDate,
    prev: Option<NaiveDate>,
    catalog: &HashMap<String, ProductMultiplier>,
) -> Result<DayAudit> {
    let mut a = DayAudit {
        day,
        ..DayAudit::default()
    };
    let mut contracts = BTreeSet::new();
    for (ex, product, path) in day_files(&cfg.baseline_root, day)? {
        let rows = read_day_parquet(&path)?;
        a.files += 1;
        *a.per_exchange.entry(ex).or_default() += 1;
        a.products.insert(product.clone());
        let mult = catalog
            .get(&product.to_ascii_uppercase())
            .filter(|m| m.verified && m.volume_multiple > 0.0)
            .map(|m| m.volume_multiple);
        if mult.is_none() {
            a.no_multiplier.insert(product.clone());
        }
        for r in &rows {
            a.rows += 1;
            contracts.insert(r.contract_id.clone());
            if r.volume <= 0.0 {
                continue;
            }
            a.traded_minutes += 1;
            if let (Some(m), Some(h), Some(l)) = (mult, r.high, r.low) {
                let vwap = r.amount / r.volume / m;
                let tol = h.abs().max(1.0) * 1e-8;
                a.vwap_checked += 1;
                if !(vwap >= l - tol && vwap <= h + tol) {
                    a.vwap_outside += 1;
                }
            }
        }
    }
    a.contracts = contracts.len();
    if let Some(prev) = prev {
        let before: BTreeSet<String> = day_files(&cfg.baseline_root, prev)?
            .into_iter()
            .map(|(_, p, _)| p)
            .collect();
        if !before.is_empty() {
            a.missing_vs_prev = before.difference(&a.products).cloned().collect();
            a.new_vs_prev = a.products.difference(&before).cloned().collect();
        }
    }
    Ok(a)
}

fn summarize(a: &DayAudit, timings: &[(&str, f64)]) -> String {
    let pct = if a.vwap_checked > 0 {
        a.vwap_outside as f64 * 100.0 / a.vwap_checked as f64
    } else {
        0.0
    };
    let ex: Vec<String> = a
        .per_exchange
        .iter()
        .map(|(k, v)| format!("{k} {v}"))
        .collect();
    let mut s = format!(
        "TradDay {}：{} 个品种文件 / {} 行 / 有成交分钟 {} / 合约 {}\n各所：{}\nVWAP 落在快照高低价外：{:.2}%（{}/{}）",
        a.day, a.files, a.rows, a.traded_minutes, a.contracts, ex.join("，"), pct, a.vwap_outside, a.vwap_checked
    );
    if !a.missing_vs_prev.is_empty() {
        s.push_str(&format!(
            "\n⚠ 比上一交易日缺少品种：{}",
            a.missing_vs_prev.join(" ")
        ));
    }
    if !a.new_vs_prev.is_empty() {
        s.push_str(&format!("\n新增品种：{}", a.new_vs_prev.join(" ")));
    }
    if !a.no_multiplier.is_empty() {
        s.push_str(&format!(
            "\n⚠ 无已验证乘数：{}",
            a.no_multiplier
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(" ")
        ));
    }
    if !timings.is_empty() {
        let t: Vec<String> = timings
            .iter()
            .map(|(n, s)| format!("{n} {s:.0}s"))
            .collect();
        s.push_str(&format!("\n耗时：{}", t.join("，")));
    }
    s
}

fn remove_staging_day(root: &Path, day: NaiveDate) -> Result<usize> {
    let files = day_files(root, day)?;
    for (_, _, f) in &files {
        fs::remove_file(f)?;
    }
    Ok(files.len())
}

/// What the push is for: a problem of the day's data, not statistics. Missing
/// products, products without a verified multiplier and newly listed products
/// (which need setup) are problems; VWAP shares, row counts and timings stay in
/// the log and the state file.
fn problems_of(a: &DayAudit) -> Option<String> {
    let mut parts = Vec::new();
    if !a.missing_vs_prev.is_empty() {
        parts.push(format!("缺少品种 {}", a.missing_vs_prev.join(" ")));
    }
    if !a.no_multiplier.is_empty() {
        parts.push(format!(
            "无已验证乘数 {}",
            a.no_multiplier
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(" ")
        ));
    }
    if !a.new_vs_prev.is_empty() {
        parts.push(format!("新增品种（需配置）{}", a.new_vs_prev.join(" ")));
    }
    if parts.is_empty() {
        None
    } else {
        Some(format!("{}：{}", a.day, parts.join("；")))
    }
}

/// One short line for a failed step: first line of the error plus the log path.
fn failure_text(day: NaiveDate, step: &str, err: &anyhow::Error, log: &Path) -> String {
    let first = format!("{err:#}");
    let first = first.lines().next().unwrap_or("").to_string();
    format!("{day} {step} 失败：{first}\n日志 {}", log.display())
}

fn notify(cfg: &Config, enabled: bool, title: &str, body: &str) {
    let text = format!("[{}] 国内期货日处理 {title}\n{body}", cfg.host_tag);
    eprintln!("{text}");
    if !enabled {
        return;
    }
    match dingtalk::DingTalk::from_env(&cfg.dingtalk_webhook_env, &cfg.dingtalk_secret_env) {
        Ok(Some(d)) => {
            if let Err(e) = d.send_text(&text) {
                eprintln!("cn-daily: DingTalk send failed: {e:#}");
            }
        }
        Ok(None) => eprintln!(
            "cn-daily: {} unset; DingTalk notification skipped",
            cfg.dingtalk_webhook_env
        ),
        Err(e) => eprintln!("cn-daily: DingTalk config invalid: {e:#}"),
    }
}

fn run(
    cfg_in: &Config,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    overwrite: bool,
    notify_on: bool,
    dry_run: bool,
) -> Result<()> {
    let mut cfg_owned = cfg_in.clone();
    let cfg = cfg_in;
    let _lock = if dry_run {
        None
    } else {
        fs::create_dir_all(&cfg.log_dir)?;
        fs::create_dir_all(&cfg.staging_root)?;
        let lock = File::create(cfg.staging_root.join(".cn_daily.lock"))?;
        if lock.try_lock().is_err() {
            bail!(
                "another cn-daily run holds {:?}",
                cfg.staging_root.join(".cn_daily.lock")
            );
        }
        Some(lock)
    };
    let mut state = load_state(&cfg.state_file)?;
    let from = first_pending(&state, start)?;
    let inputs = Inputs::load(cfg, from, end)?;
    let days = inputs.pending(cfg, from, end)?;
    let all_days = &inputs.days;
    eprintln!(
        "cn-daily: pending {:?}",
        days.iter().map(|d| d.to_string()).collect::<Vec<_>>()
    );
    let today = Utc::now()
        .with_timezone(&chrono_tz::Asia::Shanghai)
        .date_naive()
        .to_string();
    let decision = sessions_upgrade::check(&cfg.baseline_root, &cfg.session_api, &today);
    if dry_run {
        match &decision {
            Ok(sessions_upgrade::Decision::Unchanged) => {}
            Ok(sessions_upgrade::Decision::Upgrade {
                as_of, products, ..
            }) => println!(
                "session snapshot: would upgrade {} -> {as_of} (new {})",
                cfg.session_as_of,
                products.iter().cloned().collect::<Vec<_>>().join(" ")
            ),
            Ok(sessions_upgrade::Decision::Review { detail, .. }) => {
                println!("session snapshot: needs review: {detail}")
            }
            Err(e) => println!("session snapshot: check failed: {e:#}"),
        }
        for d in &days {
            if let Some((archive, catalog)) = &inputs.http {
                archive.prepare_day(None, catalog, *d)?;
            }
            for s in steps(cfg, *d, overwrite) {
                println!("{d} {} {} {}", s.name, s.bin, s.args.join(" "));
            }
        }
        if let Some((first, last)) = fill_range(&days) {
            let s = fill_step(cfg, first, last);
            println!("{last} {} {} {}", s.name, s.bin, s.args.join(" "));
        }
        return Ok(());
    }
    if days.is_empty() {
        eprintln!("cn-daily: nothing to do");
        return Ok(());
    }
    match decision {
        Ok(sessions_upgrade::Decision::Unchanged) => {}
        Ok(sessions_upgrade::Decision::Upgrade {
            as_of,
            added,
            products,
            sessions,
        }) => {
            sessions_upgrade::apply(
                &cfg.baseline_root,
                &cfg.session_api,
                &as_of,
                &added,
                &products,
                &sessions,
            )?;
            let names = products.iter().cloned().collect::<Vec<_>>().join(" ");
            notify(
                cfg,
                notify_on,
                "时段快照自动升级",
                &format!(
                    "{} -> {as_of}：只新增品种 {names} 的交易时段，已有品种不变。\n新品种的乘数仍需核实后写入 PostgreSQL；market-replay-server 重启后实时分钟才包含新品种。",
                    cfg.session_as_of
                ),
            );
            cfg_owned.session_as_of = as_of;
        }
        Ok(sessions_upgrade::Decision::Review { as_of, detail }) => notify(
            cfg,
            notify_on,
            "时段快照需人工确认",
            &format!(
                "参考服务的快照 {as_of} 与归档 {} 不同：{detail}。继续按 {} 裁剪；确认后按 AGENTS.md 的流程升级。",
                cfg.session_as_of, cfg.session_as_of
            ),
        ),
        Err(e) => eprintln!("cn-daily: session snapshot check failed: {e:#}"),
    }
    let cfg = &cfg_owned;
    let cache = inputs
        .http
        .as_ref()
        .map(|(archive, _)| archive.lock(&cfg.msg_root))
        .transpose()?;
    let bins = bin_dir(cfg)?;
    let catalog = load_multiplier_catalog().context("load PostgreSQL multipliers")?;
    let mut done: Vec<Done> = Vec::new();
    let summary_of = |done: &[Done]| {
        done.iter()
            .map(|(_, a, t)| summarize(a, t))
            .collect::<Vec<_>>()
            .join("\n\n")
    };
    // Records the failure, notifies (with what already succeeded) and aborts.
    let fail = |state: &mut State,
                day: NaiveDate,
                step: &Step,
                err: anyhow::Error,
                log: &Path|
     -> Result<()> {
        let detail = format!(
            "{day} {} 失败：{err:#}\n日志 {}\n{}",
            step.name,
            log.display(),
            tail(log, 12)
        );
        state.history.push(RunRecord {
            day,
            finished_utc: Utc::now().to_rfc3339(),
            ok: false,
            detail: detail.clone(),
        });
        save_state(&cfg.state_file, state)?;
        let mut body = failure_text(day, step.name, &err, log);
        if step.bin == "cn_futures_l2" && detail.contains("marked writing") {
            body.push_str(
                "\n需要人工处理：上次回放中断，按 cn_futures_l2 文档 reset 该交易日后重跑。",
            );
        }
        notify(cfg, notify_on, "失败", &body);
        bail!("{day} {} failed", step.name)
    };
    for day in &days {
        let day = *day;
        let log = cfg
            .log_dir
            .join(format!("cn_daily_{}.log", day.format("%Y%m%d")));
        let mut timings = Vec::new();
        if let Some((archive, catalog)) = &inputs.http {
            let start = Instant::now();
            if let Err(e) = archive.prepare_day(cache.as_ref(), catalog, day) {
                let step = Step {
                    name: "HTTP 行情校验",
                    bin: "cn-daily",
                    args: vec![],
                };
                return fail(&mut state, day, &step, e, &log);
            }
            timings.push(("HTTP 行情", start.elapsed().as_secs_f64()));
        }
        if let Some(root) = &cfg.roll_root {
            fs::create_dir_all(roll::staging_file(root, day, "x").parent().expect("parent"))?;
        }
        let mut skipped: BTreeSet<String> = BTreeSet::new();
        for mut step in steps(cfg, day, overwrite) {
            let mark = fs::metadata(&log).map(|m| m.len()).unwrap_or(0);
            let mut result = run_step(&bins, &step, &log);
            // A product that is not onboarded yet must not stop the whole archive: retry this step for the
            // products already in the archive, and report the skipped ones (never a default multiplier).
            if result.is_err() && matches!(step.name, "导出" | "时段裁剪") {
                let text = fs::read(&log)
                    .map(|b| {
                        String::from_utf8_lossy(&b[(mark as usize).min(b.len())..]).into_owned()
                    })
                    .unwrap_or_default();
                let unready = unready_products(&text);
                let known: Vec<String> = archived_products(&cfg.baseline_root)
                    .difference(&unready)
                    .cloned()
                    .collect();
                if !unready.is_empty() && !known.is_empty() {
                    skipped.extend(unready);
                    step.args.push("--product".into());
                    step.args.push(known.join(","));
                    result = run_step(&bins, &step, &log);
                }
            }
            match result {
                Ok(secs) => timings.push((step.name, secs)),
                Err(e) => return fail(&mut state, day, &step, e, &log),
            }
        }
        if !skipped.is_empty() {
            let text = onboarding_text(day, &skipped);
            eprintln!("cn-daily: {text}");
            notify(cfg, notify_on, "新品种未就绪", &text);
        }
        let prev = all_days.iter().rev().copied().find(|d| *d < day);
        let a = audit(cfg, day, prev, &catalog)?;
        ensure!(a.files > 0, "{day}: no production files after trim");
        fs::write(
            cfg.log_dir
                .join(format!("cn_daily_{}_audit.json", day.format("%Y%m%d"))),
            serde_json::to_vec_pretty(&a)?,
        )?;
        eprintln!("cn-daily: {day} replay/export/trim ok");
        done.push((day, a, timings));
    }
    if let Some((first, end)) = fill_range(&days) {
        let step = fill_step(cfg, first, end);
        let log = cfg
            .log_dir
            .join(format!("cn_daily_fill_{}.log", end.format("%Y%m%d")));
        match run_step(&bins, &step, &log) {
            Ok(secs) => {
                // Attribute the fill time to the last processed day.
                if let Some((_, _, t)) = done.iter_mut().rev().find(|(d, _, _)| *d == end) {
                    t.push((step.name, secs));
                }
            }
            Err(e) => return fail(&mut state, end, &step, e, &log),
        }
    }
    let mut roll_text = String::new();
    if let (Some(root), Some(last)) = (&cfg.roll_root, days.last().copied()) {
        let log = cfg
            .log_dir
            .join(format!("cn_daily_roll_{}.log", last.format("%Y%m%d")));
        let t = Instant::now();
        for day in &days {
            let rows = roll::merge_day(root, *day).with_context(|| format!("merge EOD {day}"))?;
            eprintln!("cn-daily: {day} merged {rows} EOD rows");
        }
        let new_dir = root.join("result.new");
        if new_dir.exists() {
            fs::remove_dir_all(&new_dir)?;
        }
        for step in roll_replay_steps(cfg, root, last) {
            if let Err(e) = run_step(&bins, &step, &log) {
                return fail(&mut state, last, &step, e, &log);
            }
        }
        let check = roll::check_history(&root.join("result"), &new_dir)
            .and_then(|()| roll::report(&new_dir))
            .and_then(|r| roll::publish(root, &new_dir).map(|()| r));
        match check {
            Ok(r) => {
                eprintln!(
                    "cn-daily: roll through {} products {} ({:.0}s)",
                    r.through,
                    r.products,
                    t.elapsed().as_secs_f64()
                );
                if !r.rolled_today.is_empty() || !r.rolling_next.is_empty() {
                    let part = |label: &str, v: &[String]| {
                        (!v.is_empty()).then(|| format!("{label} {}", v.join("，")))
                    };
                    roll_text = [
                        part("今日换月", &r.rolled_today),
                        part("明日换月", &r.rolling_next),
                    ]
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
                    .join("；");
                }
                fs::write(
                    cfg.log_dir
                        .join(format!("cn_daily_roll_{}.json", last.format("%Y%m%d"))),
                    serde_json::to_vec_pretty(&r)?,
                )?;
            }
            Err(e) => {
                let step = Step {
                    name: "主力发布",
                    bin: "cn_roll_replay",
                    args: Vec::new(),
                };
                return fail(&mut state, last, &step, e, &log);
            }
        }
    }
    for (day, a, timings) in &done {
        let removed = remove_staging_day(&cfg.staging_root, *day)?;
        eprintln!("cn-daily: {day} done, staging files removed {removed}");
        state.last_done = Some(state.last_done.map_or(*day, |l| l.max(*day)));
        state.history.push(RunRecord {
            day: *day,
            finished_utc: Utc::now().to_rfc3339(),
            ok: true,
            detail: summarize(a, timings),
        });
    }
    let keep = state.history.len().saturating_sub(200);
    state.history.drain(..keep);
    save_state(&cfg.state_file, &state)?;
    // Push only what needs attention: problems with the data. A normal run is
    // logged (full summary) but not pushed; roll changes are one short separate line.
    eprintln!("{}", summary_of(&done));
    let problems: Vec<String> = done.iter().filter_map(|(_, a, _)| problems_of(a)).collect();
    if !problems.is_empty() {
        notify(cfg, notify_on, "有问题", &problems.join("\n"));
    }
    if !roll_text.is_empty() {
        notify(cfg, notify_on, "换月", &roll_text);
    }
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Run {
            config,
            start,
            end,
            overwrite,
            no_notify,
            dry_run,
        } => {
            let cfg = load_config(config.as_deref())?;
            run(
                &cfg,
                start.as_deref().map(parse_day).transpose()?,
                end.as_deref().map(parse_day).transpose()?,
                overwrite,
                !no_notify,
                dry_run,
            )
        }
        Cmd::Audit { config, day } => {
            let cfg = load_config(config.as_deref())?;
            let day = parse_day(&day)?;
            let days = Inputs::load(&cfg, day, Some(day))?.days;
            let prev = days.iter().rev().copied().find(|d| *d < day);
            let a = audit(&cfg, day, prev, &load_multiplier_catalog()?)?;
            println!("{}", summarize(&a, &[]));
            Ok(())
        }
        Cmd::Status { config } => {
            let cfg = load_config(config.as_deref())?;
            let state = load_state(&cfg.state_file)?;
            println!("last_done: {:?}", state.last_done);
            for r in state.history.iter().rev().take(5) {
                println!(
                    "{} ok={} {}",
                    r.day,
                    r.ok,
                    r.detail.lines().next().unwrap_or("")
                );
            }
            match first_pending(&state, None)
                .and_then(|from| Inputs::load(&cfg, from, None)?.pending(&cfg, from, None))
            {
                Ok(p) => println!(
                    "pending: {:?}",
                    p.iter().map(|d| d.to_string()).collect::<Vec<_>>()
                ),
                Err(e) => println!("pending: {e:#}"),
            }
            Ok(())
        }
        Cmd::TestNotify { config } => {
            let cfg = load_config(config.as_deref())?;
            let d =
                dingtalk::DingTalk::from_env(&cfg.dingtalk_webhook_env, &cfg.dingtalk_secret_env)?
                    .with_context(|| format!("{} is not set", cfg.dingtalk_webhook_env))?;
            d.send_text(&format!(
                "[{}] 国内期货 1min 日处理：钉钉连通性测试",
                cfg.host_tag
            ))?;
            println!("sent");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_text_is_only_about_problems() {
        let day = NaiveDate::from_ymd_opt(2026, 11, 17).unwrap();
        let mut a = DayAudit {
            day,
            files: 80,
            rows: 270_000,
            vwap_checked: 100,
            vwap_outside: 7, // statistics never make a push
            ..Default::default()
        };
        assert_eq!(problems_of(&a), None);
        a.missing_vs_prev = vec!["SN".into()];
        a.no_multiplier.insert("XX".into());
        a.new_vs_prev = vec!["SO".into()];
        let text = problems_of(&a).unwrap();
        assert!(text.contains("缺少品种 SN") && text.contains("无已验证乘数 XX"));
        assert!(text.contains("新增品种（需配置）SO") && !text.contains("VWAP"));
    }

    #[test]
    fn failure_push_is_one_line_plus_the_log_path() {
        let day = NaiveDate::from_ymd_opt(2026, 11, 17).unwrap();
        let err = anyhow::anyhow!("exit status 1\nlong\nstderr tail");
        let text = failure_text(day, "回放", &err, Path::new("/x/cn_daily.log"));
        assert_eq!(
            text,
            "2026-11-17 回放 失败：exit status 1\n日志 /x/cn_daily.log"
        );
    }

    #[test]
    fn names_products_that_are_not_onboarded() {
        let log = "Error: missing verified volume_multiple for product=LI\nError: continuous-session snapshot 2026-11-14 has no active rows for GFEX.XY\nother";
        let got: Vec<_> = unready_products(log).into_iter().collect();
        assert_eq!(got, vec!["LI".to_string(), "XY".to_string()]);
        assert!(unready_products("all fine").is_empty());
    }

    #[test]
    fn trading_days_require_cffex_marker() {
        let t = tempfile::tempdir().unwrap();
        for (d, marker) in [("20261112", true), ("20261113", true), ("20261114", false)] {
            fs::create_dir_all(t.path().join(d)).unwrap();
            fs::write(
                t.path()
                    .join(d)
                    .join(if marker { DAY_MARKER } else { "mdl_22_1_0.csv" }),
                "",
            )
            .unwrap();
        }
        let days = trading_days(t.path()).unwrap();
        assert_eq!(
            days,
            vec![
                parse_day("20261112").unwrap(),
                parse_day("20261113").unwrap()
            ]
        );
    }

    #[test]
    fn size_buckets_fill_exactly_the_days_of_this_run() {
        let cfg: Config = toml::from_str(
            "msg_root=\"/m\"\nrocksdb_dir=\"/r\"\nbaseline_root=\"/b\"\nstaging_root=\"/s\"\n\
             log_dir=\"/l\"\nstate_file=\"/st.json\"\nsession_api=\"http://x\"\n\
             session_as_of=\"2026-09-08\"\ndingtalk_webhook_env=\"W\"\ndingtalk_secret_env=\"S\"\n",
        )
        .unwrap();
        let s = steps(&cfg, parse_day("20261113").unwrap(), false);
        assert_eq!(
            s.iter().map(|s| s.bin).collect::<Vec<_>>(),
            vec![
                "cn_futures_l2",
                "export_baseline_1min",
                "trim_cn_futures_continuous_sessions",
            ]
        );
        assert!(!s[2].args.contains(&"--overwrite".to_string()));
        let days: Vec<NaiveDate> = ["20261029", "20261030", "20261102", "20261113"]
            .iter()
            .map(|d| parse_day(d).unwrap())
            .collect();
        // One range: the first and last day of the run, never the month start.
        let (first, last) = fill_range(&days).unwrap();
        assert_eq!(
            (first, last),
            (
                parse_day("20261029").unwrap(),
                parse_day("20261113").unwrap()
            )
        );
        assert!(fill_range(&[]).is_none());
        let one = [parse_day("20261117").unwrap()];
        assert_eq!(
            fill_range(&one),
            Some((
                parse_day("20261117").unwrap(),
                parse_day("20261117").unwrap()
            ))
        );
        let fill = fill_step(&cfg, first, last).args;
        let i = fill.iter().position(|a| a == "--start").unwrap();
        assert_eq!(
            (fill[i + 1].as_str(), fill[i + 3].as_str()),
            ("2026-10-29", "2026-11-13")
        );
    }
}
