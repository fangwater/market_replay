//! `trade_special_split`: move the special trades of the delivered `trade.parquet`
//! into `special.parquet` (standard `docs/lseg/trade_normal_special.md`, user
//! decision 2026-12-21; rules in `lseg_delivery::trade_split`).
//!
//! Every RIC-day `<root>/<exchange>/<year>/<RIC>/<YYYYMMDD>/` whose `trade.parquet`
//! holds a special row gets a new `trade.parquet` (normal rows, original order)
//! and a new `special.parquet` (existing special rows plus the moved rows, merged
//! by `ts_utc_ns`). Values are never changed; each output is read back and checked
//! against an independent conservation check before it is used.
//!
//! Modes:
//! - `--staging <dir>`: write the two files under `<dir>/<relative path>`; the
//!   delivery disk is only read.
//! - `--in-place --backup-root <dir>`: replace the delivered files. The originals
//!   are copied to `<backup-root>/<relative path>` first (`safe_replace`; the
//!   backup root must be off the delivery disk) and, once backed up, they are the
//!   input of every rerun, so an interrupted run is simply run again. A RIC-day
//!   that had no `special.parquet` gets a `special.absent` marker in the backup.
//!   The user approved this one-off rewrite of the delivered history on 2026-12-21.
//!   Run it only while no `lseg-daily` task is publishing.
//! - `--in-place --redo`: walk the backup root instead of the delivery tree, i.e.
//!   every RIC-day an earlier run changed, and bring it to the current rules from
//!   the backed-up originals: split again, or restore the originals exactly when
//!   the current rules find no special trade there (2026-12-22: the first run used
//!   wider rules, see the standard's section 5).
//!
//! A RIC-day is finished when its delivered files carry the current standard in
//! the footer (`trade_class_standard`), or, for a restored RIC-day, when they are
//! the originals again (no `trade_class` key).
//!
//! Only problems are written (`--report` JSON summary plus a CSV of failed
//! directories next to it); a failed directory is left untouched.
use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use lseg_delivery::limits::{AGGREGATION_WORKERS, TRADE_SPLIT_WORKERS};
use lseg_delivery::trade_split::{self, Split};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Parser, Debug)]
struct Args {
    /// Delivery root, e.g. /mnt/nfs/30.100_cta_data/lseg.
    #[arg(long)]
    root: PathBuf,
    /// Write the outputs here instead of touching the delivery disk.
    #[arg(long, conflicts_with = "in_place")]
    staging: Option<PathBuf>,
    /// Replace the delivered files (one-off, approved 2026-12-21).
    #[arg(long, requires = "backup_root")]
    in_place: bool,
    /// Off-delivery directory for the originals (`--in-place`).
    #[arg(long)]
    backup_root: Option<PathBuf>,
    /// Redo every RIC-day of the backup root under the current rules (`--in-place`).
    #[arg(long, requires = "in_place")]
    redo: bool,
    /// First UTC day directory, YYYYMMDD.
    #[arg(long)]
    from: String,
    /// Last UTC day directory, YYYYMMDD (inclusive).
    #[arg(long)]
    to: String,
    /// Only these exchange directories (default: all except meta).
    #[arg(long, value_delimiter = ',')]
    exchanges: Vec<String>,
    /// Worker threads (default AGGREGATION_WORKERS, at most TRADE_SPLIT_WORKERS).
    #[arg(long, default_value_t = AGGREGATION_WORKERS)]
    workers: usize,
    /// JSON summary; failed directories go to `<report>.problems.csv`.
    #[arg(long)]
    report: PathBuf,
}

#[derive(Clone, Debug)]
struct Job {
    exchange: String,
    rel: PathBuf,
}

#[derive(Default, Serialize, Clone)]
struct Stats {
    dirs: u64,
    split: u64,
    already_done: u64,
    no_special: u64,
    restored: u64,
    failed: u64,
    trade_rows_in: u64,
    special_rows_in: u64,
    moved_rows: u64,
    moved_volume: u64,
    moved_s2_no_quote: u64,
    moved_s3_cme_auction: u64,
    moved_s4_eurex: u64,
    original_trade_bytes_of_split_dirs: u64,
    original_special_bytes_of_split_dirs: u64,
}

enum Outcome {
    /// In place: replaced by an earlier run (trade backup present and the
    /// delivered trade.parquet already carries the normal class).
    Finished,
    /// In place: the current rules find no special trade; originals restored.
    Restored,
    NoSpecial {
        trade_rows: u64,
        special_rows: u64,
    },
    Done {
        split: Box<SplitStats>,
        already: bool,
    },
}

struct SplitStats {
    trade_rows: u64,
    special_rows: u64,
    moved: u64,
    moved_volume: u64,
    by_rule: [u64; 3],
    trade_bytes: u64,
    special_bytes: u64,
}

fn valid_day(s: &str) -> bool {
    s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit())
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        valid_day(&args.from) && valid_day(&args.to),
        "--from/--to must be YYYYMMDD"
    );
    ensure!(args.from <= args.to, "--from after --to");
    ensure!(
        (1..=TRADE_SPLIT_WORKERS).contains(&args.workers),
        "--workers must be 1..={TRADE_SPLIT_WORKERS}"
    );
    ensure!(
        args.staging.is_some() || args.in_place,
        "choose --staging <dir> or --in-place --backup-root <dir>"
    );
    if let Some(b) = &args.backup_root {
        ensure!(
            !b.starts_with(&args.root),
            "backup root must be off the delivery disk"
        );
    }
    if let Some(s) = &args.staging {
        ensure!(
            !s.starts_with(&args.root),
            "staging must be off the delivery disk"
        );
    }
    // The writer guard protects a delivery tree (one with meta/catalog.sqlite),
    // not a scratch copy used for testing.
    let guarded = args.in_place && args.root.join("meta/catalog.sqlite").is_file();
    if guarded {
        let w = trade_writers();
        ensure!(w.is_empty(), "delivery trade writers are running: {w:?}");
    }
    let (job_tx, job_rx) = crossbeam_channel::bounded::<Job>(256);
    let (res_tx, res_rx) = crossbeam_channel::bounded::<(Job, Result<Outcome>)>(256);
    let mut handles = Vec::new();
    for _ in 0..args.workers {
        let (rx, tx) = (job_rx.clone(), res_tx.clone());
        let a = ArgsRef::from(&args);
        handles.push(std::thread::spawn(move || {
            for job in rx {
                let r = process(&a, &job);
                if tx.send((job, r)).is_err() {
                    break;
                }
            }
        }));
    }
    drop((job_rx, res_tx));
    let walker = {
        let a = ArgsRef::from(&args);
        std::thread::spawn(move || walk(&a, &job_tx))
    };
    let problems_path = PathBuf::from(format!("{}.problems.csv", args.report.display()));
    let mut problems: Option<fs::File> = None;
    let mut by_exchange: BTreeMap<String, Stats> = BTreeMap::new();
    let mut total = Stats::default();
    for (job, r) in res_rx {
        let s = by_exchange.entry(job.exchange.clone()).or_default();
        for st in [&mut *s, &mut total] {
            st.dirs += 1;
            match &r {
                Ok(Outcome::Finished) => st.already_done += 1,
                Ok(Outcome::Restored) => st.restored += 1,
                Ok(Outcome::NoSpecial {
                    trade_rows,
                    special_rows,
                }) => {
                    st.no_special += 1;
                    st.trade_rows_in += trade_rows;
                    st.special_rows_in += special_rows;
                }
                Ok(Outcome::Done { split, already }) => {
                    if *already {
                        st.already_done += 1;
                    } else {
                        st.split += 1;
                    }
                    st.trade_rows_in += split.trade_rows;
                    st.special_rows_in += split.special_rows;
                    st.moved_rows += split.moved;
                    st.moved_volume += split.moved_volume;
                    st.moved_s2_no_quote += split.by_rule[0];
                    st.moved_s3_cme_auction += split.by_rule[1];
                    st.moved_s4_eurex += split.by_rule[2];
                    st.original_trade_bytes_of_split_dirs += split.trade_bytes;
                    st.original_special_bytes_of_split_dirs += split.special_bytes;
                }
                Err(_) => st.failed += 1,
            }
        }
        if let Err(e) = &r {
            let f = match &mut problems {
                Some(f) => f,
                None => {
                    let mut f = fs::File::create(&problems_path)?;
                    writeln!(f, "path,error")?;
                    problems.insert(f)
                }
            };
            writeln!(
                f,
                "{},\"{}\"",
                job.rel.display(),
                format!("{e:#}").replace('"', "'")
            )?;
        }
    }
    let walked = walker.join().expect("walker panicked");
    for h in handles {
        h.join().expect("worker panicked");
    }
    walked?;
    let report = serde_json::json!({
        "standard": trade_split::STANDARD,
        "mode": if args.in_place { "in_place" } else { "staging" },
        "root": args.root,
        "staging": args.staging,
        "backup_root": args.backup_root,
        "from": args.from,
        "to": args.to,
        "exchanges": args.exchanges,
        "total": total,
        "by_exchange": by_exchange,
        "problems_csv": if total.failed > 0 { Some(problems_path.clone()) } else { None },
    });
    fs::write(&args.report, serde_json::to_vec_pretty(&report)?)?;
    println!("{}", serde_json::to_string_pretty(&report["total"])?);
    if total.failed > 0 {
        bail!(
            "{} directories failed; see {}",
            total.failed,
            problems_path.display()
        );
    }
    Ok(())
}

/// Processes that write delivered trade / special files (`lseg-daily` and the
/// exporter / publisher it runs). The in-place mode never runs next to them.
const TRADE_WRITERS: [&str; 3] = ["lseg-daily", "lseg_tas_parquet", "lseg_tas_publish"];

/// Live processes (pid, executable) whose executable name contains a trade writer.
fn trade_writers() -> Vec<(u32, String)> {
    let me = std::process::id();
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir("/proc") else {
        return out;
    };
    for e in rd.flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|n| n.parse::<u32>().ok()) else {
            continue;
        };
        if pid == me {
            continue;
        }
        let Ok(cmd) = fs::read(e.path().join("cmdline")) else {
            continue;
        };
        let argv0 = cmd.split(|b| *b == 0).next().unwrap_or_default();
        let exe = String::from_utf8_lossy(argv0);
        let name = exe.rsplit('/').next().unwrap_or_default().to_string();
        if TRADE_WRITERS.iter().any(|w| name.contains(w)) {
            out.push((pid, name));
        }
    }
    out
}

/// The parts of `Args` the threads need.
#[derive(Clone)]
struct ArgsRef {
    in_place: bool,
    guarded: bool,
    redo: bool,
    root: PathBuf,
    staging: Option<PathBuf>,
    backup_root: Option<PathBuf>,
    from: String,
    to: String,
    exchanges: Vec<String>,
}

impl From<&Args> for ArgsRef {
    fn from(a: &Args) -> Self {
        Self {
            in_place: a.in_place,
            guarded: a.in_place && a.root.join("meta/catalog.sqlite").is_file(),
            redo: a.redo,
            root: a.root.clone(),
            staging: a.staging.clone(),
            backup_root: a.backup_root.clone(),
            from: a.from.clone(),
            to: a.to.clone(),
            exchanges: a.exchanges.clone(),
        }
    }
}

fn sorted_dirs(dir: &Path) -> Result<Vec<String>> {
    let mut v = Vec::new();
    for e in fs::read_dir(dir).with_context(|| format!("list {}", dir.display()))? {
        let e = e?;
        if e.file_type()?.is_dir() {
            if let Some(n) = e.file_name().to_str() {
                v.push(n.to_string());
            }
        }
    }
    v.sort();
    Ok(v)
}

/// Streams RIC-day jobs (bounded channel) in a stable order. In place, it
/// rechecks every 30 s that no trade writer has started and stops handing out
/// work if one has (the directories already handed out finish normally).
fn walk(a: &ArgsRef, tx: &crossbeam_channel::Sender<Job>) -> Result<()> {
    let (y0, y1) = (&a.from[..4], &a.to[..4]);
    let mut checked = std::time::Instant::now();
    // --redo walks the backups: exactly the RIC-days an earlier run changed.
    let base = if a.redo {
        a.backup_root.clone().context("--backup-root")?
    } else {
        a.root.clone()
    };
    for ex in sorted_dirs(&base)? {
        if ex == "meta" || ex.starts_with('.') {
            continue;
        }
        if !a.exchanges.is_empty() && !a.exchanges.contains(&ex) {
            continue;
        }
        for year in sorted_dirs(&base.join(&ex))? {
            if year.len() != 4 || year.as_str() < y0 || year.as_str() > y1 {
                continue;
            }
            let ydir = base.join(&ex).join(&year);
            for ric in sorted_dirs(&ydir)? {
                let rdir = ydir.join(&ric);
                let days: Vec<String> = if a.from == a.to {
                    if rdir.join(&a.from).is_dir() {
                        vec![a.from.clone()]
                    } else {
                        vec![]
                    }
                } else {
                    sorted_dirs(&rdir)?
                        .into_iter()
                        .filter(|d| valid_day(d) && *d >= a.from && *d <= a.to)
                        .collect()
                };
                for day in days {
                    if a.guarded && checked.elapsed() >= std::time::Duration::from_secs(30) {
                        let w = trade_writers();
                        ensure!(
                            w.is_empty(),
                            "stopped: delivery trade writers started: {w:?}; rerun later \
                             (finished directories are skipped)"
                        );
                        checked = std::time::Instant::now();
                    }
                    let rel = PathBuf::from(&ex).join(&year).join(&ric).join(&day);
                    let wanted = if a.redo {
                        true // every backed-up RIC-day, with or without a live trade.parquet
                    } else {
                        a.root.join(&rel).join("trade.parquet").is_file()
                    };
                    if wanted
                        && tx
                            .send(Job {
                                exchange: ex.clone(),
                                rel,
                            })
                            .is_err()
                    {
                        return Ok(());
                    }
                }
            }
        }
    }
    Ok(())
}

fn file_len(p: &Path) -> u64 {
    fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

/// Original inputs: the backup copies once they exist (`--in-place`), else the
/// delivered files.
fn originals(a: &ArgsRef, rel: &Path) -> Result<(PathBuf, Option<PathBuf>)> {
    let live = a.root.join(rel);
    if let Some(b) = &a.backup_root {
        let bdir = b.join(rel);
        let bt = bdir.join("trade.parquet");
        if bt.is_file() {
            let bs = bdir.join("special.parquet");
            let special = if bs.is_file() {
                Some(bs)
            } else if bdir.join("special.absent").is_file() {
                None
            } else {
                bail!(
                    "backup {} has trade.parquet but neither special.parquet nor special.absent",
                    bdir.display()
                );
            };
            return Ok((bt, special));
        }
        // A special backup without the trade backup: the special file was
        // already replaced by an interrupted run.
        if bdir.join("special.parquet").is_file() {
            return Ok((
                live.join("trade.parquet"),
                Some(bdir.join("special.parquet")),
            ));
        }
        if bdir.join("special.absent").is_file() {
            return Ok((live.join("trade.parquet"), None));
        }
    }
    let ls = live.join("special.parquet");
    Ok((live.join("trade.parquet"), ls.is_file().then_some(ls)))
}

/// In place: the delivered files already follow the current rules. Split RIC-days
/// carry the current standard in their footer; restored ones are back to the
/// original files (no class key on trade.parquet, special.parquet as it was).
fn finished(a: &ArgsRef, rel: &Path) -> Result<bool> {
    let Some(b) = &a.backup_root else {
        return Ok(false);
    };
    let bdir = b.join(rel);
    let live = a.root.join(rel);
    let (t, s) = (live.join("trade.parquet"), live.join("special.parquet"));
    if !bdir.join("trade.parquet").is_file() {
        return Ok(false); // not (fully) replaced by any run yet
    }
    let current = (
        "trade_class_standard".to_string(),
        trade_split::STANDARD.to_string(),
    );
    let class_key = |kv: &[(String, String)]| kv.iter().any(|(k, _)| k == "trade_class");
    if s.is_file() && trade_split::footer_kv(&s)?.contains(&current) {
        // Split under the current rules: trade.parquet absent or current too.
        return Ok(!t.exists() || trade_split::footer_kv(&t)?.contains(&current));
    }
    // Restored: original trade.parquet, and special.parquet as originally.
    let original_special = bdir.join("special.parquet").is_file();
    Ok(t.is_file()
        && !class_key(&trade_split::footer_kv(&t)?)
        && (if original_special {
            s.is_file() && !class_key(&trade_split::footer_kv(&s)?)
        } else {
            !s.exists()
        }))
}

/// In place: put the backed-up originals back (the current rules find no special
/// trade). trade.parquet first, so a row is never missing from both files.
fn restore(a: &ArgsRef, rel: &Path, trade: &Path, special: Option<&Path>) -> Result<()> {
    let live = a.root.join(rel);
    let (t, s) = (live.join("trade.parquet"), live.join("special.parquet"));
    let put_back = |original: &Path, target: &Path| -> Result<()> {
        if original == target || (target.is_file() && safe_replace::same_bytes(original, target)?) {
            return Ok(());
        }
        let tmp = live.join(format!(
            ".{}.restore.partial",
            target.file_name().unwrap().to_string_lossy()
        ));
        if tmp.exists() {
            fs::remove_file(&tmp)?;
        }
        backup_copy_any(original, &tmp)?;
        fs::rename(&tmp, target)?; // the backup keeps the replaced original
        Ok(())
    };
    put_back(trade, &t)?;
    match special {
        Some(orig) => put_back(orig, &s)?,
        None => {
            if s.exists() {
                fs::remove_file(&s)?; // created by an earlier run of ours
            }
        }
    }
    safe_replace::sync_dir(&live);
    ensure!(
        safe_replace::same_bytes(trade, &t)?,
        "{} not restored",
        t.display()
    );
    match special {
        Some(orig) => ensure!(
            safe_replace::same_bytes(orig, &s)?,
            "{} not restored",
            s.display()
        ),
        None => ensure!(!s.exists(), "{} still present", s.display()),
    }
    Ok(())
}

fn process(a: &ArgsRef, job: &Job) -> Result<Outcome> {
    if a.in_place && finished(a, &job.rel)? {
        return Ok(Outcome::Finished);
    }
    let (trade_path, special_path) = originals(a, &job.rel)?;
    let trade = trade_split::read(&trade_path)?;
    let special = special_path.as_deref().map(trade_split::read).transpose()?;
    let trade_rows = trade.batch.num_rows() as u64;
    let special_rows = special.as_ref().map_or(0, |s| s.batch.num_rows() as u64);
    let Some(split) = trade_split::split(&job.exchange, &trade, special.as_ref())? else {
        let changed_before = a
            .backup_root
            .as_ref()
            .is_some_and(|b| b.join(&job.rel).is_dir());
        if a.in_place && changed_before {
            restore(a, &job.rel, &trade_path, special_path.as_deref())?;
            return Ok(Outcome::Restored);
        }
        return Ok(Outcome::NoSpecial {
            trade_rows,
            special_rows,
        });
    };
    trade_split::check_conservation(
        &job.exchange,
        &trade.batch,
        special.as_ref().map(|s| &s.batch),
        &split,
    )?;
    let stats = SplitStats {
        trade_rows,
        special_rows,
        moved: split.moved,
        moved_volume: split.moved_volume,
        by_rule: split.by_rule,
        trade_bytes: file_len(&trade_path),
        special_bytes: special_path.as_deref().map_or(0, file_len),
    };
    let already = match &a.staging {
        Some(dir) => {
            stage(&dir.join(&job.rel), &split)?;
            false
        }
        None => replace(a, job, &split, special.is_some())?,
    };
    Ok(Outcome::Done {
        split: Box::new(stats),
        already,
    })
}

fn write_checked(
    path: &Path,
    batch: &arrow_array::RecordBatch,
    kv: &[(String, String)],
) -> Result<()> {
    trade_split::write(path, batch, kv)?;
    trade_split::verify(path, batch, kv)
}

fn stage(dir: &Path, split: &Split) -> Result<()> {
    fs::create_dir_all(dir)?;
    if split.trade.num_rows() > 0 {
        write_checked(&dir.join("trade.parquet"), &split.trade, &split.trade_kv)?;
    }
    write_checked(
        &dir.join("special.parquet"),
        &split.special,
        &split.special_kv,
    )?;
    Ok(())
}

/// In-place replacement; returns true when the delivered files were already
/// the expected output.
fn replace(a: &ArgsRef, job: &Job, split: &Split, had_special: bool) -> Result<bool> {
    let backup_root = a.backup_root.as_ref().context("--backup-root")?;
    let live = a.root.join(&job.rel);
    let bdir = backup_root.join(&job.rel);
    let (t_live, s_live) = (live.join("trade.parquet"), live.join("special.parquet"));
    let (t_tmp, s_tmp) = (
        live.join(".trade.parquet.split.partial"),
        live.join(".special.parquet.split.partial"),
    );
    for p in [&t_tmp, &s_tmp] {
        if p.exists() {
            fs::remove_file(p)?; // our own leftover from an interrupted run
        }
    }
    let has_normal = split.trade.num_rows() > 0;
    if has_normal {
        write_checked(&t_tmp, &split.trade, &split.trade_kv)?;
    }
    write_checked(&s_tmp, &split.special, &split.special_kv)?;
    let trade_done = if has_normal {
        t_live.is_file() && safe_replace::same_bytes(&t_tmp, &t_live)?
    } else {
        !t_live.exists()
    };
    if trade_done && s_live.is_file() && safe_replace::same_bytes(&s_tmp, &s_live)? {
        if has_normal {
            fs::remove_file(&t_tmp)?;
        }
        fs::remove_file(&s_tmp)?;
        return Ok(true);
    }
    // special.parquet first: until trade.parquet is replaced the moved rows are
    // in both files, never in neither; reruns start from the backups.
    let s_backup = bdir.join("special.parquet");
    if had_special {
        if s_backup.is_file() {
            fs::rename(&s_tmp, &s_live)?;
        } else {
            safe_replace::replace_with_backup(&s_tmp, &s_live, &a.root, backup_root)?;
        }
    } else {
        fs::create_dir_all(&bdir)?;
        let marker = bdir.join("special.absent");
        if !marker.is_file() {
            let f = fs::File::create(&marker)?;
            f.sync_all()?;
            safe_replace::sync_dir(&bdir);
        }
        if s_live.exists() {
            fs::rename(&s_tmp, &s_live)?; // written by an interrupted run of ours
        } else {
            fs::hard_link(&s_tmp, &s_live)?; // no-overwrite publication
            fs::remove_file(&s_tmp)?;
        }
    }
    let t_backup = bdir.join("trade.parquet");
    if has_normal {
        if t_backup.is_file() {
            fs::rename(&t_tmp, &t_live)?;
        } else {
            safe_replace::replace_with_backup(&t_tmp, &t_live, &a.root, backup_root)?;
        }
    } else if t_live.exists() {
        // Every trade is special: no trade.parquet, as the exporter writes it.
        if !t_backup.is_file() {
            backup_copy(&t_live, &t_backup)?;
        }
        fs::remove_file(&t_live)?;
    }
    safe_replace::sync_dir(&live);
    if has_normal {
        trade_split::verify(&t_live, &split.trade, &split.trade_kv)?;
    } else {
        ensure!(!t_live.exists(), "{} still present", t_live.display());
    }
    trade_split::verify(&s_live, &split.special, &split.special_kv)?;
    Ok(false)
}

/// Create-new copy, fsync and byte comparison into an existing directory.
fn backup_copy_any(src: &Path, dst: &Path) -> Result<()> {
    {
        let mut i = fs::File::open(src)?;
        let mut o = fs::File::options()
            .write(true)
            .create_new(true)
            .open(dst)
            .with_context(|| format!("create {}", dst.display()))?;
        std::io::copy(&mut i, &mut o)?;
        o.sync_all()?;
    }
    ensure!(
        safe_replace::same_bytes(src, dst)?,
        "copy differs: {}",
        dst.display()
    );
    Ok(())
}

/// Create-new copy, fsync and byte comparison (as `safe_replace` does).
fn backup_copy(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst.parent().context("backup parent")?)?;
    {
        let mut i = fs::File::open(src)?;
        let mut o = fs::File::options()
            .write(true)
            .create_new(true)
            .open(dst)
            .with_context(|| format!("backup already exists: {}", dst.display()))?;
        std::io::copy(&mut i, &mut o)?;
        o.sync_all()?;
    }
    safe_replace::sync_dir(dst.parent().unwrap());
    ensure!(
        safe_replace::same_bytes(src, dst)?,
        "backup differs: {}",
        dst.display()
    );
    Ok(())
}
