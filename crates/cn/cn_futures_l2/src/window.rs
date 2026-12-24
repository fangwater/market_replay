//! Bounded L2 history: copy or keep only the recent months of the L2 RocksDB.
//!
//! The daily export reads about one week around the exported day and the
//! monthly size thresholds read the previous calendar month, so a host that
//! only runs the daily pipeline does not need the full history. Day watermarks
//! (`replay_meta`) are always kept in full: a pruned day stays `done` and is
//! never replayed again.
use anyhow::{bail, ensure, Context, Result};
use chrono::{Datelike, Months, NaiveDate, TimeZone};
use chrono_tz::Asia::Shanghai;
use rocksdb::{BottommostLevelCompaction, CompactOptions, IteratorMode, WriteBatch, WriteOptions};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;

use crate::codec::{is_product_cf_name, CF_REPLAY_META, INSTRUMENT_LEN, KEY_LEN};
use crate::db::{ensure_cf, open_rocksdb, open_rocksdb_read_only, L2Db};

const PREFIX_LEN: usize = 1 + INSTRUMENT_LEN;
const BATCH_BYTES: usize = 8 * 1024 * 1024;

/// First day kept when `months` complete calendar months before the month of
/// `today` are retained (2 -> on 2026-12-24 everything since 2026-10-01).
pub fn keep_from(today: NaiveDate, months: u32) -> Result<NaiveDate> {
    ensure!(
        months >= 2,
        "keep at least 2 months: the thresholds need the whole previous month"
    );
    today
        .with_day(1)
        .and_then(|d| d.checked_sub_months(Months::new(months)))
        .context("keep_from out of range")
}

fn cutoff_ns(day: NaiveDate) -> Result<u64> {
    let start = Shanghai
        .from_local_datetime(&day.and_hms_opt(0, 0, 0).expect("midnight"))
        .single()
        .context("ambiguous Shanghai midnight")?;
    Ok(u64::try_from(
        start.timestamp_nanos_opt().context("cutoff out of range")?,
    )?)
}

fn cf_year(name: &str) -> Result<i32> {
    ensure!(
        is_product_cf_name(name),
        "not a product column family: {name}"
    );
    Ok(name[2..6].parse()?)
}

fn bound(prefix: &[u8], ts: u64) -> [u8; KEY_LEN] {
    let mut key = [0u8; KEY_LEN];
    key[..PREFIX_LEN].copy_from_slice(prefix);
    key[PREFIX_LEN..PREFIX_LEN + 8].copy_from_slice(&ts.to_be_bytes());
    key
}

/// Every distinct (kind, instrument) prefix of one column family, by seeking.
fn prefixes(db: &L2Db, name: &str) -> Result<Vec<[u8; PREFIX_LEN]>> {
    let cf = db
        .cf_handle(name)
        .with_context(|| format!("missing cf {name}"))?;
    let mut out = Vec::new();
    let mut it = db.raw_iterator_cf(&cf);
    it.seek_to_first();
    while let Some(key) = it.key() {
        ensure!(
            key.len() == KEY_LEN,
            "{name}: unexpected key length {}",
            key.len()
        );
        let prefix: [u8; PREFIX_LEN] = key[..PREFIX_LEN].try_into()?;
        out.push(prefix);
        let mut past = [0xFFu8; KEY_LEN];
        past[..PREFIX_LEN].copy_from_slice(&prefix);
        it.seek(past);
        if it.key() == Some(&past[..]) {
            it.next();
        }
    }
    it.status().with_context(|| format!("iterate {name}"))?;
    Ok(out)
}

fn copy_cf(src: &L2Db, dst: &L2Db, name: &str, from: u64) -> Result<u64> {
    let read = src.cf_handle(name).context("source cf")?;
    let write = dst.cf_handle(name).context("destination cf")?;
    // Every copied family is flushed before the copy is reported complete.
    let mut opts = WriteOptions::default();
    opts.disable_wal(true);
    let mut rows = 0u64;
    let mut batch = WriteBatch::default();
    for prefix in prefixes(src, name)? {
        let mut it = src.raw_iterator_cf(&read);
        it.seek(bound(&prefix, from));
        while let Some((key, value)) = it.item() {
            if key[..PREFIX_LEN] != prefix {
                break;
            }
            batch.put_cf(&write, key, value);
            rows += 1;
            if batch.size_in_bytes() >= BATCH_BYTES {
                dst.write_opt(std::mem::take(&mut batch), &opts)?;
            }
            it.next();
        }
        it.status().with_context(|| format!("copy {name}"))?;
    }
    dst.write_opt(batch, &opts)?;
    dst.flush_cf(&write)?;
    Ok(rows)
}

/// Copies all watermarks and every record since `day` into a new database.
/// The source is opened read-only.
pub fn copy_window(source: &Path, dest: &Path, day: NaiveDate, workers: usize) -> Result<u64> {
    if dest.exists() && dest.read_dir()?.next().is_some() {
        bail!("destination {} is not empty", dest.display());
    }
    let from = cutoff_ns(day)?;
    let src = open_rocksdb_read_only(source)?;
    let mut names = Vec::new();
    for name in L2Db::list_cf(&rocksdb::Options::default(), source)? {
        if is_product_cf_name(&name) && cf_year(&name)? >= day.year() {
            names.push(name);
        }
    }
    names.sort();
    let dst = open_rocksdb(dest)?;
    let lock = Mutex::new(());
    for name in &names {
        ensure_cf(&dst, &lock, name)?;
    }
    let (next, rows) = (AtomicUsize::new(0), AtomicU64::new(0));
    std::thread::scope(|scope| -> Result<()> {
        let handles: Vec<_> = (0..workers.max(1))
            .map(|_| {
                scope.spawn(|| -> Result<()> {
                    while let Some(name) = names.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let n = copy_cf(&src, &dst, name, from)?;
                        rows.fetch_add(n, Ordering::Relaxed);
                        println!("copied {name} rows={n}");
                    }
                    Ok(())
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("copy worker")?;
        }
        Ok(())
    })?;
    // Watermarks last: an interrupted copy has none and cannot pass for complete.
    let read = src.cf_handle(CF_REPLAY_META).context("source watermarks")?;
    let write = dst
        .cf_handle(CF_REPLAY_META)
        .context("destination watermarks")?;
    let mut sync = WriteOptions::default();
    sync.set_sync(true);
    let mut batch = WriteBatch::default();
    for item in src.iterator_cf(&read, IteratorMode::Start) {
        let (key, value) = item?;
        batch.put_cf(&write, key, value);
    }
    dst.write_opt(batch, &sync)?;
    dst.flush_cf(&write)?;
    Ok(rows.into_inner())
}

/// Deletes every record before `day`; watermarks stay. Returns the number of
/// dropped column families and of trimmed instrument ranges.
pub fn prune(path: &Path, day: NaiveDate) -> Result<(usize, usize)> {
    ensure!(
        path.join("CURRENT").is_file(),
        "no RocksDB at {}",
        path.display()
    );
    let from = cutoff_ns(day)?;
    let db = open_rocksdb(path)?;
    let (mut dropped, mut trimmed) = (0, 0);
    let mut compact = CompactOptions::default();
    compact.set_bottommost_level_compaction(BottommostLevelCompaction::Force);
    for name in L2Db::list_cf(&rocksdb::Options::default(), path)? {
        if !is_product_cf_name(&name) {
            continue;
        }
        if cf_year(&name)? < day.year() {
            db.drop_cf(&name)?;
            dropped += 1;
            continue;
        }
        let cf = db.cf_handle(&name).context("product cf")?;
        let mut changed = false;
        for prefix in prefixes(&db, &name)? {
            let (start, end) = (bound(&prefix, 0), bound(&prefix, from));
            let mut it = db.raw_iterator_cf(&cf);
            it.seek(start);
            if it.key().is_some_and(|key| key < &end[..]) {
                db.delete_range_cf(&cf, start, end)?;
                trimmed += 1;
                changed = true;
            }
            it.status()?;
        }
        if changed {
            db.flush_cf(&cf)?;
            db.compact_range_cf_opt(&cf, None::<&[u8]>, None::<&[u8]>, &compact);
        }
    }
    db.flush_wal(true)?;
    Ok((dropped, trimmed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{decode_key, encode_key, KIND_DEPTH, KIND_TRADE};

    fn day(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    fn fixture(path: &Path) {
        let db = open_rocksdb(path).unwrap();
        let lock = Mutex::new(());
        let cut = cutoff_ns(day("2026-10-01")).unwrap();
        for (name, inst) in [
            ("p:2025:RB", "rb2601"),
            ("p:2026:RB", "rb2701"),
            ("p:2026:RB", "rb2705"),
        ] {
            ensure_cf(&db, &lock, name).unwrap();
            let cf = db.cf_handle(name).unwrap();
            for kind in [KIND_TRADE, KIND_DEPTH] {
                for ts in [cut - 1, cut, cut + 5] {
                    let ts = if name.contains("2025") {
                        ts - 400 * 86_400_000_000_000
                    } else {
                        ts
                    };
                    db.put_cf(
                        &cf,
                        encode_key(kind, inst, ts, 3).unwrap(),
                        ts.to_be_bytes(),
                    )
                    .unwrap();
                }
            }
        }
        let meta = db.cf_handle(CF_REPLAY_META).unwrap();
        db.put_cf(&meta, b"day:xsge:20250102", b"done").unwrap();
    }

    fn check(path: &Path) {
        let cut = cutoff_ns(day("2026-10-01")).unwrap();
        let names = L2Db::list_cf(&rocksdb::Options::default(), path).unwrap();
        assert!(!names.iter().any(|n| n == "p:2025:RB"));
        let db = open_rocksdb_read_only(path).unwrap();
        let cf = db.cf_handle("p:2026:RB").unwrap();
        let ts: Vec<u64> = db
            .iterator_cf(&cf, IteratorMode::Start)
            .map(|item| decode_key(&item.unwrap().0).unwrap().2)
            .collect();
        assert_eq!(ts, [cut, cut + 5].repeat(4));
        let meta = db.cf_handle(CF_REPLAY_META).unwrap();
        assert_eq!(
            db.get_cf(&meta, b"day:xsge:20250102").unwrap().unwrap(),
            b"done"
        );
    }

    #[test]
    fn copy_and_prune_keep_the_same_window_and_all_watermarks() {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        fixture(&a);
        assert_eq!(copy_window(&a, &b, day("2026-10-01"), 2).unwrap(), 8);
        check(&b);
        assert!(copy_window(&a, &b, day("2026-10-01"), 2).is_err());
        assert_eq!(prune(&a, day("2026-10-01")).unwrap(), (1, 4));
        check(&a);
        assert_eq!(prune(&a, day("2026-10-01")).unwrap(), (0, 0));
    }

    #[test]
    fn keeps_whole_months_across_the_year() {
        assert_eq!(keep_from(day("2026-12-24"), 2).unwrap(), day("2026-10-01"));
        assert_eq!(keep_from(day("2027-01-31"), 2).unwrap(), day("2026-11-01"));
        assert!(keep_from(day("2027-01-31"), 1).is_err());
    }
}
