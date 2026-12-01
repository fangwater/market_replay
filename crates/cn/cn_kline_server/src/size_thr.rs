//! Lazily loaded, cached size-class thresholds for the in-progress day.
//!
//! The files are the shared ones written by `fill_1min_size_buckets` /
//! `scripts/export_size_thresholds.sh` (`<dir>/dominant_by_day/<YYYYMM>/<P>.json`,
//! see `cn_futures_l2::size_thresholds`): a trade of trading-day month `M` is
//! classed with the thresholds of month `prior(M)`. A night session belongs to
//! the next trading day, so a session crossing a month end uses one month. Until that file arrives, live bars
//! use the latest earlier valid file for the same product. The archive pipeline
//! reads the exact source month independently.

use cn_futures_l2::size_thresholds::{self as shared, applies_month_of_ns, prior_month};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const RETRY: Duration = Duration::from_secs(300);

struct Slot {
    loaded: Instant,
    thr: Option<(u32, f64, f64)>,
}

pub struct SizeThresholds {
    dir: PathBuf,
    cache: Mutex<HashMap<(String, u32), Slot>>,
}

impl SizeThresholds {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// The actual source month and its validated cutoffs at or before the
    /// requested month. Retry provisional selections when files may arrive.
    fn effective(&self, product: &str, source_month: u32) -> Option<(u32, f64, f64)> {
        let key = (product.to_ascii_uppercase(), source_month);
        let mut cache = self.cache.lock().ok()?;
        if let Some(slot) = cache.get(&key) {
            if slot.thr.is_some_and(|t| t.0 == source_month) || slot.loaded.elapsed() < RETRY {
                return slot.thr;
            }
        }
        let load =
            |month| shared::load_valid(&self.dir, &key.0, month).map(|t| (month, t.p50, t.p90));
        let thr = load(source_month).or_else(|| {
            let mut earlier: Vec<_> = std::fs::read_dir(self.dir.join(shared::BASIS))
                .ok()?
                .flatten()
                .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
                .filter(|&month| month < source_month && shared::month_days(month).is_ok())
                .collect();
            earlier.sort_unstable_by(|a, b| b.cmp(a));
            earlier.into_iter().find_map(load)
        });
        cache.insert(
            key,
            Slot {
                loaded: Instant::now(),
                thr,
            },
        );
        thr
    }

    /// Thresholds for a trade at `ts_ns` (UTC ns): those of the month before the
    /// month of the trade's trading day.
    pub fn for_trade(&self, product: &str, ts_ns: u64) -> Option<(f64, f64)> {
        self.effective(product, prior_month(applies_month_of_ns(ts_ns)))
            .map(|(_, p50, p90)| (p50, p90))
    }

    /// Exact applicable months for the current and next months, plus the latest
    /// earlier threshold for provisional use and an overnight handoff.
    pub fn entries(&self, product: &str, now_ms: i64) -> Vec<(u32, f64, f64)> {
        let current = applies_month_of_ns(now_ms.max(0) as u64 * 1_000_000);
        let mut entries: Vec<_> = [
            prior_month(prior_month(current)),
            prior_month(current),
            current,
        ]
        .into_iter()
        .filter_map(|source| {
            self.effective(product, source)
                .filter(|thr| source != current || thr.0 == current)
        })
        .map(|(source, p50, p90)| {
            let applies = if source % 100 == 12 {
                (source / 100 + 1) * 100 + 1
            } else {
                source + 1
            };
            (applies, p50, p90)
        })
        .collect();
        entries.dedup_by_key(|entry| entry.0);
        entries
    }

    /// The actual source month selected for this live minute.
    pub fn month_for_minute(&self, product: &str, minute_ts_sec: i64) -> Option<u32> {
        let source = prior_month(applies_month_of_ns(
            minute_ts_sec.max(0) as u64 * 1_000_000_000,
        ));
        self.effective(product, source).map(|(month, _, _)| month)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use chrono_tz::Asia::Shanghai;
    use cn_futures_l2::size_thresholds::{write, Thr};

    fn at(m: u32, d: u32, h: u32, mi: u32, s: u32) -> u64 {
        Shanghai
            .with_ymd_and_hms(2026, m, d, h, mi, s)
            .unwrap()
            .timestamp() as u64
            * 1_000_000_000
    }

    fn thr(month: u32, p50: f64, p90: f64) -> Thr {
        Thr {
            source_month: month,
            p50,
            p90,
            samples: 10,
            days: 3,
        }
    }

    #[test]
    fn a_trade_uses_the_month_before_its_trading_days_month() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "SN", &thr(202609, 1.0, 2.0), &[]).unwrap();
        write(dir.path(), "SN", &thr(202610, 10.0, 20.0), &[]).unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        // October trading days use September's file, night sessions included.
        assert_eq!(t.for_trade("SN", at(10, 30, 10, 0, 0)), Some((1.0, 2.0)));
        assert_eq!(t.for_trade("sn", at(10, 29, 21, 0, 0)), Some((1.0, 2.0)));
        // Friday night 2026-10-30 21:00 and Saturday 00:30 trade for Monday
        // 2 November: October's file, before the calendar month ends.
        assert_eq!(t.for_trade("SN", at(10, 30, 21, 0, 0)), Some((10.0, 20.0)));
        assert_eq!(t.for_trade("SN", at(10, 31, 0, 30, 0)), Some((10.0, 20.0)));
        assert_eq!(t.for_trade("SN", at(11, 1, 0, 0, 0)), Some((10.0, 20.0)));
        assert_eq!(t.for_trade("SN", at(11, 17, 10, 0, 0)), Some((10.0, 20.0)));
        // December can use November's effective threshold pending the file.
        assert_eq!(t.for_trade("SN", at(12, 3, 10, 0, 0)), Some((10.0, 20.0)));
    }

    #[test]
    fn missing_or_invalid_files_never_invent_thresholds() {
        let dir = tempfile::tempdir().unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        assert_eq!(t.effective("SO", 202610), None, "no file");
        let bad = dir.path().join("dominant_by_day/202610");
        std::fs::create_dir_all(&bad).unwrap();
        std::fs::write(bad.join("CU.json"), b"{not json").unwrap();
        assert_eq!(t.effective("CU", 202610), None, "garbage");
        std::fs::write(
            bad.join("AL.json"),
            br#"{"product":"AL","source_month":202610,"p50":1.0,"p90":2.0,"samples":4}"#,
        )
        .unwrap();
        assert_eq!(
            t.effective("AL", 202610),
            None,
            "legacy file without the basis"
        );
    }

    #[test]
    fn response_keeps_the_original_month_of_the_fallback() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "SN", &thr(202610, 10.0, 20.0), &[]).unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        let ms = |m, d, h| (at(m, d, h, 0, 0) / 1_000_000) as i64;
        // Mid November: November trades use October; December's file is unknown.
        assert_eq!(t.entries("SN", ms(11, 17, 10)), vec![(202611, 10.0, 20.0)]);
        // Products without files get no entries (the client must not classify).
        assert!(t.entries("SO", ms(11, 17, 10)).is_empty());
        assert_eq!(t.entries("SN", ms(12, 3, 10)), vec![(202611, 10.0, 20.0)]);
        // Month end: the next month's file exists once the month is complete, so a
        // night session crossing the month end sees both entries.
        let dir2 = tempfile::tempdir().unwrap();
        write(dir2.path(), "SN", &thr(202609, 1.0, 2.0), &[]).unwrap();
        write(dir2.path(), "SN", &thr(202610, 10.0, 20.0), &[]).unwrap();
        let t2 = SizeThresholds::new(dir2.path().to_path_buf());
        assert_eq!(
            t2.entries("SN", ms(10, 30, 21)),
            vec![(202610, 1.0, 2.0), (202611, 10.0, 20.0)]
        );
    }

    #[test]
    fn provisional_month_reloads_its_official_file_and_ignores_future_files() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "SN", &thr(202609, 1.0, 2.0), &[]).unwrap();
        write(dir.path(), "SN", &thr(202612, 30.0, 40.0), &[]).unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        assert_eq!(t.effective("SN", 202611), Some((202609, 1.0, 2.0)));
        assert_eq!(t.effective("SN", 202608), None);
        write(dir.path(), "SN", &thr(202611, 10.0, 20.0), &[]).unwrap();
        t.cache
            .lock()
            .unwrap()
            .get_mut(&("SN".into(), 202611))
            .unwrap()
            .loaded -= RETRY;
        assert_eq!(t.effective("SN", 202611), Some((202611, 10.0, 20.0)));
    }

    #[test]
    fn december_rolls_into_january_of_the_next_year() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "SN", &thr(202511, 1.0, 2.0), &[]).unwrap();
        write(dir.path(), "SN", &thr(202512, 3.0, 4.0), &[]).unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        let ts = Shanghai
            .with_ymd_and_hms(2025, 12, 31, 21, 0, 0)
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            t.entries("SN", ts),
            vec![(202512, 1.0, 2.0), (202601, 3.0, 4.0)]
        );
    }

    #[test]
    fn one_trading_day_never_mixes_two_months() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "AO", &thr(202610, 1.0, 2.0), &[]).unwrap();
        write(dir.path(), "AO", &thr(202611, 10.0, 20.0), &[]).unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        // Monday 30 November's day session is still a November trading day.
        assert_eq!(t.for_trade("AO", at(11, 30, 14, 0, 0)), Some((1.0, 2.0)));
        // Its night session, before and after midnight, trades for 1 December.
        for ts in [
            at(11, 30, 21, 0, 0),
            at(11, 30, 23, 59, 0),
            at(12, 1, 0, 30, 0),
        ] {
            assert_eq!(t.for_trade("AO", ts), Some((10.0, 20.0)));
            assert_eq!(
                t.month_for_minute("AO", (ts / 1_000_000_000) as i64),
                Some(202611)
            );
        }
        // The server already offers December's entry during that night session.
        let night = (at(11, 30, 21, 0, 0) / 1_000_000) as i64;
        assert!(t.entries("AO", night).contains(&(202612, 10.0, 20.0)));
    }

    #[test]
    fn minute_month_reports_the_source_month_only_when_it_exists() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "SN", &thr(202610, 10.0, 20.0), &[]).unwrap();
        let t = SizeThresholds::new(dir.path().to_path_buf());
        let minute = (at(11, 17, 10, 0, 0) / 1_000_000_000) as i64;
        assert_eq!(t.month_for_minute("SN", minute), Some(202610));
        assert_eq!(t.month_for_minute("CU", minute), None);
    }
}
