//! Daily roll indicators per contract and CME trade date (docs/cme_roll.md section 1A):
//! trade volume and trade count from the delivered `kline.parquet`, and the L2 activity from
//! `l2_250ms.parquet`: the time-weighted top-5 depth (bid + ask sizes of levels 1..5) over the
//! minutes whose K-line status is `TRADING`, plus the number of book changes in those minutes
//! and the time-weighted L1 spread.
//!
//! Pure accumulation; the caller reads the files of one contract in UTC-day order and feeds
//! every day (`Accumulator::day`). A trade date is the CME Globex session: it opens at 17:00
//! America/Chicago on the calendar day before (`trade_date`).
//!
//! The L2 file of a day holds a row only when the book changed; a row's book stands from its
//! time until the next row. Across midnight the book of the last row carries on, but only
//! into the next UTC day that has a file itself: a day without a file leaves the book unknown
//! (no change can be seen), and so does the start of a file after such a gap until its first
//! row. Unknown time is not counted, so `l2_seconds` says how much of the trading minutes the
//! depth covers.
use chrono::{DateTime, Duration, NaiveDate};
use chrono_tz::America::Chicago;
use std::collections::BTreeMap;

pub const NS: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * NS;
const DAY: i64 = 86_400 * NS;

/// The CME trade date of a UTC instant: Chicago local time plus 7 hours (17:00 CT opens the
/// next date; Sunday 17:00 opens Monday).
pub fn trade_date(ts_ns: i64) -> NaiveDate {
    let t = DateTime::from_timestamp_nanos(ts_ns).with_timezone(&Chicago);
    (t.naive_local() + Duration::hours(7)).date()
}

/// One K-line minute.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Minute {
    pub ts_ns: i64,
    pub trading: bool,
    pub volume: u64,
    pub trades: u64,
}

/// One L2 row: top-5 depth (contracts) and the L1 spread when both sides are present.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Book {
    pub ts_ns: i64,
    pub depth: f64,
    pub spread: Option<f64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DayValues {
    pub volume: u64,
    pub trades: u64,
    pub trading_minutes: u32,
    /// Trading-minute time with a known book.
    pub l2_ns: i64,
    depth_int: f64,
    spread_int: f64,
    spread_ns: i64,
    /// Book changes (L2 rows) inside trading minutes.
    pub l2_updates: u64,
}

impl DayValues {
    pub fn l2_seconds(&self) -> f64 {
        self.l2_ns as f64 / NS as f64
    }
    pub fn depth_twa(&self) -> Option<f64> {
        (self.l2_ns > 0).then(|| self.depth_int / self.l2_ns as f64)
    }
    pub fn spread_twa(&self) -> Option<f64> {
        (self.spread_ns > 0).then(|| self.spread_int / self.spread_ns as f64)
    }
}

#[derive(Default)]
pub struct Accumulator {
    pub dates: BTreeMap<NaiveDate, DayValues>,
    /// Book at the end of the last fed day, and that day's start (UTC ns).
    carry: Option<(i64, Book)>,
}

impl Accumulator {
    /// Feeds one UTC day starting at `day_start_ns`: its minutes (any order) and its L2 rows
    /// (`None`: no L2 file that day).
    pub fn day(&mut self, day_start_ns: i64, minutes: &[Minute], books: Option<&[Book]>) {
        let mut minutes: Vec<Minute> = minutes.to_vec();
        minutes.sort_by_key(|m| m.ts_ns);
        let carry = self
            .carry
            .take()
            .filter(|(start, _)| *start + DAY == day_start_ns)
            .map(|(_, b)| b);
        for m in &minutes {
            let v = self.dates.entry(trade_date(m.ts_ns)).or_default();
            v.volume += m.volume;
            v.trades += m.trades;
            if m.trading {
                v.trading_minutes += 1;
            }
        }
        let Some(books) = books else {
            return;
        };
        let mut books: Vec<Book> = books.to_vec();
        books.sort_by_key(|b| b.ts_ns);
        let mut cur = carry;
        let mut i = 0;
        for m in &minutes {
            let (t0, t1) = (m.ts_ns, m.ts_ns + MINUTE);
            // rows before this minute only move the book
            while i < books.len() && books[i].ts_ns < t0 {
                cur = Some(books[i]);
                i += 1;
            }
            if !m.trading {
                continue;
            }
            let v = self.dates.entry(trade_date(t0)).or_default();
            let mut t = t0;
            loop {
                let next = if i < books.len() && books[i].ts_ns < t1 {
                    books[i].ts_ns
                } else {
                    t1
                };
                if let Some(b) = cur {
                    let dt = next - t;
                    v.l2_ns += dt;
                    v.depth_int += b.depth * dt as f64;
                    if let Some(s) = b.spread {
                        v.spread_int += s * dt as f64;
                        v.spread_ns += dt;
                    }
                }
                if next == t1 {
                    break;
                }
                cur = Some(books[i]);
                v.l2_updates += 1;
                i += 1;
                t = next;
            }
        }
        while i < books.len() {
            cur = Some(books[i]);
            i += 1;
        }
        self.carry = cur.map(|b| (day_start_ns, b));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDateTime;

    fn utc(s: &str) -> i64 {
        NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap()
    }
    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn trade_dates_follow_the_globex_session() {
        // CST (UTC-6): 17:00 CT = 23:00 UTC opens the next date
        assert_eq!(trade_date(utc("2026-11-25 22:59:00")), d("2026-11-25"));
        assert_eq!(trade_date(utc("2026-11-25 23:00:00")), d("2026-11-26"));
        // CDT (UTC-5): 17:00 CT = 22:00 UTC
        assert_eq!(trade_date(utc("2026-06-10 22:00:00")), d("2026-06-11"));
        // Sunday evening belongs to Monday
        assert_eq!(trade_date(utc("2026-11-29 23:30:00")), d("2026-11-30"));
    }

    #[test]
    fn depth_is_time_weighted_over_trading_minutes() {
        let day = utc("2026-11-25 00:00:00");
        let m = |min: i64, trading: bool| Minute {
            ts_ns: day + min * MINUTE,
            trading,
            volume: 2,
            trades: 1,
        };
        let b = |sec: i64, depth: f64| Book {
            ts_ns: day + sec * NS,
            depth,
            spread: Some(0.25),
        };
        let mut acc = Accumulator::default();
        // minute 0 not trading (book 10 from 30 s), minute 1 trading: 10 for 30 s, 40 for 30 s
        acc.day(
            day,
            &[m(0, false), m(1, true)],
            Some(&[b(30, 10.0), b(90, 40.0)]),
        );
        let v = &acc.dates[&d("2026-11-25")];
        assert_eq!((v.volume, v.trades, v.trading_minutes), (4, 2, 1));
        assert_eq!(v.l2_seconds(), 60.0);
        assert_eq!(v.depth_twa(), Some(25.0));
        assert_eq!(v.spread_twa(), Some(0.25));
        assert_eq!(v.l2_updates, 1);
    }

    #[test]
    fn the_book_carries_into_the_next_day_with_a_file_only() {
        let day1 = utc("2026-11-24 00:00:00");
        let day2 = day1 + DAY;
        let trading = |ts| Minute {
            ts_ns: ts,
            trading: true,
            volume: 0,
            trades: 0,
        };
        let book = |ts, depth| Book {
            ts_ns: ts,
            depth,
            spread: None,
        };
        let mut acc = Accumulator::default();
        acc.day(day1, &[], Some(&[book(day1 + 3600 * NS, 7.0)]));
        // first minute of the next day: known from the carry
        acc.day(day2, &[trading(day2)], Some(&[]));
        let v = &acc.dates[&trade_date(day2)];
        assert_eq!(
            (v.l2_seconds(), v.depth_twa(), v.spread_twa()),
            (60.0, Some(7.0), None)
        );
        // a day without a file: nothing known, and no carry into the day after
        let mut acc = Accumulator::default();
        acc.day(day1, &[], Some(&[book(day1, 7.0)]));
        acc.day(day2, &[trading(day2 + 600 * NS)], None);
        let day3 = day2 + DAY;
        acc.day(day3, &[trading(day3)], Some(&[book(day3 + 30 * NS, 9.0)]));
        assert_eq!(acc.dates[&trade_date(day2 + 600 * NS)].l2_ns, 0);
        let v = &acc.dates[&trade_date(day3)];
        assert_eq!((v.l2_seconds(), v.depth_twa()), (30.0, Some(9.0)));
    }
}
