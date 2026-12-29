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
use crate::calendar::is_globex_business_day;
use chrono::{DateTime, Duration, NaiveDate, NaiveDateTime, TimeZone};
use chrono_tz::{America, Asia, Australia, Europe, Tz};
use std::collections::BTreeMap;

pub const NS: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * NS;
const DAY: i64 = 86_400 * NS;

/// Exchange trading-session calendar convention used to map UTC timestamps to exchange trade
/// dates and to compute strict pre-open causal cutoffs (`session_open(E) - cutoff_minutes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExchangeSession {
    pub tz: Tz,
    /// When true, the trading session for date E opens on calendar day `E - 1` at
    /// `open_hour:open_minute` local time (e.g., CME Globex 17:00 CT, HKEX T+1 17:15 HKT).
    pub open_prev_day: bool,
    pub open_hour: u32,
    pub open_minute: u32,
    /// CME cryptocurrency futures: 24/7 trading from `crypto_launch` on (see docs/cme_roll.md).
    pub continuous: bool,
}

/// CME cryptocurrency futures (LSEG roots): Bitcoin and Ether.
pub const CRYPTO_PRODUCTS: [&str; 2] = ["BTC", "HTE"];

/// Chicago hour at which the trade date of the 24/7 products rolls, Monday to Friday.
const CRYPTO_ROLL_HOUR: u32 = 16;

/// 24/7 trading started on Friday 2026-05-29 at 16:00 CT with trade date 2026-06-01.
fn crypto_launch() -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, 5, 29)
        .unwrap()
        .and_hms_opt(CRYPTO_ROLL_HOUR, 0, 0)
        .unwrap()
}

fn crypto_first_day() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 6, 1).unwrap()
}

impl Default for ExchangeSession {
    fn default() -> Self {
        Self::for_exchange("cme")
    }
}

impl ExchangeSession {
    /// Returns the verified local session convention for an LSEG exchange directory.
    pub fn for_exchange(exchange: &str) -> Self {
        match exchange {
            "cbot" | "cme" | "comex" | "nymex" | "cfe" => Self {
                tz: America::Chicago,
                open_prev_day: true,
                open_hour: 17,
                open_minute: 0,
                continuous: false,
            },
            "eurex" => Self {
                tz: Europe::Berlin,
                open_prev_day: false,
                open_hour: 1,
                open_minute: 0,
                continuous: false,
            },
            "ice_europe" | "ice_endex" => Self {
                tz: Europe::London,
                open_prev_day: false,
                open_hour: 1,
                open_minute: 0,
                continuous: false,
            },
            "euronext_paris" => Self {
                tz: Europe::Paris,
                open_prev_day: false,
                open_hour: 8,
                open_minute: 0,
                continuous: false,
            },
            "ice_us" => Self {
                tz: America::New_York,
                open_prev_day: true,
                open_hour: 20,
                open_minute: 0,
                continuous: false,
            },
            "montreal" => Self {
                tz: America::Toronto,
                open_prev_day: true,
                open_hour: 20,
                open_minute: 0,
                continuous: false,
            },
            "hkex_futures" => Self {
                tz: Asia::Hong_Kong,
                open_prev_day: true,
                open_hour: 17,
                open_minute: 15,
                continuous: false,
            },
            "sgx" => Self {
                tz: Asia::Singapore,
                open_prev_day: true,
                open_hour: 17,
                open_minute: 15,
                continuous: false,
            },
            "ose" => Self {
                tz: Asia::Tokyo,
                open_prev_day: true,
                open_hour: 16,
                open_minute: 30,
                continuous: false,
            },
            "asx24" => Self {
                tz: Australia::Sydney,
                open_prev_day: true,
                open_hour: 17,
                open_minute: 10,
                continuous: false,
            },
            "krx" => Self {
                tz: Asia::Seoul,
                open_prev_day: true,
                open_hour: 18,
                open_minute: 0,
                continuous: false,
            },
            "b3" => Self {
                tz: America::Sao_Paulo,
                open_prev_day: false,
                open_hour: 9,
                open_minute: 0,
                continuous: false,
            },
            "mexder" => Self {
                tz: America::Mexico_City,
                open_prev_day: false,
                open_hour: 7,
                open_minute: 30,
                continuous: false,
            },
            "nse_ifsc" => Self {
                tz: Asia::Kolkata,
                open_prev_day: false,
                open_hour: 6,
                open_minute: 30,
                continuous: false,
            },
            "bursa_malaysia" => Self {
                tz: Asia::Kuala_Lumpur,
                open_prev_day: true,
                open_hour: 21,
                open_minute: 0,
                continuous: false,
            },
            _ => Self {
                tz: America::Chicago,
                open_prev_day: true,
                open_hour: 17,
                open_minute: 0,
                continuous: false,
            },
        }
    }

    /// The session convention of one product: `for_exchange`, and 24/7 trading for CME cryptocurrencies.
    pub fn for_product(product: &str, exchange: &str) -> Self {
        Self {
            continuous: CRYPTO_PRODUCTS.contains(&product),
            ..Self::for_exchange(exchange)
        }
    }

    /// Trade date `day` follows the 24/7 schedule.
    pub fn is_continuous(&self, day: NaiveDate) -> bool {
        self.continuous && day >= crypto_first_day()
    }

    /// Whether `day` can be a trade date. In 24/7 trading weekends and holidays count toward the next business day.
    pub fn is_trade_date(&self, day: NaiveDate) -> bool {
        !self.is_continuous(day) || is_globex_business_day(day)
    }

    /// Maps a UTC timestamp (ns) to this exchange's trade date.
    pub fn trade_date(&self, ts_ns: i64) -> NaiveDate {
        let local = DateTime::from_timestamp_nanos(ts_ns)
            .with_timezone(&self.tz)
            .naive_local();
        if self.continuous && local >= crypto_launch() {
            let mut day = (local + Duration::hours(24 - CRYPTO_ROLL_HOUR as i64)).date();
            while !is_globex_business_day(day) {
                day += Duration::days(1);
            }
            return day;
        }
        if self.open_prev_day {
            let shift_mins = 24 * 60 - (self.open_hour as i64 * 60 + self.open_minute as i64);
            (local + Duration::minutes(shift_mins)).date()
        } else {
            local.date()
        }
    }

    /// Session open instant (UTC ns) for exchange trade date `day`.
    pub fn session_open_ns(&self, day: NaiveDate) -> i64 {
        if self.is_continuous(day) {
            let mut prev = day - Duration::days(1);
            while !is_globex_business_day(prev) {
                prev -= Duration::days(1);
            }
            return self.local_ns(prev.and_hms_opt(CRYPTO_ROLL_HOUR, 0, 0).unwrap());
        }
        let open_date = if self.open_prev_day {
            day - Duration::days(1)
        } else {
            day
        };
        self.local_ns(
            open_date
                .and_hms_opt(self.open_hour, self.open_minute, 0)
                .expect("valid open time"),
        )
    }

    /// End (exclusive, UTC ns) of trade date `day`: 24 h after an ordinary open, 16:00 CT in 24/7 trading.
    pub fn session_end_ns(&self, day: NaiveDate) -> i64 {
        if self.continuous && day >= crypto_launch().date() {
            return self.local_ns(day.and_hms_opt(CRYPTO_ROLL_HOUR, 0, 0).unwrap());
        }
        self.session_open_ns(day + Duration::days(1))
    }

    fn local_ns(&self, local: NaiveDateTime) -> i64 {
        let dt = self
            .tz
            .from_local_datetime(&local)
            .earliest()
            .or_else(|| self.tz.from_local_datetime(&local).latest())
            .expect("resolvable local datetime");
        dt.timestamp_nanos_opt().unwrap()
    }

    /// Causal decision cutoff (UTC ns): `session_open(day) - cutoff_minutes`. In 24/7 trading the date before
    /// ends exactly when `day` opens, so its activity is complete only at the open itself.
    pub fn cutoff_ns(&self, day: NaiveDate, cutoff_minutes: i64) -> i64 {
        if self.is_continuous(day) {
            return self.session_open_ns(day);
        }
        self.session_open_ns(day) - cutoff_minutes * MINUTE
    }
}

/// The CME trade date of a UTC instant: Chicago local time plus 7 hours (17:00 CT opens the
/// next date; Sunday 17:00 opens Monday).
pub fn trade_date(ts_ns: i64) -> NaiveDate {
    ExchangeSession::for_exchange("cme").trade_date(ts_ns)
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
    session: ExchangeSession,
}

impl Accumulator {
    pub fn for_product(product: &str, exchange: &str) -> Self {
        Self {
            dates: BTreeMap::new(),
            carry: None,
            session: ExchangeSession::for_product(product, exchange),
        }
    }

    pub fn session(&self) -> ExchangeSession {
        self.session
    }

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
            let v = self
                .dates
                .entry(self.session.trade_date(m.ts_ns))
                .or_default();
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
            let v = self.dates.entry(self.session.trade_date(t0)).or_default();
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
    use chrono::Datelike;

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
    fn crypto_weekends_and_holidays_count_toward_the_next_business_day() {
        let btc = ExchangeSession::for_product("BTC", "cme");
        let d = |m, d| NaiveDate::from_ymd_opt(2026, m, d).unwrap();
        let ct = |m, day, h, min| btc.local_ns(d(m, day).and_hms_opt(h, min, 0).unwrap());
        // before the launch: 17:00 CT opens the next date
        assert_eq!(btc.trade_date(ct(5, 28, 16, 30)), d(5, 28));
        assert_eq!(btc.trade_date(ct(5, 29, 15, 59)), d(5, 29));
        // launch, weekend, daily roll at 16:00
        assert_eq!(btc.trade_date(ct(5, 29, 16, 0)), d(6, 1));
        assert_eq!(btc.trade_date(ct(5, 30, 12, 0)), d(6, 1));
        assert_eq!(btc.trade_date(ct(6, 1, 15, 59)), d(6, 1));
        assert_eq!(btc.trade_date(ct(6, 1, 16, 0)), d(6, 2));
        // Juneteenth (Friday), Labor Day (Monday), Thanksgiving
        assert_eq!(btc.trade_date(ct(6, 18, 16, 0)), d(6, 22));
        assert_eq!(btc.trade_date(ct(9, 7, 12, 0)), d(9, 8));
        assert_eq!(btc.trade_date(ct(11, 26, 12, 0)), d(11, 27));
        assert!(!btc.is_trade_date(d(9, 7)) && btc.is_trade_date(d(9, 8)));
        // every date's bounds agree with trade_date and leave no hole
        let mut last = btc.session_end_ns(d(5, 27));
        let mut day = d(5, 28);
        while day < d(12, 31) {
            if btc.is_trade_date(day)
                && !matches!(day.weekday(), chrono::Weekday::Sat | chrono::Weekday::Sun)
            {
                let (a, b) = (btc.session_open_ns(day), btc.session_end_ns(day));
                assert!(a == last && a < b, "{day}");
                assert_eq!((btc.trade_date(a), btc.trade_date(b - 1)), (day, day));
                last = b;
            }
            day += Duration::days(1);
        }
        assert_eq!(btc.cutoff_ns(d(9, 8), 5), ct(9, 4, 16, 0));
        // other products are unchanged
        let es = ExchangeSession::for_product("ES", "cme");
        assert_eq!(es.trade_date(ct(9, 8, 16, 30)), d(9, 8));
        assert_eq!(es.session_end_ns(d(9, 8)), ct(9, 8, 17, 0));
        assert_eq!(es.cutoff_ns(d(9, 8), 5), ct(9, 7, 16, 55));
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

    #[test]
    fn exchange_sessions_map_trade_dates_and_cutoffs() {
        let cme = ExchangeSession::for_exchange("cme");
        assert_eq!(
            cme.cutoff_ns(d("2026-11-25"), 5),
            utc("2026-11-24 22:55:00")
        );
        assert_eq!(
            cme.cutoff_ns(d("2026-06-10"), 5),
            utc("2026-06-09 21:55:00")
        );

        // Eurex: same-day 01:00 Berlin open (winter UTC+1 -> 00:00 UTC)
        let eurex = ExchangeSession::for_exchange("eurex");
        assert_eq!(
            eurex.trade_date(utc("2026-02-02 20:59:00")),
            d("2026-02-02")
        );
        assert_eq!(
            eurex.cutoff_ns(d("2026-02-02"), 5),
            utc("2026-02-01 23:55:00")
        );

        // HKEX: T+1 night session opens 17:15 HKT (09:15 UTC)
        let hkex = ExchangeSession::for_exchange("hkex_futures");
        assert_eq!(hkex.trade_date(utc("2026-01-15 09:14:00")), d("2026-01-15"));
        assert_eq!(hkex.trade_date(utc("2026-01-15 09:15:00")), d("2026-01-16"));
        assert_eq!(
            hkex.cutoff_ns(d("2026-01-16"), 5),
            utc("2026-01-15 09:10:00")
        );

        // OSE: night session opens 16:30 JST (07:30 UTC)
        let ose = ExchangeSession::for_exchange("ose");
        assert_eq!(ose.trade_date(utc("2026-06-10 07:29:00")), d("2026-06-10"));
        assert_eq!(ose.trade_date(utc("2026-06-10 07:30:00")), d("2026-06-11"));
    }
}
