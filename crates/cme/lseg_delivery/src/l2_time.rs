//! Exchange time of every L2 update, stored next to the book in the same RocksDB
//! (see `docs/lseg/l2_trade_attribution.md`).
//!
//! * key `T<RIC>\0<UTC second u32 BE>`: one key per RIC and non-empty second,
//!   exactly the seconds of the book keys `U<RIC>\0<second>` (`l2_db`), value =
//!   varint(n) then n codes, one per update in the order of the book bucket.
//!   A code is 0 when the source row has no exchange time, otherwise
//!   `zigzag(lag) + 1` with `lag = floor(Date-Time / 1 ms) - exchange time (UTC ms)`:
//!   the exchange time of an update is `floor(Date-Time / 1 ms) - lag`. A lag is a
//!   few milliseconds, so a code is one byte.
//! * Sources: Normalized LL2 `Exch Time` (ms precision) and Raw LL2 `TIMACT_MS`
//!   (written into the `Exch Time` column by `l2_raw`). Both are UTC times of day of
//!   the same clock; the day is the one of `Date-Time`, moved by a day when the two
//!   are more than 12 h apart (an update just after midnight stamped 23:59:59.9).
//! * key `N<unit>`: completion marker of the times of a unit (a product of a day
//!   database, or a stream unit); key `Q|<RIC>`: a finished RIC of a stream unit
//!   (the counterpart of `R|<RIC>`). Readers only trust times of a marked unit.
use crate::l2_layout::{get_varint, put_varint};
use anyhow::{ensure, Context, Result};
use rocksdb::{IteratorMode, ReadOptions, DB};

/// `format` of the `N` markers.
pub const TIME_FORMAT: &str = "exch-ms-lag";
const DAY_NS: i64 = 86_400_000_000_000;
const MS: i64 = 1_000_000;

pub fn time_prefix(ric: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(ric.len() + 2);
    k.push(b'T');
    k.extend_from_slice(ric.as_bytes());
    k.push(0);
    k
}

pub fn time_key(prefix: &[u8], sec: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(prefix.len() + 4);
    k.extend_from_slice(prefix);
    k.extend_from_slice(&sec.to_be_bytes());
    k
}

/// Completion marker of the times of a unit (`product` of a day database, or the
/// id of a stream unit).
pub fn time_marker_key(unit: &str) -> Vec<u8> {
    let mut k = vec![b'N'];
    k.extend_from_slice(unit.as_bytes());
    k
}

/// A RIC of a stream unit whose times are complete.
pub fn ric_done_key(ric: &str) -> Vec<u8> {
    let mut k = b"Q|".to_vec();
    k.extend_from_slice(ric.as_bytes());
    k
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}
fn unzigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

/// The last field of a row (`Exch Time` of a Normalized row).
pub fn last_field(line: &[u8]) -> &[u8] {
    match memchr::memrchr(b',', line) {
        Some(i) => &line[i + 1..],
        None => &[],
    }
}

/// `HH:MM:SS[.f{1,9}]` -> nanoseconds of the day; empty -> None.
pub fn parse_hms(f: &[u8]) -> Result<Option<i64>> {
    if f.is_empty() {
        return Ok(None);
    }
    let bad = || format!("bad exchange time {:?}", String::from_utf8_lossy(f));
    ensure!(f.len() >= 8 && f[2] == b':' && f[5] == b':', "{}", bad());
    let two = |i: usize| -> Result<i64> {
        let (a, b) = (f[i], f[i + 1]);
        ensure!(a.is_ascii_digit() && b.is_ascii_digit(), "{}", bad());
        Ok(((a - b'0') * 10 + (b - b'0')) as i64)
    };
    let (h, m, s) = (two(0)?, two(3)?, two(6)?);
    ensure!(h < 24 && m < 60 && s < 61, "{}", bad());
    let mut ns = 0i64;
    if f.len() > 8 {
        ensure!(f[8] == b'.' && f.len() > 9 && f.len() <= 18, "{}", bad());
        for &c in &f[9..] {
            ensure!(c.is_ascii_digit(), "{}", bad());
            ns = ns * 10 + (c - b'0') as i64;
        }
        for _ in f.len() - 9..9 {
            ns *= 10;
        }
    }
    Ok(Some(((h * 60 + m) * 60 + s) * 1_000_000_000 + ns))
}

/// UTC time (ns) of an exchange time of day next to `Date-Time` `t`.
pub fn exch_ns(t: i64, hms_ns: i64) -> i64 {
    let x = t.div_euclid(DAY_NS) * DAY_NS + hms_ns;
    if x - t > DAY_NS / 2 {
        x - DAY_NS
    } else if t - x > DAY_NS / 2 {
        x + DAY_NS
    } else {
        x
    }
}

/// Code of one update: 0 = no exchange time, else zigzag(lag ms) + 1.
pub fn code(t: i64, exch_field: &[u8]) -> Result<u64> {
    Ok(match parse_hms(exch_field)? {
        None => 0,
        Some(h) => zigzag(t.div_euclid(MS) - exch_ns(t, h).div_euclid(MS)) + 1,
    })
}

/// Exchange time (UTC ms) of an update with `Date-Time` `t` and code `c`.
pub fn exch_ms(t: i64, c: u64) -> Option<i64> {
    (c != 0).then(|| t.div_euclid(MS) - unzigzag(c - 1))
}

/// Groups the codes of one RIC by UTC second (the book's bucket).
#[derive(Default)]
pub struct TimeBucketWriter {
    sec: Option<u32>,
    n: u64,
    buf: Vec<u8>,
}

impl TimeBucketWriter {
    pub fn new() -> Self {
        Self::default()
    }
    fn flush(&mut self, emit: &mut dyn FnMut(u32, &[u8]) -> Result<()>) -> Result<()> {
        if let Some(s) = self.sec.take() {
            if self.n > 0 {
                let mut v = Vec::with_capacity(self.buf.len() + 4);
                put_varint(&mut v, self.n);
                v.extend_from_slice(&self.buf);
                emit(s, &v)?;
            }
        }
        self.buf.clear();
        self.n = 0;
        Ok(())
    }
    pub fn push(
        &mut self,
        t: i64,
        code: u64,
        emit: &mut dyn FnMut(u32, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let s = crate::l2_layout::bucket_of(t);
        if self.sec != Some(s) {
            self.flush(emit)?;
            self.sec = Some(s);
        }
        put_varint(&mut self.buf, code);
        self.n += 1;
        Ok(())
    }
    pub fn finish(&mut self, emit: &mut dyn FnMut(u32, &[u8]) -> Result<()>) -> Result<()> {
        self.flush(emit)
    }
}

/// Codes of one time bucket.
pub fn decode_codes(v: &[u8], out: &mut Vec<u64>) -> Result<()> {
    out.clear();
    let mut pos = 0usize;
    let n = get_varint(v, &mut pos)?;
    for _ in 0..n {
        out.push(get_varint(v, &mut pos)?);
    }
    ensure!(pos == v.len(), "trailing bytes in a time bucket");
    Ok(())
}

/// Calls `f(second, codes)` for every time key of `ric` in `[from_sec, to_sec)`.
pub fn read_times(
    db: &DB,
    ric: &str,
    from_sec: u32,
    to_sec: u32,
    f: &mut dyn FnMut(u32, &[u64]) -> Result<()>,
) -> Result<()> {
    let prefix = time_prefix(ric);
    let mut ro = ReadOptions::default();
    ro.set_iterate_upper_bound(time_key(&prefix, to_sec));
    ro.fill_cache(false);
    let mut codes = Vec::new();
    for item in db.iterator_opt(
        IteratorMode::From(&time_key(&prefix, from_sec), rocksdb::Direction::Forward),
        ro,
    ) {
        let (k, v) = item?;
        ensure!(k.len() == prefix.len() + 4, "bad time key length for {ric}");
        let sec = u32::from_be_bytes(k[prefix.len()..].try_into().context("key")?);
        decode_codes(&v, &mut codes).with_context(|| format!("{ric} second {sec}"))?;
        f(sec, &codes)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_round_trip_including_midnight() {
        let day = 20_000 * DAY_NS;
        for (t, f, want) in [
            (
                day + 9 * 3_600_000_000_000 + 313_564_047,
                "09:00:00.299000000",
                Some(day / MS + 9 * 3_600_000 + 299),
            ),
            // received just after midnight, stamped before it
            (day + 5_000_000, "23:59:59.998000000", Some(day / MS - 2)),
            // received just before midnight, stamped after it (clock skew)
            (day - 1_000_000, "00:00:00.001", Some(day / MS + 1)),
            (day + 1, "", None),
        ] {
            let c = code(t, f.as_bytes()).unwrap();
            assert_eq!(exch_ms(t, c), want, "{f}");
            if want.is_some() {
                assert!(c < 128 || f.is_empty(), "small lags are one byte: {c}");
            }
        }
        assert!(code(day, b"25:00:00").is_err());
        assert!(code(day, b"12:00:00.1234567890").is_err());
    }

    #[test]
    fn buckets_follow_the_book_seconds() {
        let mut w = TimeBucketWriter::new();
        let mut got: Vec<(u32, Vec<u64>)> = Vec::new();
        let mut emit = |s: u32, v: &[u8]| {
            let mut c = Vec::new();
            decode_codes(v, &mut c)?;
            got.push((s, c));
            Ok(())
        };
        for (t, c) in [
            (1_500_000_000i64, 3u64),
            (1_900_000_000, 0),
            (5_000_000_000, 7),
        ] {
            w.push(t, c, &mut emit).unwrap();
        }
        w.finish(&mut emit).unwrap();
        assert_eq!(got, vec![(1, vec![3, 0]), (5, vec![7])]);
    }
}
