//! Bounded HTTP mirror of the append-only Tonglian msg tree. Only background
//! refresh and the daily job perform HTTP. Existing MDL parsers read local files.
use super::{parse_day, parse_update_time, Columns, QueueColumns};
use crate::Exchange;
use anyhow::{ensure, Context, Result};
use chrono::{Datelike, Days, NaiveDate, NaiveTime, Timelike, Weekday};
use reqwest::{blocking::Client, header, redirect::Policy, StatusCode, Url};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Duration,
};

const CHUNK: u64 = 8 << 20;
const SAMPLE: u64 = 16 << 10;
const EXCHANGES: [Exchange; 6] = [
    Exchange::Ccfx,
    Exchange::Xdce,
    Exchange::Xgfe,
    Exchange::Xsge,
    Exchange::Xsie,
    Exchange::Xzce,
];

pub struct Archive {
    client: Client,
    base: Url,
}

pub struct Catalog(BTreeMap<NaiveDate, BTreeSet<String>>);

impl Catalog {
    pub fn trading_days(&self) -> Vec<NaiveDate> {
        self.0
            .iter()
            .filter_map(|(&d, names)| names.contains(Exchange::Ccfx.msg_stem()).then_some(d))
            .collect()
    }
    fn previous(&self, day: NaiveDate) -> Result<NaiveDate> {
        self.0
            .range(..day)
            .rev()
            .find_map(|(&d, names)| names.contains(Exchange::Ccfx.msg_stem()).then_some(d))
            .with_context(|| format!("no preceding CFFEX marker for {day}"))
    }
}

impl Archive {
    fn parse_url(url: &str) -> Result<Url> {
        let base = Url::parse(url)?;
        ensure!(
            matches!(base.scheme(), "http" | "https")
                && base.host().is_some()
                && base.username().is_empty()
                && base.password().is_none()
                && base.path().ends_with('/')
                && base.query().is_none()
                && base.fragment().is_none(),
            "msg_http_url must be a credential-free HTTP directory ending in /"
        );
        Ok(base)
    }

    pub fn validate(url: &str, root: &Path) -> Result<()> {
        Self::parse_url(url)?;
        ensure!(
            root.is_absolute()
                && !root.starts_with("/mnt/nfs")
                && !root
                    .components()
                    .any(|c| c == std::path::Component::ParentDir),
            "HTTP msg_root must be a dedicated absolute local cache path"
        );
        Ok(())
    }

    pub fn new(url: &str) -> Result<Self> {
        let base = Self::parse_url(url)?;
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(4))
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self { client, base })
    }

    fn listing(&self, path: &str) -> Result<BTreeSet<String>> {
        let response = self
            .client
            .get(self.base.join(path)?)
            .send()?
            .error_for_status()?;
        ensure!(
            response.status() == StatusCode::OK,
            "unexpected HTTP index status {}",
            response.status()
        );
        let mut page = String::new();
        response.take(2_000_001).read_to_string(&mut page)?;
        ensure!(
            page.len() <= 2_000_000 && page.contains("</html>"),
            "incomplete HTTP directory listing {path}"
        );
        // The server publishes nginx autoindex pages. Links are only used to
        // select dates or exact known filenames, never as request URLs.
        Ok(page
            .split("href=\"")
            .skip(1)
            .filter_map(|s| s.split_once('"').map(|(v, _)| v.to_owned()))
            .collect())
    }

    /// Include the previous full day and every intervening natural-day tail.
    pub fn catalog(&self, from: NaiveDate, end: NaiveDate, lookback: u64) -> Result<Catalog> {
        let lower = from
            .checked_sub_days(Days::new(lookback))
            .context("msg lookback overflow")?;
        let mut days = BTreeMap::new();
        let dates = self
            .listing("")?
            .into_iter()
            .filter_map(|s| {
                let s = s.strip_suffix('/')?;
                (s.len() == 8 && s.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| parse_day(s).ok())
                    .flatten()
            })
            .filter(|d| *d >= lower && *d <= end)
            .collect::<BTreeSet<_>>();
        for day in dates.into_iter().rev() {
            let names = self.listing(&format!("{}/", day.format("%Y%m%d")))?;
            let full = names.contains(Exchange::Ccfx.msg_stem());
            ensure!(
                full || day.weekday() == Weekday::Sat,
                "missing CFFEX marker in HTTP directory {day}"
            );
            days.insert(day, names);
            if full && day < from {
                break;
            }
        }
        ensure!(!days.is_empty(), "no HTTP msg dates in {lower}..={end}");
        Ok(Catalog(days))
    }

    /// One writer owns the entire tree while syncing or consuming it. A
    /// pre-existing directory with unknown provenance must never be adopted.
    pub fn lock(&self, root: &Path) -> Result<Cache> {
        Self::validate(self.base.as_str(), root)?;
        let mut parent = PathBuf::new();
        for part in root.components() {
            parent.push(part);
            ensure!(!parent.is_symlink(), "symlink in cache path {parent:?}");
        }
        fs::create_dir_all(root)?;
        let marker = root.join(".msg-http-source");
        ensure!(!marker.is_symlink(), "symlink in cache path");
        if !marker.try_exists()? {
            ensure!(
                fs::read_dir(root)?.next().is_none(),
                "HTTP cache must start empty: {root:?}"
            );
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&marker)?;
        file.try_lock().context("HTTP msg cache already in use")?;
        let mut source = String::new();
        file.read_to_string(&mut source)?;
        if source.is_empty() {
            for entry in fs::read_dir(root)? {
                ensure!(
                    entry?.path() == marker,
                    "HTTP cache must start empty: {root:?}"
                );
            }
            file.write_all(self.base.as_str().as_bytes())?;
            file.sync_all()?;
        } else {
            ensure!(
                source == self.base.as_str(),
                "HTTP msg cache belongs to another source"
            );
        }
        Ok(Cache {
            root: root.to_path_buf(),
            _guard: file,
        })
    }

    fn range(&self, url: &Url, start: u64, end: u64, size: u64) -> Result<Vec<u8>> {
        ensure!(
            start < end && end <= size && end - start <= CHUNK,
            "invalid byte interval"
        );
        let r = self
            .client
            .get(url.clone())
            .header(header::ACCEPT_ENCODING, "identity")
            .header(header::RANGE, format!("bytes={start}-{}", end - 1))
            .send()?;
        ensure!(
            r.status() == StatusCode::PARTIAL_CONTENT,
            "expected HTTP 206, received {}",
            r.status()
        );
        let value = r
            .headers()
            .get(header::CONTENT_RANGE)
            .context("missing Content-Range")?
            .to_str()?;
        let total = value
            .strip_prefix(&format!("bytes {start}-{}/", end - 1))
            .context("wrong Content-Range bounds")?
            .parse::<u64>()?;
        ensure!(total >= size, "source shrank during HTTP transfer");
        ensure!(
            r.headers()
                .get(header::CONTENT_ENCODING)
                .is_none_or(|v| v == "identity"),
            "encoded HTTP range"
        );
        let mut bytes = Vec::with_capacity((end - start) as usize);
        r.take(end - start + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 == end - start, "incomplete HTTP range");
        Ok(bytes)
    }

    // A past file often ends in the NEXT trading day's night session. Seek
    // the TradDay transition rather than treating 23:59 as proof of a close.
    fn check_close(
        &self,
        url: &Url,
        size: u64,
        day: NaiveDate,
        close: NaiveTime,
        parse: impl Fn(csv::StringRecord) -> Result<(NaiveDate, NaiveTime)>,
    ) -> Result<()> {
        let (mut lo, mut hi) = (0, size);
        loop {
            let scan = hi - lo <= SAMPLE * 2;
            let start = if scan { lo } else { lo + (hi - lo) / 2 };
            let end = if scan { hi } else { start + SAMPLE };
            let bytes = self.range(url, start, end, size)?;
            // Drop the first partial row (or header) and any incomplete tail.
            let a = bytes
                .iter()
                .position(|b| *b == b'\n')
                .context("missing MDL newline")?
                + 1;
            let b = bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .context("missing MDL newline")?
                + 1;
            ensure!(a < b, "no complete rows near MDL close");
            let mut csv = csv::ReaderBuilder::new()
                .has_headers(false)
                .from_reader(&bytes[a..b]);
            let previous = (lo, hi);
            for row in csv.records() {
                let (trade, clock) = parse(row?)?;
                if trade == day && clock >= close && clock.hour() < 20 {
                    return Ok(());
                }
                if !scan {
                    if trade > day || clock.hour() >= 20 {
                        hi = end;
                    } else {
                        lo = start;
                    }
                    break;
                }
            }
            ensure!(
                (lo, hi) != previous,
                "{day}: no day-session close at or after {close}"
            );
        }
    }

    fn probe(&self, day: NaiveDate, name: &str, close: Option<NaiveTime>) -> Result<Remote> {
        let url = self
            .base
            .join(&format!("{}/{name}", day.format("%Y%m%d")))?;
        let r = self
            .client
            .head(url.clone())
            .header(header::ACCEPT_ENCODING, "identity")
            .send()?
            .error_for_status()?;
        ensure!(
            r.status() == StatusCode::OK,
            "unexpected HEAD status {}",
            r.status()
        );
        let size = r
            .headers()
            .get(header::CONTENT_LENGTH)
            .context("missing Content-Length")?
            .to_str()?
            .parse::<u64>()?;
        ensure!(size > 0, "empty MDL file");
        let head = self.range(&url, 0, size.min(SAMPLE), size)?;
        let tail = if size <= SAMPLE {
            head.clone()
        } else {
            self.range(&url, size - SAMPLE, size, size)?
        };
        let complete = tail
            .iter()
            .rposition(|b| *b == b'\n')
            .context("no complete MDL line")?
            + 1;
        let end = size - tail.len() as u64 + complete as u64;
        let last = tail[..complete - 1]
            .iter()
            .rposition(|b| *b == b'\n')
            .context("missing MDL data row")?
            + 1;
        let mut csv = csv::ReaderBuilder::new()
            .flexible(true)
            .from_reader(head.as_slice());
        let h = csv.headers()?;
        let (trade, action, clock) = if EXCHANGES.iter().any(|e| e.msg_queue_stem() == Some(name)) {
            let c = QueueColumns::from_header(h).context("invalid MDL queue header")?;
            (c.trad_day, c.action_day, c.update_time)
        } else {
            let c = Columns::from_header(h).context("invalid MDL quote header")?;
            ensure!(
                !c.is_combo && c.volume.is_some() && c.last_price.is_some(),
                "not a futures quote file"
            );
            (c.trad_day, c.action_day, c.update_time)
        };
        let fields = h.len();
        let parse = |row: csv::StringRecord| -> Result<(NaiveDate, NaiveTime)> {
            ensure!(row.len() == fields, "MDL row width differs from header");
            let field = |i: usize| row.get(i).context("missing MDL field");
            ensure!(
                parse_day(field(action.context("missing ActionDay")?)?)? == day,
                "wrong MDL natural day"
            );
            Ok((
                parse_day(field(trade)?)?,
                parse_update_time(field(clock.context("missing UpdateTime")?)?)
                    .context("invalid MDL time")?,
            ))
        };
        let first = parse(csv.records().next().context("missing first MDL row")??)?;
        let last = parse(
            csv::ReaderBuilder::new()
                .has_headers(false)
                .from_reader(&tail[last..complete])
                .records()
                .next()
                .context("missing last MDL row")??,
        )?;
        if let Some(close) = close {
            ensure!(size == end, "unfinished last MDL line");
            if last.0 > day || last.1.hour() >= 20 {
                self.check_close(&url, size, day, close, parse)?;
            } else {
                ensure!(
                    last.0 == day && last.1 >= close,
                    "incomplete day close, tail {} {}",
                    last.0,
                    last.1
                );
            }
        }
        Ok(Remote {
            url,
            size,
            end,
            first,
            last,
            head,
            tail: tail[..complete].to_vec(),
        })
    }

    /// Advance only across complete rows. A short response or a restart
    /// leaves a verified prefix; the next pass checks its join before appending.
    fn append(&self, path: &Path, remote: &Remote) -> Result<()> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .truncate(false)
            .create(true)
            .open(path)?;
        let mut offset = file.metadata()?.len();
        ensure!(
            offset <= remote.end,
            "MDL source truncated; cache left untouched"
        );
        if offset > 0 {
            let mut prefix = vec![0; remote.head.len().min(offset as usize)];
            file.read_exact(&mut prefix)?;
            ensure!(prefix == remote.head[..prefix.len()], "MDL prefix changed");
            let start = offset.saturating_sub(SAMPLE);
            file.seek(SeekFrom::Start(start))?;
            let mut local = vec![0; (offset - start) as usize];
            file.read_exact(&mut local)?;
            let expected = if offset == remote.end && local.len() == remote.tail.len() {
                remote.tail.clone()
            } else {
                self.range(&remote.url, start, offset, remote.size)?
            };
            ensure!(local == expected, "MDL splice mismatch at {offset}");
            if offset == remote.end {
                return Ok(());
            }
        }
        while offset < remote.end {
            let end = (offset + CHUNK).min(remote.end);
            let bytes = self.range(&remote.url, offset, end, remote.size)?;
            if offset == 0 {
                let n = bytes.len().min(remote.head.len());
                ensure!(
                    bytes[..n] == remote.head[..n],
                    "MDL head changed during transfer"
                );
            }
            if end == remote.end {
                let n = bytes.len().min(remote.tail.len());
                ensure!(
                    bytes[bytes.len() - n..] == remote.tail[remote.tail.len() - n..],
                    "MDL tail changed during transfer"
                );
            }
            let count = bytes
                .iter()
                .rposition(|b| *b == b'\n')
                .context("MDL row too long")?
                + 1;
            ensure!(
                end != remote.end || count == bytes.len(),
                "MDL end changed during transfer"
            );
            if let Err(e) = file.write_all(&bytes[..count]) {
                file.set_len(offset)?;
                return Err(e.into());
            }
            offset += count as u64;
        }
        file.sync_data()?;
        Ok(())
    }
}

struct Remote {
    url: Url,
    size: u64,
    end: u64,
    head: Vec<u8>,
    tail: Vec<u8>,
    first: (NaiveDate, NaiveTime),
    last: (NaiveDate, NaiveTime),
}

type Plan = Vec<(PathBuf, Remote)>;

impl Archive {
    /// Build a plan from small remote samples before transferring any large
    /// files. On a normal overnight transition D's first trades belong to
    /// the preceding open directory. A Saturday tail alone cannot replace it.
    fn plan(
        &self,
        catalog: &Catalog,
        day: NaiveDate,
        exchange: Exchange,
        finalized: bool,
    ) -> Result<Plan> {
        let prev = catalog.previous(day)?;
        let main = exchange.msg_stem();
        let mut plan = Plan::new();
        let full = catalog
            .0
            .get(&day)
            .is_some_and(|names| names.contains(Exchange::Ccfx.msg_stem()));
        ensure!(!finalized || full, "{day}: missing CFFEX day marker");
        let normal = day - prev == chrono::Duration::days(1)
            || (prev.weekday() == Weekday::Fri && day - prev == chrono::Duration::days(3));
        let overnight = matches!(
            exchange,
            Exchange::Xsge | Exchange::Xsie | Exchange::Xdce | Exchange::Xzce
        );
        let midnight = matches!(exchange, Exchange::Xsge | Exchange::Xsie);
        let time = |h, m| NaiveTime::from_hms_opt(h, m, 0).unwrap();
        // Once the evening has opened, the live reader needs the next
        // trading day's prefix only. A gap in the preceding session must
        // still block the daily archive, but not tomorrow's live session.
        let mut current = if full && !finalized && overnight {
            let remote = self.probe(day, main, None)?;
            if remote.last.0 > day && remote.last.1 >= time(20, 0) {
                return Ok(vec![(
                    PathBuf::from(day.format("%Y%m%d").to_string()).join(main),
                    remote,
                )]);
            }
            Some(remote)
        } else {
            None
        };
        for name in std::iter::once(main).chain(exchange.msg_queue_stem().filter(|_| finalized)) {
            for (&date, files) in catalog.0.range(prev..=day) {
                let open = files.contains(Exchange::Ccfx.msg_stem());
                if !finalized && full && !overnight && date < day {
                    continue;
                }
                if !open && !midnight {
                    continue;
                }
                ensure!(files.contains(name), "{date}: missing {name}");
                let remote = if date == day { current.take() } else { None };
                let close = (date == day && finalized).then(|| {
                    if exchange == Exchange::Ccfx {
                        time(15, 14)
                    } else {
                        time(14, 59)
                    }
                });
                let remote = remote
                    .map_or_else(|| self.probe(date, name, close), Ok)
                    .with_context(|| format!("probe {date}/{name}"))?;
                let (trade, clock) = remote.last;
                if finalized && date != day {
                    ensure!(
                        remote.end == remote.size,
                        "{date}/{name}: unfinished last line"
                    );
                }
                if date == prev && full && overnight {
                    ensure!(
                        trade == prev || trade == day,
                        "{date}/{name}: unexpected trading day {trade} before {day}"
                    );
                }
                if date == prev && full && normal && overnight {
                    let close = if midnight { time(23, 59) } else { time(22, 59) };
                    ensure!(
                        trade == day && clock >= close,
                        "{date}/{name}: missing night session for {day}, tail {trade} {clock}"
                    );
                    if midnight {
                        ensure!(
                            catalog
                                .0
                                .contains_key(&prev.succ_opt().context("date overflow")?),
                            "{date}/{name}: missing midnight continuation"
                        );
                    }
                }
                if !open {
                    let prior = plan.last().context("missing Friday night")?;
                    ensure!(
                        date == prev.succ_opt().context("date overflow")?
                            && prior.1.last.0 == trade
                            && prior.1.last.1 >= time(23, 59)
                            && remote.first.0 == trade
                            && remote.first.1 < time(0, 1)
                            && (!full || (trade == day && clock >= time(2, 29))),
                        "{date}/{name}: incomplete overnight tail for {day}"
                    );
                }
                if date == day && full {
                    ensure!(
                        remote.first.0 == day && remote.first.1 < time(9, 31),
                        "{date}/{name}: missing day open"
                    );
                    if midnight && normal && prev.succ_opt() == Some(day) {
                        ensure!(
                            remote.first.1 < time(0, 1),
                            "{date}/{name}: missing midnight continuation"
                        );
                    }
                }
                plan.push((
                    PathBuf::from(date.format("%Y%m%d").to_string()).join(name),
                    remote,
                ));
            }
        }
        Ok(plan)
    }

    fn download(&self, cache: &Cache, plan: Plan) -> Result<()> {
        for (relative, remote) in plan {
            let path = cache.root.join(&relative);
            let dir = path.parent().context("invalid cache path")?;
            fs::create_dir_all(dir)?;
            ensure!(
                !dir.is_symlink() && !path.is_symlink(),
                "symlink in MDL cache"
            );
            self.append(&path, &remote)
                .with_context(|| format!("sync {relative:?}"))?;
        }
        Ok(())
    }

    /// Check all channels, including queues consumed by the daily replay,
    /// before it may open RocksDB or advance the published state.
    pub fn prepare_day(
        &self,
        cache: Option<&Cache>,
        catalog: &Catalog,
        day: NaiveDate,
    ) -> Result<()> {
        let mut plan = Plan::new();
        for exchange in EXCHANGES {
            plan.extend(self.plan(catalog, day, exchange, true)?);
        }
        if let Some(cache) = cache {
            self.download(cache, plan)?;
            cache.prune(day, super::DEFAULT_LOOKBACK_DAYS)?;
        }
        Ok(())
    }
}

pub struct Cache {
    root: PathBuf,
    _guard: File,
}

/// One refresh cycle. Do not hold a reader's exchange lock across HTTP.
pub struct Refresh {
    archive: Archive,
    catalog: Catalog,
    cache: Cache,
    today: NaiveDate,
}

impl Refresh {
    pub fn new(url: &str, root: &Path, today: NaiveDate, lookback: u64) -> Result<Self> {
        let archive = Archive::new(url)?;
        let cache = archive.lock(root)?;
        let catalog = archive.catalog(today, today, lookback)?;
        cache.prune(today, lookback)?;
        Ok(Self {
            archive,
            catalog,
            cache,
            today,
        })
    }
    /// Only return the exact files verified in this cycle. Rediscovering
    /// files in the cache could pick up a partial prefix from a failed run.
    pub fn sync(&self, exchange: Exchange) -> Result<VerifiedFiles> {
        let plan = self
            .archive
            .plan(&self.catalog, self.today, exchange, false)?;
        let day = plan.last().context("no MDL files")?.1.last.0;
        let paths = plan
            .iter()
            .map(|(relative, _)| self.cache.root.join(relative))
            .collect();
        self.archive.download(&self.cache, plan)?;
        Ok(VerifiedFiles { day, paths })
    }
}

pub struct VerifiedFiles {
    pub day: NaiveDate,
    pub paths: Vec<PathBuf>,
}

impl Cache {
    /// Only unlink known cache files inside dated directories of this mirror.
    /// Keep at least the complete source discovery window.
    fn prune(&self, day: NaiveDate, lookback: u64) -> Result<()> {
        let root = &self.root;
        let floor = day
            .checked_sub_days(Days::new(lookback))
            .context("date underflow")?;
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if !entry.file_type()?.is_dir()
                || name.len() != 8
                || !parse_day(name).is_ok_and(|d| d < floor)
            {
                continue;
            }
            for exchange in EXCHANGES {
                for file in std::iter::once(exchange.msg_stem()).chain(exchange.msg_queue_stem()) {
                    let path = entry.path().join(file);
                    if !path.is_symlink() && path.is_file() {
                        fs::remove_file(path)?;
                    }
                }
            }
            if fs::read_dir(entry.path())?.next().is_none() {
                fs::remove_dir(entry.path())?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
