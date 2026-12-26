//! 数据缺失清单: what the LSEG daily source has not sent, and what it sent but
//! is not delivered yet (CME 等期货 and 美股).
//!
//! Reads the upstream directory listings (one small page per product), the
//! `lseg-daily` state and the published US stock partitions. Runs in its own
//! background task: the listings take several seconds and must not delay the
//! other panels.
use crate::{util, AppState};
use anyhow::{Context, Result};
use chrono::{DateTime, Duration, FixedOffset, NaiveDate, NaiveDateTime, Utc};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

const REFRESH: std::time::Duration = std::time::Duration::from_secs(600);
const REQUESTS: usize = 6;
/// `lseg-daily` waits this long for a missing day before it skips it
/// (`hole_wait_hours`, docs/lseg/lseg_daily.md).
const HOLE_WAIT_HOURS: i64 = 72;
/// Days shown in the per-day tables.
const RECENT_DAYS: usize = 21;

#[derive(Debug, Clone, PartialEq)]
pub struct Listed {
    pub empty: bool,
    pub modified: Option<DateTime<Utc>>,
}

pub type Days = BTreeMap<NaiveDate, Listed>;
/// Product (or RIC) -> its formal files by date.
pub type Listing = BTreeMap<String, Days>;

pub fn spawn(state: Arc<AppState>) {
    tokio::spawn(async move {
        loop {
            let t = Instant::now();
            let r = collect(&state).await.map_err(|e| format!("{e:#}"));
            state.set("missing", t, r).await;
            tokio::time::sleep(REFRESH).await;
        }
    });
}

async fn collect(st: &Arc<AppState>) -> Result<Value> {
    let cfg = &st.cfg.missing;
    let futures = listing(st, "future_daily/normalised", "tick").await?;
    let normalised = listing(st, "stock_daily/normalised", "tick").await?;
    let raw = listing(st, "stock_daily/raw", "raw").await?;
    let state_path = st.cfg.lseg.lseg_daily_state.clone();
    let (calendar, stock_root) = (cfg.calendar.clone(), cfg.stock_root.clone());
    let (from, now) = (cfg.stock_start, Utc::now());
    st.blocking(move || -> Result<Value> {
        let delivered = delivered(&util::read_json(&state_path)?)?;
        let sessions = sessions(&calendar)?;
        let pub_normalised =
            published(&stock_root.join("lseg_tas_baseline/baseline_data_1min"), from)?;
        let pub_raw = published(&stock_root.join("baseline_data_1m_raw"), from)?;
        Ok(json!({
            "futures": futures_report(&futures, &delivered, now),
            "stocks": {
                "normalised": stock_report(&normalised, &pub_normalised, &sessions, from, now, "normalised", "tick"),
                "raw": stock_report(&raw, &pub_raw, &sessions, from, now, "raw", "raw"),
            },
        }))
    })
    .await
    .map_err(anyhow::Error::msg)?
}

async fn listing(st: &Arc<AppState>, dir: &str, kind: &'static str) -> Result<Listing> {
    let root = format!("{}/{dir}/", st.cfg.missing.source.trim_end_matches('/'));
    let products: Vec<String> = links(&get(&st.http, &root).await?)
        .into_iter()
        .filter_map(|(h, _)| h.strip_suffix('/').map(str::to_string))
        .collect();
    anyhow::ensure!(!products.is_empty(), "{root}: no product directories");
    let mut out = Listing::new();
    for chunk in products.chunks(REQUESTS) {
        let mut set = tokio::task::JoinSet::new();
        for p in chunk {
            let (http, url, p) = (st.http.clone(), format!("{root}{p}/"), p.clone());
            set.spawn(async move { get(&http, &url).await.map(|t| (p, t)) });
        }
        while let Some(r) = set.join_next().await {
            let (p, text) = r??;
            let days = parse_days(&p, kind, &text);
            out.insert(p, days);
        }
    }
    Ok(out)
}

async fn get(http: &reqwest::Client, url: &str) -> Result<String> {
    let mut last = None;
    for _ in 0..2 {
        match http
            .get(url)
            .send()
            .await
            .and_then(|r| r.error_for_status())
        {
            Ok(r) => match r.text().await {
                Ok(t) => return Ok(t),
                Err(e) => last = Some(e),
            },
            Err(e) => last = Some(e),
        }
    }
    Err(last.unwrap()).with_context(|| format!("GET {url}"))
}

/// `(href, text after </a>)` of every entry; `../` excluded.
fn links(html: &str) -> Vec<(&str, &str)> {
    html.lines()
        .filter_map(|l| {
            let rest = &l[l.find("<a href=\"")? + 9..];
            let href = &rest[..rest.find('"')?];
            let tail = &rest[rest.find("</a>")? + 4..];
            (!href.starts_with("..")).then_some((href, tail))
        })
        .collect()
}

/// Formal files `<product>_<YYYY-MM-DD>_<kind>.csv.gz`; `.part` files are not data.
pub fn parse_days(product: &str, kind: &str, html: &str) -> Days {
    let suffix = format!("_{kind}.csv.gz");
    links(html)
        .into_iter()
        .filter_map(|(name, tail)| {
            let date = name
                .strip_prefix(product)?
                .strip_prefix('_')?
                .strip_suffix(&suffix)?;
            let date = NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
            let mut f = tail.split_whitespace();
            let (d, t, size) = (f.next()?, f.next()?, f.next()?);
            // The listing prints the server's local time (Shanghai).
            let modified = NaiveDateTime::parse_from_str(&format!("{d} {t}"), "%d-%b-%Y %H:%M")
                .ok()
                .and_then(|n| {
                    n.and_local_timezone(FixedOffset::east_opt(8 * 3600)?)
                        .single()
                })
                .map(|t| t.with_timezone(&Utc));
            Some((
                date,
                Listed {
                    empty: size == "0",
                    modified,
                },
            ))
        })
        .collect()
}

fn delivered(state: &Value) -> Result<BTreeMap<String, BTreeSet<NaiveDate>>> {
    let map = state["delivered"]
        .as_object()
        .context("lseg-daily state: no delivered map")?;
    Ok(map
        .iter()
        .map(|(p, v)| {
            let days = v.as_array().into_iter().flatten();
            let days = days.filter_map(|d| d.as_str()?.parse().ok()).collect();
            (p.clone(), days)
        })
        .collect())
}

fn sessions(calendar: &Path) -> Result<BTreeSet<NaiveDate>> {
    let text = std::fs::read_to_string(calendar)
        .with_context(|| format!("read {}", calendar.display()))?;
    text.lines()
        .skip(1)
        .map(|l| {
            let d = l.split(',').next().unwrap_or_default();
            d.parse().with_context(|| format!("calendar date {d:?}"))
        })
        .collect()
}

/// `<root>/<venue>/<RIC>/<YYYYMMDD>.parquet`, days from `from` on.
fn published(root: &Path, from: NaiveDate) -> Result<BTreeMap<String, BTreeSet<NaiveDate>>> {
    let mut out = BTreeMap::new();
    for venue in ["ARCA", "BZX", "NASDAQ", "NYSE"] {
        let dir = root.join(venue);
        for ric in std::fs::read_dir(&dir).with_context(|| format!("list {}", dir.display()))? {
            let ric = ric?;
            let mut days = BTreeSet::new();
            for f in std::fs::read_dir(ric.path())? {
                let name = f?.file_name();
                let day = name.to_str().and_then(|n| n.strip_suffix(".parquet"));
                if let Some(d) = day.and_then(|d| NaiveDate::parse_from_str(d, "%Y%m%d").ok()) {
                    if d >= from {
                        days.insert(d);
                    }
                }
            }
            out.insert(ric.file_name().to_string_lossy().into_owned(), days);
        }
    }
    Ok(out)
}

/// Days in `expected` without a formal file although a later one exists.
fn holes(days: &Days, expected: &BTreeSet<NaiveDate>) -> Vec<NaiveDate> {
    let Some(last) = days.keys().next_back() else {
        return vec![];
    };
    let missing = expected.range(..last).filter(|d| !days.contains_key(d));
    missing.copied().collect()
}

fn iso(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub fn futures_report(
    listing: &Listing,
    delivered: &BTreeMap<String, BTreeSet<NaiveDate>>,
    now: DateTime<Utc>,
) -> Value {
    // The source has one file per product and calendar day, weekends included.
    let first = listing.values().filter_map(|d| d.keys().next()).min();
    let until = now.date_naive() - Duration::days(1);
    let expected: BTreeSet<NaiveDate> = first
        .into_iter()
        .flat_map(|f| f.iter_days().take_while(|d| *d <= until))
        .collect();
    let none = BTreeSet::new();
    let (mut missing, mut behind, mut undelivered) = (vec![], vec![], vec![]);
    let (mut empty_products, mut empty_days) = (vec![], BTreeMap::<NaiveDate, Vec<&str>>::new());
    for (p, days) in listing {
        let have = delivered.get(p).unwrap_or(&none);
        let front = have.iter().next_back().copied();
        for d in holes(days, &expected) {
            let later = days.range(d..).filter(|(_, f)| !f.empty).count();
            missing.push(json!({
                "code": p, "date": d, "later_files": later,
                "file": format!("future_daily/normalised/{p}/{p}_{d}_tick.csv.gz"),
            }));
        }
        let last = days.keys().next_back().copied();
        let tail: Vec<_> = expected
            .iter()
            .filter(|d| last.is_none_or(|l| **d > l))
            .collect();
        if !tail.is_empty() {
            behind.push(json!({"code": p, "last": last, "days": tail.len()}));
        }
        let empties: Vec<NaiveDate> = days.iter().filter(|x| x.1.empty).map(|x| *x.0).collect();
        if empties.len() * 2 > days.len() {
            empty_products.push(json!({
                "code": p, "days": empties.len(), "files": days.len(),
                "first": empties.first(), "last": empties.last(),
            }));
            // Its few other files are header-only; nothing to wait for.
            continue;
        }
        for d in empties {
            empty_days.entry(d).or_default().push(p);
        }
        let todo: Vec<(&NaiveDate, &Listed)> = days
            .iter()
            .filter(|(d, f)| !f.empty && !have.contains(d))
            .collect();
        if let (Some(&(next, file)), Some(front)) = (todo.first(), front) {
            // Same rule as lseg-daily: a day missing between the last
            // delivered one and the next file holds the product back.
            let gap: Vec<NaiveDate> = front.iter_days().skip(1).take_while(|d| d < next).collect();
            let wait = file.modified.map(|t| t + Duration::hours(HOLE_WAIT_HOURS));
            let held = !gap.is_empty() && wait.is_none_or(|w| w > now);
            undelivered.push(json!({
                "code": p, "delivered_to": front, "source_to": last, "files": todo.len(),
                "gap": gap, "held": held, "skip_at": wait.filter(|_| held).map(iso),
            }));
        } else if !todo.is_empty() {
            undelivered.push(json!({
                "code": p, "delivered_to": null, "source_to": last, "files": todo.len(),
                "gap": [], "held": false, "skip_at": null,
            }));
        }
    }
    let empty_days: Vec<Value> = empty_days
        .into_iter()
        .rev()
        .map(|(d, codes)| json!({"date": d, "codes": codes}))
        .collect();
    json!({
        "products": listing.len(), "first": first, "until": until,
        "missing": missing, "behind": behind, "undelivered": undelivered,
        "empty_products": empty_products, "empty_days": empty_days,
        "days": day_table(listing, delivered, &expected),
    })
}

pub fn stock_report(
    listing: &Listing,
    published: &BTreeMap<String, BTreeSet<NaiveDate>>,
    sessions: &BTreeSet<NaiveDate>,
    from: NaiveDate,
    now: DateTime<Utc>,
    dir: &str,
    kind: &str,
) -> Value {
    let until = now.date_naive() - Duration::days(1);
    let expected: BTreeSet<NaiveDate> = sessions.range(from..=until).copied().collect();
    let none = BTreeSet::new();
    let (mut missing, mut behind, mut empty, mut undelivered) = (vec![], vec![], vec![], vec![]);
    for (p, days) in listing {
        for d in holes(days, &expected) {
            missing.push(json!({
                "code": p, "date": d,
                "file": format!("stock_daily/{dir}/{p}/{p}_{d}_{kind}.csv.gz"),
            }));
        }
        let last = days.keys().next_back().copied();
        let tail: Vec<_> = expected
            .iter()
            .filter(|d| last.is_none_or(|l| **d > l))
            .collect();
        if !tail.is_empty() {
            behind.push(json!({"code": p, "last": last, "days": tail.len()}));
        }
        let have = published.get(p).unwrap_or(&none);
        for d in &expected {
            match days.get(d) {
                Some(f) if f.empty => empty.push(json!({
                    "code": p, "date": d,
                    "file": format!("stock_daily/{dir}/{p}/{p}_{d}_{kind}.csv.gz"),
                })),
                Some(_) if !have.contains(d) => {
                    undelivered.push(json!({"code": p, "date": d}));
                }
                _ => {}
            }
        }
    }
    json!({
        "products": listing.len(), "first": from, "until": until,
        "missing": missing, "behind": behind, "empty": empty, "undelivered": undelivered,
        "days": day_table(listing, published, &expected),
    })
}

/// Newest first: files, empty files, delivered products and who is missing.
fn day_table(
    listing: &Listing,
    delivered: &BTreeMap<String, BTreeSet<NaiveDate>>,
    expected: &BTreeSet<NaiveDate>,
) -> Vec<Value> {
    expected
        .iter()
        .rev()
        .take(RECENT_DAYS)
        .map(|d| {
            let files: Vec<&Listed> = listing.values().filter_map(|x| x.get(d)).collect();
            let missing: Vec<&String> = listing
                .iter()
                .filter(|(_, x)| !x.contains_key(d))
                .map(|(p, _)| p)
                .collect();
            json!({
                "date": d, "files": files.len(),
                "empty": files.iter().filter(|f| f.empty).count(),
                "delivered": listing.keys().filter(|p| delivered.get(*p).is_some_and(|x| x.contains(d))).count(),
                "missing": missing,
            })
        })
        .collect()
}

/// The section plus product names for every futures code it lists.
pub async fn report(st: &AppState) -> Value {
    let section = st.sections.read().await.get("missing").cloned();
    let index = st.index.read().await.clone();
    let mut names = BTreeMap::new();
    if let (Some(s), Some(ix)) = (&section, index) {
        let f = &s.data["futures"];
        for list in ["missing", "behind", "undelivered", "empty_products"] {
            for row in f[list].as_array().into_iter().flatten() {
                let code = row["code"].as_str().unwrap_or_default();
                if let Some(p) = ix.get(crate::search::Market::Lseg, code) {
                    names.insert(
                        code.to_string(),
                        json!({"name": p.name_cn.as_ref().or(p.name_en.as_ref()), "exchange": p.exchange_cn}),
                    );
                }
            }
        }
    }
    json!({"section": section, "names": names, "source": st.cfg.missing.source})
}

/// Where the page's inputs are; derived from `config/market_replay.toml`.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct MissingConfig {
    /// Upstream LSEG root (HTTP).
    pub source: String,
    /// NYSE sessions (`session_date,open_ts,close_ts`).
    pub calendar: PathBuf,
    /// `usstock_data`.
    pub stock_root: PathBuf,
    /// First session of the published LSEG tick bars.
    pub stock_start: NaiveDate,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> NaiveDate {
        s.parse().unwrap()
    }

    fn file(day: &str, size: &str) -> String {
        format!("<a href=\"NQ_{day}_tick.csv.gz\">NQ_{day}_tick.csv.gz</a>   25-Dec-2026 04:21   {size}\n")
    }

    fn nq() -> Listing {
        let html = format!(
            "<a href=\"../\">../</a>\n{}{}{}{}<a href=\"NQ_2026-12-15_tick.csv.gz.part\">x</a> 25-Dec-2026 04:21 1G\n",
            file("2026-12-13", "6M"),
            file("2026-12-14", "688M"),
            file("2026-12-16", "558M"),
            file("2026-12-17", "0"),
        );
        BTreeMap::from([("NQ".to_string(), parse_days("NQ", "tick", &html))])
    }

    #[test]
    fn listing_times_are_shanghai_and_part_files_are_ignored() {
        let l = nq();
        let days = &l["NQ"];
        assert_eq!(days.len(), 4);
        assert!(days[&d("2026-12-17")].empty);
        assert_eq!(
            iso(days[&d("2026-12-16")].modified.unwrap()),
            "2026-12-24T20:21:00Z"
        );
    }

    #[test]
    fn hole_holds_the_product_until_the_wait_is_over() {
        let done = BTreeMap::from([(
            "NQ".to_string(),
            BTreeSet::from([d("2026-12-13"), d("2026-12-14")]),
        )]);
        let at = |s: &str| futures_report(&nq(), &done, s.parse().unwrap());
        let r = at("2026-12-26T00:00:00Z");
        assert_eq!(r["missing"].as_array().unwrap().len(), 1);
        assert_eq!(r["missing"][0]["date"], "2026-12-15");
        assert_eq!(r["missing"][0]["later_files"], 1);
        let u = &r["undelivered"][0];
        assert_eq!(u["files"], 1);
        assert_eq!(u["gap"], json!(["2026-12-15"]));
        assert_eq!(u["held"], true);
        assert_eq!(u["skip_at"], "2026-12-27T20:21:00Z");
        // 12-18 .. 12-25 not sent yet: behind, not a hole.
        assert_eq!(r["behind"][0]["days"], 8);
        assert_eq!(r["empty_days"][0]["date"], "2026-12-17");
        assert_eq!(at("2026-12-28T00:00:00Z")["undelivered"][0]["held"], false);
    }

    #[test]
    fn stocks_only_expect_sessions() {
        let sessions = BTreeSet::from([d("2026-12-14"), d("2026-12-15"), d("2026-12-17")]);
        let r = stock_report(
            &nq(),
            &BTreeMap::new(),
            &sessions,
            d("2026-12-14"),
            "2026-12-20T00:00:00Z".parse().unwrap(),
            "normalised",
            "tick",
        );
        assert_eq!(r["missing"].as_array().unwrap().len(), 1);
        assert_eq!(r["empty"][0]["date"], "2026-12-17");
        assert_eq!(
            r["undelivered"],
            json!([{"code": "NQ", "date": "2026-12-14"}])
        );
        assert_eq!(r["behind"], json!([]));
    }
}
