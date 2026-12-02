//! EIA (U.S. Energy Information Administration) Weekly Petroleum Status Report `.xls` feeds.
//!
//! Parsed in pure Rust via `crate::biff8::parse_eia_xls` (zero external Excel crate needed).
//! Strict PIT rule: week-ending Friday `obs_date` is officially released the following Wednesday
//! at 10:30 `America/New_York` (= Wed 22:30/23:30 Asia/Shanghai, after Wed 14:59 close & 20:55 open),
//! so `effective_cn_day = obs_date + 6 calendar days` (Thursday).
use crate::{biff8, compute_observation_hash, ObservationRow, SeriesCatalogEntry};
use anyhow::Result;
use chrono::{DateTime, Duration, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use chrono_tz::America;

pub const SOURCE_NAME: &str = "eia_petroleum";

#[derive(Debug, Clone, Copy)]
pub struct EiaSeriesSpec {
    pub id: &'static str,
    pub metric_kind: &'static str,
    pub description: &'static str,
    pub unit: &'static str,
    pub cn_products: &'static [&'static str],
}

pub const EIA_SERIES: &[EiaSeriesSpec] = &[
    EiaSeriesSpec {
        id: "WCESTUS1",
        metric_kind: "eia_inventory",
        description: "Weekly U.S. Ending Stocks excluding SPR of Crude Oil",
        unit: "kbbl",
        cn_products: &["SC", "FU", "LU", "BU", "TA", "EG", "MA", "PP", "L", "PG"],
    },
    EiaSeriesSpec {
        id: "W_EPC0_SAX_YCUOK_MBBL",
        metric_kind: "eia_inventory",
        description: "Weekly Cushing, OK Ending Stocks excluding SPR of Crude Oil",
        unit: "kbbl",
        cn_products: &["SC", "FU", "LU", "BU"],
    },
    EiaSeriesSpec {
        id: "WCSSTUS1",
        metric_kind: "eia_inventory",
        description: "Weekly U.S. Ending Stocks of Crude Oil in SPR",
        unit: "kbbl",
        cn_products: &["SC", "FU", "LU"],
    },
    EiaSeriesSpec {
        id: "WGTSTUS1",
        metric_kind: "eia_inventory",
        description: "Weekly U.S. Ending Stocks of Total Gasoline",
        unit: "kbbl",
        cn_products: &["SC", "FU", "LU", "BU", "EB", "BZ"],
    },
    EiaSeriesSpec {
        id: "WDISTUS1",
        metric_kind: "eia_inventory",
        description: "Weekly U.S. Ending Stocks of Distillate Fuel Oil",
        unit: "kbbl",
        cn_products: &["SC", "FU", "LU", "BU"],
    },
    EiaSeriesSpec {
        id: "WPULEUS3",
        metric_kind: "eia_refinery_util",
        description: "Weekly U.S. Percent Utilization of Refinery Operable Capacity",
        unit: "percent",
        cn_products: &["SC", "FU", "LU", "BU", "TA", "PP", "L"],
    },
    EiaSeriesSpec {
        id: "WCRFPUS2",
        metric_kind: "eia_production",
        description: "Weekly U.S. Field Production of Crude Oil",
        unit: "kbbl/d",
        cn_products: &["SC", "FU", "LU", "BU"],
    },
];

pub fn xls_url(series_id: &str) -> String {
    format!("https://www.eia.gov/dnav/pet/hist_xls/{series_id}w.xls")
}

pub fn catalog_entries() -> Vec<SeriesCatalogEntry> {
    EIA_SERIES
        .iter()
        .map(|s| SeriesCatalogEntry {
            source: SOURCE_NAME.to_string(),
            series_id: s.id.to_string(),
            metric_kind: s.metric_kind.to_string(),
            description: s.description.to_string(),
            unit: s.unit.to_string(),
            frequency: "weekly".to_string(),
            mapped_cn_products: s.cn_products.iter().map(|p| (*p).to_string()).collect(),
            pit_grade: "strict_pit".to_string(),
            pit_rule: "Week-ending Friday released Wed 10:30 America/New_York; effective_cn_day = obs_date + 6 calendar days".to_string(),
        })
        .collect()
}

/// Computes the scheduled EIA release instant: Wednesday 10:30 `America/New_York` (`obs_date + 5 days`).
pub fn scheduled_release_utc(friday_obs_date: NaiveDate) -> Option<DateTime<Utc>> {
    let wed = friday_obs_date + Duration::days(5);
    let local = NaiveDateTime::new(wed, NaiveTime::from_hms_opt(10, 30, 0)?);
    match America::New_York.from_local_datetime(&local) {
        LocalResult::Single(t) => Some(t.with_timezone(&Utc)),
        LocalResult::Ambiguous(early, _) => Some(early.with_timezone(&Utc)),
        LocalResult::None => None,
    }
}

fn format_eia_value(v: f64) -> String {
    if (v - v.round()).abs() < 1e-9 {
        format!("{:.0}", v.round())
    } else {
        let s = format!("{v:.6}");
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    }
}

pub fn parse_eia_series(
    spec: EiaSeriesSpec,
    xls_bytes: &[u8],
    min_date: NaiveDate,
) -> Result<Vec<ObservationRow>> {
    let pts = biff8::parse_eia_xls(xls_bytes)?;
    let mut out = Vec::new();
    for pt in pts {
        if pt.obs_date < min_date {
            continue;
        }
        let val_text = format_eia_value(pt.value);
        let release_utc = scheduled_release_utc(pt.obs_date);
        let vh = compute_observation_hash(&val_text, spec.unit, release_utc, None);
        out.push(ObservationRow {
            source: SOURCE_NAME.to_string(),
            series_id: spec.id.to_string(),
            obs_date: pt.obs_date,
            period_key: String::new(),
            value: pt.value,
            value_text: val_text,
            unit: spec.unit.to_string(),
            pit_grade: "strict_pit".to_string(),
            release_utc,
            effective_cn_day: pt.obs_date + Duration::days(6),
            payload_json: None,
            vintage_hash: vh,
        });
    }
    Ok(out)
}
