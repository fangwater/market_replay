//! FRED (Federal Reserve Bank of St. Louis) official daily CSV feeds.
//!
//! Strict PIT rule: US observation date `obs_date` -> `effective_cn_day = obs_date + 2 calendar days`
//! (conservative US close + FRED publication lag before China 14:59 close).
use crate::{compute_observation_hash, ObservationRow, SeriesCatalogEntry};
use anyhow::{Context, Result};
use chrono::{Duration, NaiveDate};

pub const SOURCE_NAME: &str = "fred";

#[derive(Debug, Clone, Copy)]
pub struct FredSeriesSpec {
    pub id: &'static str,
    pub description: &'static str,
    pub unit: &'static str,
    pub cn_products: &'static [&'static str],
}

pub const FRED_SERIES: &[FredSeriesSpec] = &[
    FredSeriesSpec {
        id: "DFII10",
        description: "US 10-Year TIPS Real Yield",
        unit: "percent",
        cn_products: &["AU", "AG", "CU"],
    },
    FredSeriesSpec {
        id: "DGS10",
        description: "US 10-Year Nominal Treasury Yield",
        unit: "percent",
        cn_products: &["AU", "AG", "CU"],
    },
    FredSeriesSpec {
        id: "T10YIE",
        description: "US 10-Year Breakeven Inflation Rate",
        unit: "percent",
        cn_products: &["AU", "AG", "CU", "SC"],
    },
    FredSeriesSpec {
        id: "DTWEXBGS",
        description: "Nominal Broad U.S. Dollar Index",
        unit: "index",
        cn_products: &["AU", "AG", "CU", "SC"],
    },
    FredSeriesSpec {
        id: "DEXCHUS",
        description: "China / U.S. Foreign Exchange Rate (CNY per USD)",
        unit: "CNY/USD",
        cn_products: &["AU", "AG", "CU", "SC", "M", "Y", "P", "I"],
    },
    FredSeriesSpec {
        id: "DCOILWTICO",
        description: "WTI Crude Oil Spot Price",
        unit: "USD/bbl",
        cn_products: &["SC", "FU", "LU", "BU", "TA", "EG", "MA", "PP", "L"],
    },
    FredSeriesSpec {
        id: "DCOILBRENTEU",
        description: "Brent Crude Oil Spot Price",
        unit: "USD/bbl",
        cn_products: &["SC", "FU", "LU", "BU", "TA", "EG", "MA", "PP", "L"],
    },
    FredSeriesSpec {
        id: "BAMLH0A0HYM2",
        description: "ICE BofA US High Yield Index Option-Adjusted Spread",
        unit: "percent",
        cn_products: &["CU", "SC", "RB", "I"],
    },
    FredSeriesSpec {
        id: "VIXCLS",
        description: "CBOE Volatility Index (VIX)",
        unit: "index",
        cn_products: &["AU", "AG", "CU", "SC"],
    },
];

pub fn csv_url(series_id: &str, cosd: &str) -> String {
    format!("https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}&cosd={cosd}")
}

pub fn official_api_url(series_id: &str, cosd: &str, api_key: &str) -> String {
    format!(
        "https://api.stlouisfed.org/fred/series/observations?series_id={series_id}&observation_start={cosd}&api_key={api_key}&file_type=json"
    )
}

#[derive(serde::Deserialize)]
struct FredApiResp {
    observations: Vec<FredApiObs>,
}

#[derive(serde::Deserialize)]
struct FredApiObs {
    date: String,
    value: String,
}

/// Parses FRED official REST API JSON (`/fred/series/observations?file_type=json`).
pub fn parse_fred_api_json(
    spec: FredSeriesSpec,
    bytes: &[u8],
    min_date: NaiveDate,
) -> Result<Vec<ObservationRow>> {
    let parsed: FredApiResp = serde_json::from_slice(bytes)
        .with_context(|| format!("parse FRED API JSON for {}", spec.id))?;
    let mut out = Vec::new();
    for item in parsed.observations {
        let v_str = item.value.trim();
        if v_str.is_empty() || v_str == "." {
            continue;
        }
        let Ok(obs_date) = NaiveDate::parse_from_str(item.date.trim(), "%Y-%m-%d") else {
            continue;
        };
        if obs_date < min_date {
            continue;
        }
        let Ok(val) = v_str.parse::<f64>() else {
            continue;
        };
        if !val.is_finite() {
            continue;
        }
        let vh = compute_observation_hash(v_str, spec.unit, None, None);
        out.push(ObservationRow {
            source: SOURCE_NAME.to_string(),
            series_id: spec.id.to_string(),
            obs_date,
            period_key: String::new(),
            value: val,
            value_text: v_str.to_string(),
            unit: spec.unit.to_string(),
            pit_grade: "strict_pit".to_string(),
            release_utc: None,
            effective_cn_day: obs_date + Duration::days(2),
            payload_json: None,
            vintage_hash: vh,
        });
    }
    Ok(out)
}

pub fn catalog_entries() -> Vec<SeriesCatalogEntry> {
    FRED_SERIES
        .iter()
        .map(|s| SeriesCatalogEntry {
            source: SOURCE_NAME.to_string(),
            series_id: s.id.to_string(),
            metric_kind: "macro".to_string(),
            description: s.description.to_string(),
            unit: s.unit.to_string(),
            frequency: "daily".to_string(),
            mapped_cn_products: s.cn_products.iter().map(|p| (*p).to_string()).collect(),
            pit_grade: "strict_pit".to_string(),
            pit_rule: "effective_cn_day = obs_date + 2 calendar days".to_string(),
        })
        .collect()
}

/// Parses a FRED `fredgraph.csv` payload (`observation_date,<SERIES_ID>`), skipping `.` missing values.
pub fn parse_fred_csv(
    spec: FredSeriesSpec,
    bytes: &[u8],
    min_date: NaiveDate,
) -> Result<Vec<ObservationRow>> {
    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_reader(bytes);
    let mut out = Vec::new();
    for rec in rdr.records() {
        let rec = rec.with_context(|| format!("read FRED CSV record for {}", spec.id))?;
        if rec.len() < 2 {
            continue;
        }
        let d_str = rec[0].trim();
        let v_str = rec[1].trim();
        if v_str.is_empty() || v_str == "." {
            continue;
        }
        let Ok(obs_date) = NaiveDate::parse_from_str(d_str, "%Y-%m-%d") else {
            continue;
        };
        if obs_date < min_date {
            continue;
        }
        let Ok(val) = v_str.parse::<f64>() else {
            continue;
        };
        if !val.is_finite() {
            continue;
        }
        let vh = compute_observation_hash(v_str, spec.unit, None, None);
        out.push(ObservationRow {
            source: SOURCE_NAME.to_string(),
            series_id: spec.id.to_string(),
            obs_date,
            period_key: String::new(),
            value: val,
            value_text: v_str.to_string(),
            unit: spec.unit.to_string(),
            pit_grade: "strict_pit".to_string(),
            release_utc: None,
            effective_cn_day: obs_date + Duration::days(2),
            payload_json: None,
            vintage_hash: vh,
        });
    }
    Ok(out)
}
