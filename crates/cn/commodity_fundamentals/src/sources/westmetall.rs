//! Westmetall LME 6 base metals daily official Cash-Settlement, 3-month, Cash-3M spread,
//! and LME warehouse stock (tonnes): Copper, Aluminium, Zinc, Nickel, Lead, Tin.
//!
//! Endpoint: `https://www.westmetall.com/en/markdaten.php?action=table&field=LME_<Metal>_cash&year=<YYYY>`
//! Strict PIT: LME warehouse stock is published at 09:00 London and official ring prices at ~12:30 London
//! (~19:30-20:30 Asia/Shanghai); mapped to `effective_cn_day = obs_date + 1 calendar day`.
use crate::{compute_observation_hash, ObservationRow, SeriesCatalogEntry};
use anyhow::{anyhow, Result};
use chrono::{Duration, NaiveDate};
use regex::Regex;
use std::sync::OnceLock;

pub const SOURCE_NAME: &str = "westmetall_lme";

#[derive(Debug, Clone, Copy)]
pub struct LmeMetalSpec {
    pub code: &'static str,
    pub field: &'static str,
    pub name: &'static str,
    pub cn_products: &'static [&'static str],
}

pub const LME_METALS: &[LmeMetalSpec] = &[
    LmeMetalSpec {
        code: "CU",
        field: "LME_Cu_cash",
        name: "Copper",
        cn_products: &["CU", "BC"],
    },
    LmeMetalSpec {
        code: "AL",
        field: "LME_Al_cash",
        name: "Aluminium",
        cn_products: &["AL", "AO", "AD"],
    },
    LmeMetalSpec {
        code: "ZN",
        field: "LME_Zn_cash",
        name: "Zinc",
        cn_products: &["ZN"],
    },
    LmeMetalSpec {
        code: "NI",
        field: "LME_Ni_cash",
        name: "Nickel",
        cn_products: &["NI", "SS"],
    },
    LmeMetalSpec {
        code: "PB",
        field: "LME_Pb_cash",
        name: "Lead",
        cn_products: &["PB"],
    },
    LmeMetalSpec {
        code: "SN",
        field: "LME_Sn_cash",
        name: "Tin",
        cn_products: &["SN"],
    },
];

pub fn table_url(field: &str, year: i32) -> String {
    format!("https://www.westmetall.com/en/markdaten.php?action=table&field={field}&year={year}")
}

pub fn catalog_entries() -> Vec<SeriesCatalogEntry> {
    let mut out = Vec::with_capacity(LME_METALS.len() * 4);
    for m in LME_METALS {
        let prods: Vec<String> = m.cn_products.iter().map(|s| (*s).to_string()).collect();
        let pit_rule = "LME stock (09:00 London) & ring settle (~12:30 London); effective_cn_day = obs_date + 1 calendar day".to_string();
        out.push(SeriesCatalogEntry {
            source: SOURCE_NAME.to_string(),
            series_id: format!("LME_{}_CASH", m.code),
            metric_kind: "lme_cash".to_string(),
            description: format!("LME {} Cash-Settlement Price (Westmetall)", m.name),
            unit: "USD/t".to_string(),
            frequency: "daily".to_string(),
            mapped_cn_products: prods.clone(),
            pit_grade: "strict_pit".to_string(),
            pit_rule: pit_rule.clone(),
        });
        out.push(SeriesCatalogEntry {
            source: SOURCE_NAME.to_string(),
            series_id: format!("LME_{}_3M", m.code),
            metric_kind: "lme_3m".to_string(),
            description: format!("LME {} 3-Month Official Price (Westmetall)", m.name),
            unit: "USD/t".to_string(),
            frequency: "daily".to_string(),
            mapped_cn_products: prods.clone(),
            pit_grade: "strict_pit".to_string(),
            pit_rule: pit_rule.clone(),
        });
        out.push(SeriesCatalogEntry {
            source: SOURCE_NAME.to_string(),
            series_id: format!("LME_{}_STOCK", m.code),
            metric_kind: "lme_stock".to_string(),
            description: format!("LME {} Official Warehouse Stock (Westmetall)", m.name),
            unit: "tonnes".to_string(),
            frequency: "daily".to_string(),
            mapped_cn_products: prods.clone(),
            pit_grade: "strict_pit".to_string(),
            pit_rule: pit_rule.clone(),
        });
        out.push(SeriesCatalogEntry {
            source: SOURCE_NAME.to_string(),
            series_id: format!("LME_{}_CASH_3M_SPREAD", m.code),
            metric_kind: "lme_cash_3m_spread".to_string(),
            description: format!(
                "LME {} Cash minus 3-Month Spread (backwardation > 0)",
                m.name
            ),
            unit: "USD/t".to_string(),
            frequency: "daily".to_string(),
            mapped_cn_products: prods,
            pit_grade: "strict_pit".to_string(),
            pit_rule,
        });
    }
    out
}

fn parse_westmetall_date(raw: &str) -> Option<NaiveDate> {
    // Example: "01. December 2026"
    let s = raw.trim();
    NaiveDate::parse_from_str(s, "%d. %B %Y")
        .or_else(|_| NaiveDate::parse_from_str(s, "%d.%B %Y"))
        .ok()
}

fn parse_westmetall_number(raw: &str) -> Option<(f64, String)> {
    let cleaned = raw.trim().replace([',', '\u{a0}', ' '], "");
    if cleaned.is_empty() || cleaned == "-" || cleaned == "—" || cleaned == "n/a" {
        return None;
    }
    let val = cleaned.parse::<f64>().ok()?;
    if !val.is_finite() {
        return None;
    }
    Some((val, cleaned))
}

fn td_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?is)<td[^>]*>(.*?)</td>").expect("valid td regex"))
}

fn tag_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?is)<[^>]+>").expect("valid tag regex"))
}

/// Parses one Westmetall HTML table page into `ObservationRow`s for `CASH`, `3M`, `STOCK`, and `CASH_3M_SPREAD`.
pub fn parse_html_table(metal: LmeMetalSpec, html: &str) -> Result<Vec<ObservationRow>> {
    let mut rows = Vec::new();
    let td_re = td_regex();
    let tag_re = tag_regex();

    // Westmetall rows may omit closing `</tr>`, so split on `<tr` boundaries.
    for segment in html.split("<tr") {
        let cells: Vec<String> = td_re
            .captures_iter(segment)
            .map(|c| {
                let inner = c.get(1).map(|m| m.as_str()).unwrap_or("");
                tag_re.replace_all(inner, "").trim().to_string()
            })
            .collect();
        if cells.len() < 4 {
            continue;
        }
        let Some(obs_date) = parse_westmetall_date(&cells[0]) else {
            continue;
        };
        let eff_day = obs_date + Duration::days(1);

        let cash = parse_westmetall_number(&cells[1]);
        let m3 = parse_westmetall_number(&cells[2]);
        let stock = parse_westmetall_number(&cells[3]);

        if let Some((val, txt)) = &cash {
            let sid = format!("LME_{}_CASH", metal.code);
            let vh = compute_observation_hash(txt, "USD/t", None, None);
            rows.push(ObservationRow {
                source: SOURCE_NAME.to_string(),
                series_id: sid,
                obs_date,
                period_key: String::new(),
                value: *val,
                value_text: txt.clone(),
                unit: "USD/t".to_string(),
                pit_grade: "strict_pit".to_string(),
                release_utc: None,
                effective_cn_day: eff_day,
                payload_json: None,
                vintage_hash: vh,
            });
        }
        if let Some((val, txt)) = &m3 {
            let sid = format!("LME_{}_3M", metal.code);
            let vh = compute_observation_hash(txt, "USD/t", None, None);
            rows.push(ObservationRow {
                source: SOURCE_NAME.to_string(),
                series_id: sid,
                obs_date,
                period_key: String::new(),
                value: *val,
                value_text: txt.clone(),
                unit: "USD/t".to_string(),
                pit_grade: "strict_pit".to_string(),
                release_utc: None,
                effective_cn_day: eff_day,
                payload_json: None,
                vintage_hash: vh,
            });
        }
        if let Some((val, txt)) = &stock {
            let sid = format!("LME_{}_STOCK", metal.code);
            let vh = compute_observation_hash(txt, "tonnes", None, None);
            rows.push(ObservationRow {
                source: SOURCE_NAME.to_string(),
                series_id: sid,
                obs_date,
                period_key: String::new(),
                value: *val,
                value_text: txt.clone(),
                unit: "tonnes".to_string(),
                pit_grade: "strict_pit".to_string(),
                release_utc: None,
                effective_cn_day: eff_day,
                payload_json: None,
                vintage_hash: vh,
            });
        }
        if let (Some((c_val, _)), Some((m3_val, _))) = (&cash, &m3) {
            let spread = ((c_val - m3_val) * 100.0).round() / 100.0;
            let spread_txt = format!("{spread:.2}");
            let sid = format!("LME_{}_CASH_3M_SPREAD", metal.code);
            let vh = compute_observation_hash(&spread_txt, "USD/t", None, None);
            rows.push(ObservationRow {
                source: SOURCE_NAME.to_string(),
                series_id: sid,
                obs_date,
                period_key: String::new(),
                value: spread,
                value_text: spread_txt,
                unit: "USD/t".to_string(),
                pit_grade: "strict_pit".to_string(),
                release_utc: None,
                effective_cn_day: eff_day,
                payload_json: None,
                vintage_hash: vh,
            });
        }
    }

    if rows.is_empty() && html.contains("<!DOCTYPE") {
        // Distinguish an empty future year from a broken error page: require table marker.
        if !html.contains("LME ") {
            return Err(anyhow!(
                "Westmetall response for {} did not contain an LME table",
                metal.field
            ));
        }
    }
    Ok(rows)
}
