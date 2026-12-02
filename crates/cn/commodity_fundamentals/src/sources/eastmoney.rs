//! Eastmoney `RPT_FUTU_STOCKDATA`: daily registered warrants across all 5 Chinese
//! commodity futures exchanges (`XSGE`, `XSIE`, `XDCE`, `XZCE`, `XGFE`).
//!
//! Direct domestic API (fetched with `no_proxy`). Retains ~66 rolling trading days upstream,
//! so scheduled daily sync accumulates a permanent strict-PIT warrant archive in PostgreSQL.
use crate::{compute_warrant_hash, SeriesCatalogEntry, WarrantRow};
use anyhow::{anyhow, ensure, Context, Result};
use chrono::{Duration, NaiveDate};
use serde::Deserialize;
use std::time::Duration as StdDuration;

use super::HttpClients;

pub const SOURCE_NAME: &str = "eastmoney_warrant";
pub const BASE_URL: &str = "https://datacenter-web.eastmoney.com/api/data/v1/get";

#[derive(Debug, Deserialize)]
struct ApiResponse {
    success: bool,
    message: Option<String>,
    result: Option<ApiResult>,
}

#[derive(Debug, Deserialize)]
struct ApiResult {
    pages: usize,
    #[serde(default)]
    data: Vec<RawWarrantItem>,
}

#[derive(Debug, Deserialize, serde::Serialize)]
struct RawWarrantItem {
    #[serde(rename = "SECURITY_CODE")]
    security_code: Option<String>,
    #[serde(rename = "CLEANED_SECURITY_CODE")]
    cleaned_security_code: Option<String>,
    #[serde(rename = "TRADE_DATE")]
    trade_date: Option<String>,
    #[serde(rename = "ON_WARRANT_NUM")]
    on_warrant_num: Option<serde_json::Value>,
    #[serde(rename = "ADDCHANGE")]
    addchange: Option<serde_json::Value>,
    #[serde(rename = "UNIT")]
    unit: Option<String>,
    #[serde(rename = "TRADE_MARKET_CODE")]
    trade_market_code: Option<String>,
}

/// Verified mapping from Eastmoney `TRADE_MARKET_CODE` to canonical exchange code.
pub fn map_exchange_code(market_code: &str) -> Option<&'static str> {
    match market_code.trim() {
        "069001005" => Some("XSGE"), // SHFE
        "069001007" => Some("XDCE"), // DCE
        "069001008" => Some("XZCE"), // CZCE
        "069001016" => Some("XSIE"), // INE
        "069001021" => Some("XGFE"), // GFEX
        _ => None,
    }
}

pub fn catalog_entries() -> Vec<SeriesCatalogEntry> {
    vec![SeriesCatalogEntry {
        source: SOURCE_NAME.to_string(),
        series_id: "CN_EXCHANGE_WARRANT_DAILY".to_string(),
        metric_kind: "warrant".to_string(),
        description: "Domestic 5-exchange daily registered futures warrants (Eastmoney RPT_FUTU_STOCKDATA, stored in cn_warrant_daily)".to_string(),
        unit: "exchange_native".to_string(),
        frequency: "daily".to_string(),
        mapped_cn_products: vec!["ALL_CN_COMMODITIES".to_string()],
        pit_grade: "strict_pit".to_string(),
        pit_rule: "Published 15:00-17:00 CST after close; effective_cn_day = trade_date + 1 calendar day".to_string(),
    }]
}

fn json_num_to_f64_and_text(v: &serde_json::Value) -> Option<(f64, String)> {
    match v {
        serde_json::Value::Number(n) => n
            .as_f64()
            .filter(|x| x.is_finite())
            .map(|x| (x, n.to_string())),
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            trimmed
                .parse::<f64>()
                .ok()
                .filter(|x| x.is_finite())
                .map(|x| (x, trimmed.to_string()))
        }
        _ => None,
    }
}

/// Parse one Eastmoney JSON page payload into normalized `WarrantRow`s and total page count.
pub fn parse_page_json(bytes: &[u8]) -> Result<(usize, Vec<WarrantRow>)> {
    let parsed: ApiResponse =
        serde_json::from_slice(bytes).context("parse Eastmoney RPT_FUTU_STOCKDATA JSON")?;
    ensure!(
        parsed.success,
        "Eastmoney API returned success=false: {:?}",
        parsed.message
    );
    let result = parsed
        .result
        .ok_or_else(|| anyhow!("Eastmoney API returned null result"))?;
    let mut rows = Vec::with_capacity(result.data.len());
    for item in result.data {
        let Some(mkt_code) = item.trade_market_code.as_deref() else {
            continue;
        };
        let Some(exchange) = map_exchange_code(mkt_code) else {
            continue;
        };
        let raw_code = item
            .security_code
            .as_deref()
            .or(item.cleaned_security_code.as_deref())
            .unwrap_or("")
            .trim();
        if raw_code.is_empty() {
            continue;
        }
        let product = raw_code.to_ascii_uppercase();
        let Some(td_raw) = item.trade_date.as_deref() else {
            continue;
        };
        let td_prefix = td_raw.split_whitespace().next().unwrap_or(td_raw).trim();
        let Ok(trade_date) = NaiveDate::parse_from_str(td_prefix, "%Y-%m-%d") else {
            continue;
        };
        let Some((qty, qty_text)) = item
            .on_warrant_num
            .as_ref()
            .and_then(json_num_to_f64_and_text)
        else {
            continue;
        };
        let (daily_change, daily_change_text) =
            match item.addchange.as_ref().and_then(json_num_to_f64_and_text) {
                Some((c, ct)) => (Some(c), Some(ct)),
                None => (None, None),
            };
        let unit = item.unit.unwrap_or_default().trim().to_string();
        let record_hash = compute_warrant_hash(
            &qty_text,
            daily_change_text.as_deref(),
            &unit,
            raw_code,
            Some(mkt_code),
        );
        rows.push(WarrantRow {
            exchange: exchange.to_string(),
            product,
            raw_security_code: raw_code.to_string(),
            trade_date,
            source: SOURCE_NAME.to_string(),
            warrant_qty: qty,
            warrant_qty_text: qty_text,
            daily_change,
            daily_change_text,
            unit,
            market_code: Some(mkt_code.to_string()),
            effective_cn_day: trade_date + Duration::days(1),
            record_hash,
        });
    }
    Ok((result.pages, rows))
}

/// Fetches all pages from Eastmoney `RPT_FUTU_STOCKDATA` (pageSize=500, direct no-proxy).
/// Returns `(combined_raw_json_bytes, rows, first_page_url)`.
pub async fn fetch_all(clients: &HttpClients) -> Result<(Vec<u8>, Vec<WarrantRow>, String)> {
    let page_size = 500usize;
    let first_url = format!(
        "{BASE_URL}?reportName=RPT_FUTU_STOCKDATA&columns=ALL&pageNumber=1&pageSize={page_size}&sortColumns=TRADE_DATE&sortTypes=-1"
    );
    let first = clients
        .get_bytes(true, &first_url)
        .await
        .context("fetch Eastmoney warrants page 1")?;
    let (total_pages, mut all_rows) = parse_page_json(&first.bytes)?;
    ensure!(
        total_pages <= 100,
        "Eastmoney returned unexpected page count {total_pages} (expected <= 100 at pageSize=500)"
    );

    let mut page_snapshots: Vec<serde_json::Value> = Vec::with_capacity(total_pages);
    page_snapshots.push(serde_json::from_slice(&first.bytes)?);

    for page in 2..=total_pages {
        tokio::time::sleep(StdDuration::from_millis(120)).await;
        let url = format!(
            "{BASE_URL}?reportName=RPT_FUTU_STOCKDATA&columns=ALL&pageNumber={page}&pageSize={page_size}&sortColumns=TRADE_DATE&sortTypes=-1"
        );
        let resp = clients
            .get_bytes(true, &url)
            .await
            .with_context(|| format!("fetch Eastmoney warrants page {page}/{total_pages}"))?;
        let (_pages, mut rows) = parse_page_json(&resp.bytes)?;
        all_rows.append(&mut rows);
        page_snapshots.push(serde_json::from_slice(&resp.bytes)?);
    }

    let raw_bundle = serde_json::to_vec(&page_snapshots)?;
    Ok((raw_bundle, all_rows, first_url))
}
