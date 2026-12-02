//! USDA FAS PSD (Production, Supply & Distribution) official bulk ZIP CSV feeds:
//! `psd_oilseeds`, `psd_grains_pulses`, `psd_cotton`, `psd_sugar`, `psd_livestock`.
//!
//! Honest PIT grading: USDA bulk PSD ZIPs contain the latest revised balance-sheet values
//! (tagged `pit_grade = "revised_bulk"`). Running daily/monthly sync automatically preserves
//! every future monthly revision as a distinct `(obs_date, period_key, vintage_hash)` row with
//! exact `first_seen_utc`, building a genuine PIT revision history going forward.
use crate::{compute_observation_hash, ObservationRow, SeriesCatalogEntry};
use anyhow::{anyhow, Context, Result};
use chrono::{Duration, NaiveDate};
use serde_json::json;
use std::collections::BTreeMap;
use std::io::Cursor;
use zip::ZipArchive;

pub const SOURCE_NAME: &str = "usda_psd";

#[derive(Debug, Clone, Copy)]
pub struct UsdaZipSpec {
    pub dataset_key: &'static str,
    pub url: &'static str,
}

pub const USDA_ZIPS: &[UsdaZipSpec] = &[
    UsdaZipSpec {
        dataset_key: "psd_oilseeds",
        url: "https://apps.fas.usda.gov/psdonline/downloads/psd_oilseeds_csv.zip",
    },
    UsdaZipSpec {
        dataset_key: "psd_grains_pulses",
        url: "https://apps.fas.usda.gov/psdonline/downloads/psd_grains_pulses_csv.zip",
    },
    UsdaZipSpec {
        dataset_key: "psd_cotton",
        url: "https://apps.fas.usda.gov/psdonline/downloads/psd_cotton_csv.zip",
    },
    UsdaZipSpec {
        dataset_key: "psd_sugar",
        url: "https://apps.fas.usda.gov/psdonline/downloads/psd_sugar_csv.zip",
    },
    UsdaZipSpec {
        dataset_key: "psd_livestock",
        url: "https://apps.fas.usda.gov/psdonline/downloads/psd_livestock_csv.zip",
    },
];

#[derive(Debug, Clone, Copy)]
struct CommodityFilter {
    code: &'static str,
    tag: &'static str,
    cn_products: &'static [&'static str],
}

const TARGET_COMMODITIES: &[CommodityFilter] = &[
    CommodityFilter {
        code: "2222000",
        tag: "SOYBEAN",
        cn_products: &["A", "B", "M", "Y"],
    },
    CommodityFilter {
        code: "0813100",
        tag: "SOYMEAL",
        cn_products: &["M"],
    },
    CommodityFilter {
        code: "4232000",
        tag: "SOYOIL",
        cn_products: &["Y"],
    },
    CommodityFilter {
        code: "4243000",
        tag: "PALMOIL",
        cn_products: &["P"],
    },
    CommodityFilter {
        code: "2226000",
        tag: "RAPESEED",
        cn_products: &["OI", "RM"],
    },
    CommodityFilter {
        code: "4239100",
        tag: "RAPEOIL",
        cn_products: &["OI"],
    },
    CommodityFilter {
        code: "0813600",
        tag: "RAPEMEAL",
        cn_products: &["RM"],
    },
    CommodityFilter {
        code: "0440000",
        tag: "CORN",
        cn_products: &["C", "CS"],
    },
    CommodityFilter {
        code: "0410000",
        tag: "WHEAT",
        cn_products: &["WH", "PM"],
    },
    CommodityFilter {
        code: "2631000",
        tag: "COTTON",
        cn_products: &["CF", "CY"],
    },
    CommodityFilter {
        code: "0612000",
        tag: "SUGAR",
        cn_products: &["SR"],
    },
    CommodityFilter {
        code: "0113000",
        tag: "SWINE",
        cn_products: &["LH"],
    },
];

/// Major global producers & China demand hubs (ISO/USDA 2-char country codes).
const TARGET_COUNTRIES: &[&str] = &[
    "US", // United States
    "CH", // China
    "BR", // Brazil
    "AR", // Argentina
    "MY", // Malaysia (palm oil)
    "ID", // Indonesia (palm oil)
    "CA", // Canada (rapeseed)
    "IN", // India (cotton, sugar, oilseeds)
    "TH", // Thailand (sugar)
    "AU", // Australia (cotton, wheat, rapeseed)
    "RU", // Russia (wheat)
    "UA", // Ukraine (corn, wheat)
    "E4", // European Union
];

/// Core supply-and-demand balance-sheet attributes (`Attribute_ID` -> canonical tag).
fn map_attribute(attr_id: &str) -> Option<&'static str> {
    match attr_id.trim().trim_start_matches('0') {
        "4" => Some("AREA_HARVESTED"),
        "7" => Some("CRUSH"),
        "20" => Some("BEGINNING_STOCKS"),
        "28" => Some("PRODUCTION"),
        "57" => Some("IMPORTS"),
        "86" => Some("TOTAL_SUPPLY"),
        "88" => Some("EXPORTS"),
        "125" => Some("DOMESTIC_CONSUMPTION"),
        "142" => Some("DOMESTIC_USE"),
        "176" => Some("ENDING_STOCKS"),
        "184" => Some("YIELD"),
        _ => None,
    }
}

fn find_commodity(code: &str) -> Option<CommodityFilter> {
    let trimmed = code.trim();
    TARGET_COMMODITIES
        .iter()
        .copied()
        .find(|c| c.code == trimmed)
}

/// Streams the CSV inside a USDA PSD `.zip` archive, filtering to the curated China-commodity
/// balance-sheet scope (`market_year >= min_market_year`), and returns `(observations, catalog_entries)`.
pub fn parse_usda_zip(
    zip_bytes: &[u8],
    min_market_year: i32,
) -> Result<(Vec<ObservationRow>, Vec<SeriesCatalogEntry>)> {
    let cursor = Cursor::new(zip_bytes);
    let mut archive = ZipArchive::new(cursor).context("open USDA PSD zip archive")?;
    let csv_idx = (0..archive.len())
        .find(|&i| {
            archive
                .by_index(i)
                .map(|f| f.name().to_ascii_lowercase().ends_with(".csv"))
                .unwrap_or(false)
        })
        .ok_or_else(|| anyhow!("USDA PSD zip archive contains no .csv entry"))?;

    let entry = archive.by_index(csv_idx)?;
    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(entry);

    let mut rows = Vec::new();
    let mut catalog: BTreeMap<String, SeriesCatalogEntry> = BTreeMap::new();

    // Expected columns:
    // 0: Commodity_Code, 1: Commodity_Description, 2: Country_Code, 3: Country_Name,
    // 4: Market_Year, 5: Calendar_Year, 6: Month, 7: Attribute_ID, 8: Attribute_Description,
    // 9: Unit_ID, 10: Unit_Description, 11: Value
    for rec in rdr.records() {
        let rec = rec.context("read USDA PSD CSV record")?;
        if rec.len() < 12 {
            continue;
        }
        let comm_code = rec[0].trim();
        let Some(comm) = find_commodity(comm_code) else {
            continue;
        };
        let country_code = rec[2].trim();
        if !TARGET_COUNTRIES.contains(&country_code) {
            continue;
        }
        let Ok(market_year) = rec[4].trim().parse::<i32>() else {
            continue;
        };
        if market_year < min_market_year {
            continue;
        }
        let attr_id = rec[7].trim();
        let Some(attr_tag) = map_attribute(attr_id) else {
            continue;
        };
        let val_str = rec[11].trim();
        let Ok(val) = val_str.parse::<f64>() else {
            continue;
        };
        if !val.is_finite() {
            continue;
        }

        let cal_year = rec[5].trim().parse::<i32>().unwrap_or(market_year);
        let month = rec[6].trim().parse::<u32>().unwrap_or(1).clamp(1, 12);
        let obs_date = NaiveDate::from_ymd_opt(cal_year, month, 1)
            .or_else(|| NaiveDate::from_ymd_opt(market_year, 1, 1))
            .ok_or_else(|| anyhow!("invalid USDA calendar date {cal_year}-{month}"))?;

        let series_id = format!("USDA_{}_{}_{}", comm.tag, country_code, attr_tag);
        let unit = rec[10].trim().to_string();
        let period_key = format!("MY{market_year}");
        let payload = json!({
            "commodity_code": comm_code,
            "commodity": rec[1].trim(),
            "country_code": country_code,
            "country": rec[3].trim(),
            "market_year": market_year,
            "calendar_year": cal_year,
            "month": month,
            "attribute_id": attr_id,
            "attribute": rec[8].trim(),
            "unit_id": rec[9].trim(),
        })
        .to_string();

        let vh = compute_observation_hash(val_str, &unit, None, Some(&payload));
        rows.push(ObservationRow {
            source: SOURCE_NAME.to_string(),
            series_id: series_id.clone(),
            obs_date,
            period_key,
            value: val,
            value_text: val_str.to_string(),
            unit: unit.clone(),
            pit_grade: "revised_bulk".to_string(),
            release_utc: None,
            // WASDE is released ~10th-12th of each month; +15d is conservative, and pit_grade marks bulk revision status.
            effective_cn_day: obs_date + Duration::days(15),
            payload_json: Some(payload),
            vintage_hash: vh,
        });

        catalog
            .entry(series_id.clone())
            .or_insert_with(|| SeriesCatalogEntry {
                source: SOURCE_NAME.to_string(),
                series_id,
                metric_kind: "usda_balance".to_string(),
                description: format!(
                    "USDA PSD {} - {} - {}",
                    rec[1].trim(),
                    rec[3].trim(),
                    rec[8].trim()
                ),
                unit,
                frequency: "monthly_my".to_string(),
                mapped_cn_products: comm.cn_products.iter().map(|s| (*s).to_string()).collect(),
                pit_grade: "revised_bulk".to_string(),
                pit_rule: "Bulk PSD reflects latest revised balance sheet; monthly snapshots accumulate true first_seen_utc vintages going forward".to_string(),
            });
    }

    Ok((rows, catalog.into_values().collect()))
}
