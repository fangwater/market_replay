//! Strictly causal forward-additive HFQ roll offset computation.
//!
//! For each product, walks `cme_roll.roll_daily` in chronological order using the single
//! canonical overlay rule (`long_contract` / `long_ric` / `long_action`).
//! On every roll `from_contract -> to_contract` effective on trading day `E`, finds the most
//! recent strictly-prior trading day `ref_day < E` where both contracts have a valid finite
//! closing price in our delivered `baseline_data_1min` Parquet files, and accumulates:
//!
//! ```text
//! gap_delta_e9 = round(close_old(ref_day) * 1e9) - round(close_new(ref_day) * 1e9)
//! segment_id  += 1
//! offset_e9   += gap_delta_e9
//! ```
//!
//! Past days' `offset_e9` never change when future rolls occur (100% causal).

use anyhow::{Context, Result};
use arrow_array::{Array, Float64Array, Int64Array, StringArray};
use chrono::NaiveDate;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use std::collections::{btree_map::Entry, BTreeMap, HashMap};
use std::fs::File;
use std::path::Path;

pub const PRICE_SCALE: f64 = 1_000_000_000.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollDayInput {
    pub trading_day: NaiveDate,
    pub contract: Option<String>,
    pub ric: Option<String>,
    pub action: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HfqOffsetRow {
    pub trading_day: NaiveDate,
    pub contract: Option<String>,
    pub ric: Option<String>,
    pub segment_id: i64,
    pub offset_e9: i64,
    pub roll_event: Option<String>,
    pub ref_day: Option<NaiveDate>,
    pub ref_price_old_e9: Option<i64>,
    pub ref_price_new_e9: Option<i64>,
    pub gap_delta_e9: Option<i64>,
    pub ref_source: Option<String>,
}

/// Per-day closing prices keyed by `trading_day -> (contract_ym -> close_price)`.
pub type DailyCloses = BTreeMap<NaiveDate, HashMap<String, f64>>;

fn price_to_e9(p: f64) -> Option<i64> {
    if !p.is_finite() {
        return None;
    }
    let scaled = (p * PRICE_SCALE).round();
    if scaled >= i64::MIN as f64 && scaled <= i64::MAX as f64 {
        Some(scaled as i64)
    } else {
        None
    }
}

/// Extract `YYYY-MM` contract month from a `contract_id` like `"CME:ES:2024-03"`.
pub fn contract_ym_from_id(contract_id: &str) -> Option<&str> {
    let ym = contract_id.rsplit(':').next()?;
    if ym.len() == 7 && ym.as_bytes()[4] == b'-' {
        Some(ym)
    } else {
        None
    }
}

/// Read the last non-null finite `close` per `contract_ym` from one `baseline_data_1min` Parquet file.
pub fn read_baseline_day_closes(path: &Path) -> Result<HashMap<String, f64>> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .with_context(|| format!("parquet metadata {}", path.display()))?;
    let schema = builder.schema().clone();
    let cid_idx = schema
        .index_of("contract_id")
        .context("missing contract_id column")?;
    let ts_idx = schema.index_of("ts").context("missing ts column")?;
    let close_idx = schema.index_of("close").context("missing close column")?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), [cid_idx, ts_idx, close_idx]);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(65_536)
        .build()?;

    let mut latest: HashMap<String, (i64, f64)> = HashMap::new();
    for batch in reader {
        let batch = batch?;
        let cid_col = batch
            .column_by_name("contract_id")
            .context("projected contract_id")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("contract_id not Utf8")?;
        let ts_col = batch
            .column_by_name("ts")
            .context("projected ts")?
            .as_any()
            .downcast_ref::<Int64Array>()
            .context("ts not Int64")?;
        let close_col = batch
            .column_by_name("close")
            .context("projected close")?
            .as_any()
            .downcast_ref::<Float64Array>()
            .context("close not Float64")?;

        for i in 0..batch.num_rows() {
            if cid_col.is_null(i) || ts_col.is_null(i) || close_col.is_null(i) {
                continue;
            }
            let close = close_col.value(i);
            if !close.is_finite() {
                continue;
            }
            let ts = ts_col.value(i);
            let cid = cid_col.value(i);
            let Some(ym) = contract_ym_from_id(cid) else {
                continue;
            };
            match latest.get_mut(ym) {
                Some((prev_ts, prev_close)) => {
                    if ts >= *prev_ts {
                        *prev_ts = ts;
                        *prev_close = close;
                    }
                }
                None => {
                    latest.insert(ym.to_string(), (ts, close));
                }
            }
        }
    }
    Ok(latest.into_iter().map(|(k, (_, c))| (k, c)).collect())
}

/// Load the daily closes `compute_causal_offsets` looks at for one product from
/// `{baseline_root}/{EXCHANGE}/{PRODUCT}/{YYYYMMDD}.parquet`: for every contract switch, the files before the
/// effective day, newest first, until one holds both contracts (or the lookback is exhausted).
pub fn load_product_baseline_closes(
    baseline_root: &Path,
    exchange_upper: &str,
    product: &str,
    days: &[RollDayInput],
    max_lookback_days: i64,
) -> Result<DailyCloses> {
    let dir = baseline_root.join(exchange_upper).join(product);
    let mut closes = BTreeMap::new();
    if !dir.is_dir() {
        return Ok(closes);
    }
    let mut entries: Vec<(NaiveDate, std::path::PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(&dir).with_context(|| format!("read_dir {}", dir.display()))? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("parquet") {
            continue;
        }
        let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if let Ok(day) = NaiveDate::parse_from_str(stem, "%Y%m%d") {
            entries.push((day, path));
        }
    }
    let files: BTreeMap<NaiveDate, std::path::PathBuf> = entries.into_iter().collect();
    let mut held: Option<&str> = None;
    for row in days {
        let Some(to) = row.contract.as_deref() else {
            continue;
        };
        if let Some(from) = held.filter(|from| *from != to) {
            for (&day, path) in files.range(..row.trading_day).rev() {
                if (row.trading_day - day).num_days() > max_lookback_days {
                    break;
                }
                let map = match closes.entry(day) {
                    Entry::Occupied(e) => e.into_mut(),
                    Entry::Vacant(e) => e.insert(read_baseline_day_closes(path)?),
                };
                if map.contains_key(from) && map.contains_key(to) {
                    break;
                }
            }
        }
        held = Some(to);
    }
    Ok(closes)
}

/// Find a strictly prior (`< effective_day`) reference pair `(ref_day, old_close, new_close, source)`.
fn find_prior_reference(
    closes: &DailyCloses,
    effective_day: NaiveDate,
    from_contract: &str,
    to_contract: &str,
    max_lookback_days: i64,
) -> Option<(NaiveDate, f64, f64, &'static str)> {
    // Pass 1: most recent common trading day strictly before effective_day.
    for (&day, map) in closes.range(..effective_day).rev() {
        if (effective_day - day).num_days() > max_lookback_days {
            break;
        }
        if let (Some(&old_p), Some(&new_p)) = (map.get(from_contract), map.get(to_contract)) {
            if old_p.is_finite() && new_p.is_finite() {
                return Some((day, old_p, new_p, "baseline_1min_close"));
            }
        }
    }
    // Pass 2 (thin/illiquid fallback): latest strictly-prior close of each contract independently
    // within max_lookback_days. Still 100% causal (never reads effective_day or future).
    let mut latest_old: Option<(NaiveDate, f64)> = None;
    let mut latest_new: Option<(NaiveDate, f64)> = None;
    for (&day, map) in closes.range(..effective_day).rev() {
        if (effective_day - day).num_days() > max_lookback_days {
            break;
        }
        if latest_old.is_none() {
            if let Some(&p) = map.get(from_contract) {
                if p.is_finite() {
                    latest_old = Some((day, p));
                }
            }
        }
        if latest_new.is_none() {
            if let Some(&p) = map.get(to_contract) {
                if p.is_finite() {
                    latest_new = Some((day, p));
                }
            }
        }
        if latest_old.is_some() && latest_new.is_some() {
            break;
        }
    }
    if let (Some((d_old, p_old)), Some((d_new, p_new))) = (latest_old, latest_new) {
        return Some((
            d_old.max(d_new),
            p_old,
            p_new,
            "fallback_latest_prior_close",
        ));
    }
    None
}

/// Compute strictly causal forward-additive HFQ offsets for one product.
pub fn compute_causal_offsets(
    days: &[RollDayInput],
    closes: &DailyCloses,
    max_lookback_days: i64,
) -> Vec<HfqOffsetRow> {
    let mut out = Vec::with_capacity(days.len());
    let mut segment_id: i64 = 0;
    let mut offset_e9: i64 = 0;
    let mut last_held: Option<String> = None;
    let mut was_flat = false;

    for row in days {
        let Some(ref cur_contract) = row.contract else {
            was_flat = true;
            out.push(HfqOffsetRow {
                trading_day: row.trading_day,
                contract: None,
                ric: None,
                segment_id,
                offset_e9,
                roll_event: Some(row.action.clone()),
                ref_day: None,
                ref_price_old_e9: None,
                ref_price_new_e9: None,
                gap_delta_e9: None,
                ref_source: None,
            });
            continue;
        };

        match last_held.as_deref() {
            None => {
                // First active contract ever (seed).
                last_held = Some(cur_contract.clone());
                was_flat = false;
                out.push(HfqOffsetRow {
                    trading_day: row.trading_day,
                    contract: Some(cur_contract.clone()),
                    ric: row.ric.clone(),
                    segment_id,
                    offset_e9,
                    roll_event: Some("seed".to_string()),
                    ref_day: None,
                    ref_price_old_e9: None,
                    ref_price_new_e9: None,
                    gap_delta_e9: None,
                    ref_source: None,
                });
            }
            Some(prev_contract) if prev_contract == cur_contract => {
                // Staying on same contract (or re-entering same contract after a brief flat).
                let ev = if was_flat {
                    Some("reenter_same".to_string())
                } else {
                    None
                };
                was_flat = false;
                out.push(HfqOffsetRow {
                    trading_day: row.trading_day,
                    contract: Some(cur_contract.clone()),
                    ric: row.ric.clone(),
                    segment_id,
                    offset_e9,
                    roll_event: ev,
                    ref_day: None,
                    ref_price_old_e9: None,
                    ref_price_new_e9: None,
                    gap_delta_e9: None,
                    ref_source: None,
                });
            }
            Some(prev_contract) => {
                // Contract switched (normal roll OR re-enter into new contract after flatten).
                let ev = if was_flat {
                    "reenter".to_string()
                } else {
                    row.action.clone()
                };
                was_flat = false;
                segment_id += 1;

                let (ref_day, ref_old_e9, ref_new_e9, delta_e9, ref_source) =
                    if let Some((rday, p_old, p_new, src)) = find_prior_reference(
                        closes,
                        row.trading_day,
                        prev_contract,
                        cur_contract,
                        max_lookback_days,
                    ) {
                        if let (Some(o_e9), Some(n_e9)) = (price_to_e9(p_old), price_to_e9(p_new)) {
                            let delta = o_e9 - n_e9;
                            offset_e9 = offset_e9.saturating_add(delta);
                            (
                                Some(rday),
                                Some(o_e9),
                                Some(n_e9),
                                Some(delta),
                                Some(src.to_string()),
                            )
                        } else {
                            offset_e9 = 0;
                            (
                                None,
                                None,
                                None,
                                None,
                                Some("unbridged_nonfinite".to_string()),
                            )
                        }
                    } else {
                        // No strictly-prior price pair available; start fresh unbridged segment.
                        offset_e9 = 0;
                        (
                            None,
                            None,
                            None,
                            None,
                            Some("unbridged_no_prior_pair".to_string()),
                        )
                    };

                last_held = Some(cur_contract.clone());
                out.push(HfqOffsetRow {
                    trading_day: row.trading_day,
                    contract: Some(cur_contract.clone()),
                    ric: row.ric.clone(),
                    segment_id,
                    offset_e9,
                    roll_event: Some(ev),
                    ref_day,
                    ref_price_old_e9: ref_old_e9,
                    ref_price_new_e9: ref_new_e9,
                    gap_delta_e9: delta_e9,
                    ref_source,
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(y: i32, m: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, day).unwrap()
    }

    #[test]
    fn causal_offsets_are_prefix_invariant_and_continuous() {
        let mut closes: DailyCloses = BTreeMap::new();
        closes.insert(
            d(2024, 3, 14),
            HashMap::from([("2024-03".into(), 5100.0), ("2024-06".into(), 5150.0)]),
        );
        closes.insert(
            d(2024, 6, 13),
            HashMap::from([("2024-06".into(), 5400.0), ("2024-09".into(), 5460.0)]),
        );

        let full = vec![
            RollDayInput {
                trading_day: d(2024, 3, 14),
                contract: Some("2024-03".into()),
                ric: Some("ESH24".into()),
                action: "seed".into(),
            },
            RollDayInput {
                trading_day: d(2024, 3, 15),
                contract: Some("2024-06".into()),
                ric: Some("ESM24".into()),
                action: "roll_market".into(),
            },
            RollDayInput {
                trading_day: d(2024, 6, 13),
                contract: Some("2024-06".into()),
                ric: Some("ESM24".into()),
                action: "hold".into(),
            },
            RollDayInput {
                trading_day: d(2024, 6, 14),
                contract: Some("2024-09".into()),
                ric: Some("ESU24".into()),
                action: "roll_market".into(),
            },
        ];

        let res_full = compute_causal_offsets(&full, &closes, 30);
        // Prefix run (before 2nd roll exists) MUST match identically on earlier days.
        let res_prefix = compute_causal_offsets(&full[..3], &closes, 30);
        assert_eq!(&res_full[..3], &res_prefix[..3]);

        assert_eq!(res_full[0].segment_id, 0);
        assert_eq!(res_full[0].offset_e9, 0);
        // Roll 1: old=5100, new=5150 -> delta = -50 -> offset = -50e9.
        // Adjusted new close on ref_day: 5150 + (-50) = 5100 = adjusted old close!
        assert_eq!(res_full[1].segment_id, 1);
        assert_eq!(res_full[1].offset_e9, -50_000_000_000);
        assert_eq!(res_full[1].ref_day, Some(d(2024, 3, 14)));
        assert_eq!(
            res_full[1].ref_source.as_deref(),
            Some("baseline_1min_close")
        );
        // Hold day keeps segment 1 and -50e9.
        assert_eq!(res_full[2].segment_id, 1);
        assert_eq!(res_full[2].offset_e9, -50_000_000_000);
        // Roll 2: old=5400, new=5460 -> delta = -60 -> cumulative offset = -110e9.
        assert_eq!(res_full[3].segment_id, 2);
        assert_eq!(res_full[3].offset_e9, -110_000_000_000);
        assert_eq!(res_full[3].gap_delta_e9, Some(-60_000_000_000));
    }

    #[test]
    fn flatten_and_reenter_bridges_causally_from_prior_held() {
        let mut closes: DailyCloses = BTreeMap::new();
        closes.insert(
            d(2024, 2, 26),
            HashMap::from([("2024-03".into(), 100.0), ("2024-06".into(), 101.5)]),
        );
        let days = vec![
            RollDayInput {
                trading_day: d(2024, 2, 26),
                contract: Some("2024-03".into()),
                ric: Some("TUH24".into()),
                action: "seed".into(),
            },
            RollDayInput {
                trading_day: d(2024, 2, 27),
                contract: None,
                ric: None,
                action: "flatten".into(),
            },
            RollDayInput {
                trading_day: d(2024, 2, 28),
                contract: Some("2024-06".into()),
                ric: Some("TUM24".into()),
                action: "seed".into(),
            },
        ];
        let res = compute_causal_offsets(&days, &closes, 30);
        assert_eq!(res[1].contract, None);
        assert_eq!(res[2].segment_id, 1);
        assert_eq!(res[2].offset_e9, -1_500_000_000);
        assert_eq!(res[2].roll_event.as_deref(), Some("reenter"));
    }

    #[test]
    fn contract_ym_parses_three_part_id() {
        assert_eq!(contract_ym_from_id("CME:ES:2024-03"), Some("2024-03"));
        assert_eq!(contract_ym_from_id("COMEX:GC:2020-02"), Some("2020-02"));
        assert_eq!(contract_ym_from_id("bad"), None);
    }
}
