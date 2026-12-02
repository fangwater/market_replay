//! Read-only APIs for the unified LSEG data dictionary, coverage/gaps explorer,
//! and causal HFQ adjustment visualizer (`/lseg-data`).
//!
//! Strictly read-only:
//! - SQLite files (`catalog.sqlite`, `l2_gaps.sqlite`, `l2_sources.sqlite`) are opened
//!   with `read_only(true)` + `immutable(true)` and closed immediately.
//! - PostgreSQL (`cme_roll.hfq_offsets`, `public.cme_research_product_multipliers`,
//!   `lseg_open_interest`) is queried through `sources::psql` (`default_transaction_read_only=on`).
//! - All payloads are cached in `st.drill_cache` (TTL 300s).

use crate::{sources, util, AppState};
use axum::http::StatusCode;
use serde_json::{json, Value};
use sqlx::{sqlite::SqliteConnectOptions, Connection, Row, SqliteConnection};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn valid_ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

async fn open_ro(path: &Path) -> Result<SqliteConnection, String> {
    let opts = SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .immutable(true);
    SqliteConnection::connect_with(&opts)
        .await
        .map_err(|e| format!("open {}: {e}", path.display()))
}

fn meta_sibling(catalog_path: &Path, filename: &str) -> PathBuf {
    catalog_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(filename)
}

/// Extract exchange directory name from `/.../lseg/<exchange>/<year>/...`.
fn exchange_from_dir(dir: &str) -> String {
    if let Some((_, rest)) = dir.split_once("/lseg/") {
        if let Some((ex, _)) = rest.split_once('/') {
            return ex.to_string();
        }
    }
    "unknown".to_string()
}

/// Overview payload for `/lseg-data`: live read-only stats from `catalog.sqlite`,
/// `l2_sources.sqlite`, `l2_gaps.sqlite`, and PostgreSQL (`lseg_open_interest`,
/// `cme_roll.hfq_offsets`, `public.cme_research_product_multipliers`).
pub async fn overview(st: &AppState) -> Result<Value, (StatusCode, String)> {
    let cache_key = "lseg_guide:overview".to_string();
    if let Some(hit) = st.drill_cache.lock().unwrap().get(&cache_key) {
        return Ok(hit);
    }

    let catalog_path = st.cfg.lseg.catalog.clone();
    let gaps_path = meta_sibling(&catalog_path, "l2_gaps.sqlite");
    let sources_path = meta_sibling(&catalog_path, "l2_sources.sqlite");

    // 1. catalog.sqlite summary + exchange x year coverage (2020..=2026)
    let catalog_summary = {
        let mut conn = open_ro(&catalog_path)
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
        let contracts: i64 = sqlx::query_scalar("SELECT count(*) FROM contracts")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);
        let directories: i64 = sqlx::query_scalar("SELECT count(*) FROM directories")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);
        let active_contracts: i64 = sqlx::query_scalar("SELECT count(*) FROM active_contracts")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);
        let ib_contracts: i64 = sqlx::query_scalar("SELECT count(*) FROM ib_contracts")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);
        let ib_only: i64 = sqlx::query_scalar("SELECT count(*) FROM ib_only_contracts")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);
        let l2_raw_days: i64 = sqlx::query_scalar("SELECT count(*) FROM l2_raw_days")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);

        let l2_by_source_rows = sqlx::query(
            "SELECT source, count(*), COALESCE(sum(days), 0), min(first_day), max(last_day) \
             FROM l2_directories GROUP BY source ORDER BY source",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let mut l2_dirs_total = 0i64;
        let mut l2_files_total = 0i64;
        let mut l2_first_day: Option<String> = None;
        let mut l2_last_day: Option<String> = None;
        let mut l2_by_source = Vec::new();
        for r in l2_by_source_rows {
            let src: String = r.try_get(0).unwrap_or_default();
            let dirs: i64 = r.try_get(1).unwrap_or(0);
            let files: i64 = r.try_get(2).unwrap_or(0);
            let fday: Option<String> = r.try_get(3).ok();
            let lday: Option<String> = r.try_get(4).ok();
            l2_dirs_total += dirs;
            l2_files_total += files;
            if let Some(ref d) = fday {
                if l2_first_day.as_ref().is_none_or(|cur| d < cur) {
                    l2_first_day = Some(d.clone());
                }
            }
            if let Some(ref d) = lday {
                if l2_last_day.as_ref().is_none_or(|cur| d > cur) {
                    l2_last_day = Some(d.clone());
                }
            }
            l2_by_source.push(json!({
                "source": src,
                "directories": dirs,
                "files": files,
                "first_day": fday,
                "last_day": lday,
            }));
        }

        // Exchange x year matrix (2020..=2026) from contracts + l2_directories
        let ex_year_rows = sqlx::query(
            "SELECT exchange, source_year, count(DISTINCT product), count(*) \
             FROM contracts WHERE source_year >= 2020 GROUP BY 1, 2 ORDER BY 1, 2",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let mut ex_matrix: BTreeMap<String, BTreeMap<i64, (i64, i64, i64, i64)>> = BTreeMap::new();
        for r in ex_year_rows {
            let ex: String = r.try_get(0).unwrap_or_default();
            let yr: i64 = r.try_get(1).unwrap_or(0);
            let prods: i64 = r.try_get(2).unwrap_or(0);
            let rics: i64 = r.try_get(3).unwrap_or(0);
            ex_matrix
                .entry(ex)
                .or_default()
                .insert(yr, (prods, rics, 0, 0));
        }

        let l2_dir_rows = sqlx::query(
            "SELECT utc_year, directory, days FROM l2_directories WHERE utc_year >= 2020",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        for r in l2_dir_rows {
            let yr: i64 = r.try_get(0).unwrap_or(0);
            let dir: String = r.try_get(1).unwrap_or_default();
            let days: i64 = r.try_get(2).unwrap_or(0);
            let ex = exchange_from_dir(&dir);
            let slot = ex_matrix
                .entry(ex)
                .or_default()
                .entry(yr)
                .or_insert((0, 0, 0, 0));
            slot.2 += 1;
            slot.3 += days;
        }

        let mut exchange_matrix = Vec::new();
        for (ex, years) in ex_matrix {
            let total_rics: i64 = years.values().map(|v| v.1).sum();
            let total_l2_files: i64 = years.values().map(|v| v.3).sum();
            let year_map: serde_json::Map<String, Value> = years
                .into_iter()
                .map(|(yr, (prods, rics, l2_rics, l2_files))| {
                    (
                        yr.to_string(),
                        json!({
                            "products": prods,
                            "tas_rics": rics,
                            "l2_rics": l2_rics,
                            "l2_files": l2_files,
                        }),
                    )
                })
                .collect();
            exchange_matrix.push(json!({
                "exchange": ex,
                "total_tas_rics": total_rics,
                "total_l2_files": total_l2_files,
                "years": year_map,
            }));
        }
        exchange_matrix.sort_by(|a, b| {
            b["total_l2_files"]
                .as_i64()
                .unwrap_or(0)
                .cmp(&a["total_l2_files"].as_i64().unwrap_or(0))
                .then_with(|| {
                    b["total_tas_rics"]
                        .as_i64()
                        .unwrap_or(0)
                        .cmp(&a["total_tas_rics"].as_i64().unwrap_or(0))
                })
        });

        let _ = conn.close().await;
        json!({
            "contracts": contracts,
            "directories": directories,
            "active_contracts": active_contracts,
            "ib_contracts": ib_contracts,
            "ib_only_contracts": ib_only,
            "l2_directories": l2_dirs_total,
            "l2_files": l2_files_total,
            "l2_first_day": l2_first_day,
            "l2_last_day": l2_last_day,
            "l2_raw_days": l2_raw_days,
            "l2_by_source": l2_by_source,
            "exchange_matrix": exchange_matrix,
        })
    };

    // 2. l2_sources.sqlite summary
    let l2_sources = if sources_path.is_file() {
        let mut conn = open_ro(&sources_path)
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
        let unit_rows = sqlx::query(
            "SELECT kind, count(*), COALESCE(sum(rics), 0), COALESCE(sum(input_gz_bytes), 0) \
             FROM washed_units GROUP BY kind ORDER BY kind",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let units: Vec<Value> = unit_rows
            .into_iter()
            .map(|r| {
                json!({
                    "kind": r.try_get::<String, _>(0).unwrap_or_default(),
                    "count": r.try_get::<i64, _>(1).unwrap_or(0),
                    "rics": r.try_get::<i64, _>(2).unwrap_or(0),
                    "gz_bytes": r.try_get::<i64, _>(3).unwrap_or(0),
                })
            })
            .collect();
        let daily_row = sqlx::query(
            "SELECT count(*), min(day), max(day), count(DISTINCT product) FROM washed_daily",
        )
        .fetch_one(&mut conn)
        .await
        .ok();
        let daily = daily_row.map(|r| {
            json!({
                "files": r.try_get::<i64, _>(0).unwrap_or(0),
                "min_day": r.try_get::<Option<String>, _>(1).ok().flatten(),
                "max_day": r.try_get::<Option<String>, _>(2).ok().flatten(),
                "products": r.try_get::<i64, _>(3).unwrap_or(0),
            })
        });
        let _ = conn.close().await;
        json!({ "units_by_kind": units, "washed_daily": daily })
    } else {
        Value::Null
    };

    // 3. l2_gaps.sqlite summary
    let l2_gaps = if gaps_path.is_file() {
        let mut conn = open_ro(&gaps_path)
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
        let yr_rows = sqlx::query(
            "SELECT utc_year, main_gb, main_rics, supplement_gb, l2_rics_total, \
                    l2_products, tas_products, tas_products_without_l2 \
             FROM l2_year_summary WHERE utc_year >= 2020 ORDER BY utc_year",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let year_summary: Vec<Value> = yr_rows
            .into_iter()
            .map(|r| {
                json!({
                    "year": r.try_get::<i64, _>(0).unwrap_or(0),
                    "main_gb": r.try_get::<f64, _>(1).unwrap_or(0.0),
                    "main_rics": r.try_get::<i64, _>(2).unwrap_or(0),
                    "supplement_gb": r.try_get::<f64, _>(3).unwrap_or(0.0),
                    "l2_rics_total": r.try_get::<i64, _>(4).unwrap_or(0),
                    "l2_products": r.try_get::<i64, _>(5).unwrap_or(0),
                    "tas_products": r.try_get::<i64, _>(6).unwrap_or(0),
                    "tas_products_without_l2": r.try_get::<i64, _>(7).unwrap_or(0),
                })
            })
            .collect();

        let cause_rows = sqlx::query(
            "SELECT kind, reason, cause, count(*), COALESCE(sum(COALESCE(n_rics, 1)), 0) \
             FROM l2_unfillable GROUP BY 1, 2, 3 ORDER BY 5 DESC",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let causes: Vec<Value> = cause_rows
            .into_iter()
            .map(|r| {
                json!({
                    "kind": r.try_get::<String, _>(0).unwrap_or_default(),
                    "reason": r.try_get::<String, _>(1).unwrap_or_default(),
                    "cause": r.try_get::<String, _>(2).unwrap_or_default(),
                    "rows": r.try_get::<i64, _>(3).unwrap_or(0),
                    "ric_years": r.try_get::<i64, _>(4).unwrap_or(0),
                })
            })
            .collect();

        let alias_rows = sqlx::query(
            "SELECT product, verdict, count(*), COALESCE(sum(delivered_days), 0), \
                    COALESCE(sum(missing_days), 0), COALESCE(sum(alias_days), 0) \
             FROM l2_aliases GROUP BY 1, 2 ORDER BY 4 DESC, 1, 2",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let aliases: Vec<Value> = alias_rows
            .into_iter()
            .map(|r| {
                json!({
                    "product": r.try_get::<String, _>(0).unwrap_or_default(),
                    "verdict": r.try_get::<String, _>(1).unwrap_or_default(),
                    "ric_years": r.try_get::<i64, _>(2).unwrap_or(0),
                    "delivered_days": r.try_get::<i64, _>(3).unwrap_or(0),
                    "missing_days": r.try_get::<i64, _>(4).unwrap_or(0),
                    "alias_days": r.try_get::<i64, _>(5).unwrap_or(0),
                })
            })
            .collect();

        let pkg_rows = sqlx::query(
            "SELECT package, period, kind, gb, rics_with_data, products, delivered_rics_days, note \
             FROM l2_package_inventory ORDER BY kind, package",
        )
        .fetch_all(&mut conn)
        .await
        .unwrap_or_default();
        let packages: Vec<Value> = pkg_rows
            .into_iter()
            .map(|r| {
                json!({
                    "package": r.try_get::<String, _>(0).unwrap_or_default(),
                    "period": r.try_get::<Option<String>, _>(1).ok().flatten(),
                    "kind": r.try_get::<Option<String>, _>(2).ok().flatten(),
                    "gb": r.try_get::<Option<f64>, _>(3).ok().flatten(),
                    "rics_with_data": r.try_get::<Option<i64>, _>(4).ok().flatten(),
                    "products": r.try_get::<Option<i64>, _>(5).ok().flatten(),
                    "delivered_rics_days": r.try_get::<Option<i64>, _>(6).ok().flatten(),
                    "note": r.try_get::<Option<String>, _>(7).ok().flatten(),
                })
            })
            .collect();

        let raw_versions_count: i64 = sqlx::query_scalar("SELECT count(*) FROM l2_raw_versions")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);
        let unfillable_total: i64 = sqlx::query_scalar("SELECT count(*) FROM l2_unfillable")
            .fetch_one(&mut conn)
            .await
            .unwrap_or(0);

        let _ = conn.close().await;
        json!({
            "unfillable_rows": unfillable_total,
            "raw_versions_count": raw_versions_count,
            "year_summary": year_summary,
            "causes": causes,
            "aliases": aliases,
            "packages": packages,
        })
    } else {
        Value::Null
    };

    // 4. PostgreSQL: lseg_open_interest + cme_roll.hfq_offsets + multipliers (53 products)
    let oi_rows = sources::psql(
        st,
        "SELECT \
           (SELECT GREATEST(reltuples::bigint, 0) FROM pg_class c \
            JOIN pg_namespace n ON n.oid = c.relnamespace \
            WHERE n.nspname = 'lseg_open_interest' AND c.relname = 'observations')::text, \
           (SELECT count(*)::text FROM lseg_open_interest.sources), \
           (SELECT min(oi_date)::text FROM lseg_open_interest.by_trade_date), \
           (SELECT max(oi_date)::text FROM lseg_open_interest.by_trade_date)",
    )
    .await
    .unwrap_or_default();
    let open_interest = oi_rows
        .first()
        .filter(|r| r.len() >= 4)
        .map(|r| {
            json!({
                "approx_observations": r[0].parse::<i64>().unwrap_or(0),
                "sources": r[1].parse::<i64>().unwrap_or(0),
                "min_day": r[2],
                "max_day": r[3],
            })
        })
        .unwrap_or(Value::Null);

    let hfq_rows = sources::psql(
        st,
        "WITH agg AS ( \
           SELECT product, \
                  count(*)::text AS total_days, \
                  count(*) FILTER (WHERE contract IS NOT NULL)::text AS active_days, \
                  count(*) FILTER (WHERE gap_delta_e9 IS NOT NULL)::text AS bridged_rolls, \
                  count(*) FILTER (WHERE ref_source = 'fallback_latest_prior_close')::text AS fallback_rolls, \
                  count(*) FILTER (WHERE ref_source LIKE 'unbridged%')::text AS unbridged_rolls, \
                  min(trading_day)::text AS first_day, \
                  max(trading_day)::text AS last_day, \
                  max(segment_id)::text AS max_seg \
           FROM cme_roll.hfq_offsets GROUP BY product \
         ), latest AS ( \
           SELECT DISTINCT ON (product) product, contract, ric, offset_e9::text \
           FROM cme_roll.hfq_offsets WHERE contract IS NOT NULL \
           ORDER BY product, trading_day DESC \
         ) \
         SELECT a.product, COALESCE(m.exchange, ''), COALESCE(m.volume_multiple::double precision::text, ''), \
                COALESCE(m.contract_unit, ''), a.total_days, a.active_days, a.bridged_rolls, \
                a.fallback_rolls, a.unbridged_rolls, a.first_day, a.last_day, a.max_seg, \
                COALESCE(l.contract, ''), COALESCE(l.ric, ''), COALESCE(l.offset_e9, '0') \
         FROM agg a \
         LEFT JOIN public.cme_research_product_multipliers m ON m.product_root = a.product \
         LEFT JOIN latest l ON l.product = a.product \
         ORDER BY m.exchange, a.product",
    )
    .await
    .unwrap_or_default();
    let hfq_products: Vec<Value> = hfq_rows
        .into_iter()
        .filter(|r| r.len() >= 15)
        .map(|r| {
            let off_e9 = r[14].parse::<i64>().unwrap_or(0);
            json!({
                "product": r[0],
                "exchange": r[1],
                "volume_multiple": r[2].parse::<f64>().ok(),
                "contract_unit": r[3],
                "total_days": r[4].parse::<i64>().unwrap_or(0),
                "active_days": r[5].parse::<i64>().unwrap_or(0),
                "bridged_rolls": r[6].parse::<i64>().unwrap_or(0),
                "fallback_rolls": r[7].parse::<i64>().unwrap_or(0),
                "unbridged_rolls": r[8].parse::<i64>().unwrap_or(0),
                "first_day": r[9],
                "last_day": r[10],
                "max_segment_id": r[11].parse::<i64>().unwrap_or(0),
                "latest_contract": r[12],
                "latest_ric": r[13],
                "latest_offset": off_e9 as f64 / 1e9,
            })
        })
        .collect();

    let payload = json!({
        "generated_at": util::now_utc(),
        "catalog": catalog_summary,
        "l2_sources": l2_sources,
        "l2_gaps": l2_gaps,
        "open_interest": open_interest,
        "hfq_products": hfq_products,
        "special_stats": {
            "files": 614852,
            "rows": 816240541i64,
            "groups": 539,
            "products": 53,
            "period": "2020-01-01 ~ 2026-11-29",
        },
        "paused_20261123_products": [
            "AUL","BO","C","FF","FV","JKM","KW","NG","NK","PA","PL",
            "S","S1R","SM","SRA","TN","TPY","TU","TY","US","W","YM","YR"
        ],
    });
    st.drill_cache
        .lock()
        .unwrap()
        .put(cache_key, payload.clone());
    Ok(payload)
}

/// Filterable query over `l2_gaps.sqlite` (`tab = unfillable | aliases | raw`).
pub async fn gaps_query(
    st: &AppState,
    tab: &str,
    q: Option<&str>,
    year: Option<i64>,
    kind: Option<&str>,
    limit: usize,
) -> Result<Value, (StatusCode, String)> {
    let limit = limit.clamp(1, 500) as i64;
    let gaps_path = meta_sibling(&st.cfg.lseg.catalog, "l2_gaps.sqlite");
    if !gaps_path.is_file() {
        return Err((
            StatusCode::NOT_FOUND,
            format!("missing {}", gaps_path.display()),
        ));
    }
    let mut conn = open_ro(&gaps_path)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
    let q_pat = q
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{}%", s.to_ascii_uppercase()));
    let kind_f = kind.map(|s| s.trim()).filter(|s| !s.is_empty());

    let rows: Vec<Value> = match tab {
        "aliases" => {
            let rs = sqlx::query(
                "SELECT alias, standard, utc_year, product, alias_days, missing_days, \
                        delivered_days, verdict, alias_rates, negative_rates \
                 FROM l2_aliases \
                 WHERE (?1 IS NULL OR upper(product) LIKE ?1 OR upper(alias) LIKE ?1 OR upper(standard) LIKE ?1) \
                   AND (?2 IS NULL OR utc_year = ?2) \
                   AND (?3 IS NULL OR verdict = ?3) \
                 ORDER BY delivered_days DESC, utc_year DESC, product, alias \
                 LIMIT ?4",
            )
            .bind(&q_pat)
            .bind(year)
            .bind(kind_f)
            .bind(limit)
            .fetch_all(&mut conn)
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
            rs.into_iter()
                .map(|r| {
                    json!({
                        "alias": r.try_get::<String, _>(0).unwrap_or_default(),
                        "standard": r.try_get::<String, _>(1).unwrap_or_default(),
                        "utc_year": r.try_get::<i64, _>(2).unwrap_or(0),
                        "product": r.try_get::<String, _>(3).unwrap_or_default(),
                        "alias_days": r.try_get::<i64, _>(4).unwrap_or(0),
                        "missing_days": r.try_get::<i64, _>(5).unwrap_or(0),
                        "delivered_days": r.try_get::<i64, _>(6).unwrap_or(0),
                        "verdict": r.try_get::<String, _>(7).unwrap_or_default(),
                        "alias_rates": r.try_get::<Option<String>, _>(8).ok().flatten(),
                        "negative_rates": r.try_get::<Option<String>, _>(9).ok().flatten(),
                    })
                })
                .collect()
        }
        "raw" => {
            let rs = sqlx::query(
                "SELECT ric, utc_year, product, source, first_day, last_day, days, directory \
                 FROM l2_raw_versions \
                 WHERE (?1 IS NULL OR upper(COALESCE(product, '')) LIKE ?1 OR upper(ric) LIKE ?1) \
                   AND (?2 IS NULL OR utc_year = ?2) \
                   AND (?3 IS NULL OR source = ?3) \
                 ORDER BY utc_year DESC, days DESC, ric \
                 LIMIT ?4",
            )
            .bind(&q_pat)
            .bind(year)
            .bind(kind_f)
            .bind(limit)
            .fetch_all(&mut conn)
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
            rs.into_iter()
                .map(|r| {
                    json!({
                        "ric": r.try_get::<String, _>(0).unwrap_or_default(),
                        "utc_year": r.try_get::<i64, _>(1).unwrap_or(0),
                        "product": r.try_get::<Option<String>, _>(2).ok().flatten(),
                        "source": r.try_get::<String, _>(3).unwrap_or_default(),
                        "first_day": r.try_get::<String, _>(4).unwrap_or_default(),
                        "last_day": r.try_get::<String, _>(5).unwrap_or_default(),
                        "days": r.try_get::<i64, _>(6).unwrap_or(0),
                        "directory": r.try_get::<String, _>(7).unwrap_or_default(),
                    })
                })
                .collect()
        }
        _ => {
            let rs = sqlx::query(
                "SELECT COALESCE(ric, ''), utc_year, product, COALESCE(exchange_dir, ''), \
                        COALESCE(tas_days, 0), COALESCE(l2_days, 0), kind, reason, cause, \
                        COALESCE(purchase_layers, ''), COALESCE(n_rics, 1) \
                 FROM l2_unfillable \
                 WHERE (?1 IS NULL OR upper(product) LIKE ?1 OR upper(COALESCE(ric, '')) LIKE ?1 \
                        OR upper(COALESCE(exchange_dir, '')) LIKE ?1 OR upper(cause) LIKE ?1) \
                   AND (?2 IS NULL OR utc_year = ?2) \
                   AND (?3 IS NULL OR kind = ?3) \
                 ORDER BY utc_year DESC, COALESCE(tas_days, 0) DESC, product, ric \
                 LIMIT ?4",
            )
            .bind(&q_pat)
            .bind(year)
            .bind(kind_f)
            .bind(limit)
            .fetch_all(&mut conn)
            .await
            .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
            rs.into_iter()
                .map(|r| {
                    json!({
                        "ric": r.try_get::<String, _>(0).unwrap_or_default(),
                        "utc_year": r.try_get::<i64, _>(1).unwrap_or(0),
                        "product": r.try_get::<String, _>(2).unwrap_or_default(),
                        "exchange": r.try_get::<String, _>(3).unwrap_or_default(),
                        "tas_days": r.try_get::<i64, _>(4).unwrap_or(0),
                        "l2_days": r.try_get::<i64, _>(5).unwrap_or(0),
                        "kind": r.try_get::<String, _>(6).unwrap_or_default(),
                        "reason": r.try_get::<String, _>(7).unwrap_or_default(),
                        "cause": r.try_get::<String, _>(8).unwrap_or_default(),
                        "purchase_layers": r.try_get::<String, _>(9).unwrap_or_default(),
                        "n_rics": r.try_get::<i64, _>(10).unwrap_or(1),
                    })
                })
                .collect()
        }
    };
    let _ = conn.close().await;
    Ok(json!({
        "tab": tab,
        "count": rows.len(),
        "limit": limit,
        "rows": rows,
    }))
}

/// Per-product causal HFQ offset series and roll-event bridge table from PostgreSQL `cme_roll.hfq_offsets`.
pub async fn hfq_product(st: &AppState, product: &str) -> Result<Value, (StatusCode, String)> {
    let prod = product.trim().to_ascii_uppercase();
    if !valid_ident(&prod) {
        return Err((StatusCode::BAD_REQUEST, "invalid product".into()));
    }
    let cache_key = format!("lseg_guide:hfq:{prod}");
    if let Some(hit) = st.drill_cache.lock().unwrap().get(&cache_key) {
        return Ok(hit);
    }

    let mult_sql = format!(
        "SELECT exchange, volume_multiple::double precision::text, contract_unit, source_reference \
         FROM public.cme_research_product_multipliers WHERE product_root = '{prod}'"
    );
    let mult_rows = sources::psql(st, &mult_sql)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
    let meta = mult_rows
        .first()
        .filter(|r| r.len() >= 4)
        .map(|r| {
            json!({
                "exchange": r[0],
                "volume_multiple": r[1].parse::<f64>().ok(),
                "contract_unit": r[2],
                "source_reference": r[3],
            })
        })
        .unwrap_or(Value::Null);

    let sql = format!(
        "SELECT trading_day::text, COALESCE(contract, ''), COALESCE(ric, ''), \
                segment_id::text, offset_e9::text, COALESCE(roll_event, ''), \
                COALESCE(ref_day::text, ''), COALESCE(ref_price_old_e9::text, ''), \
                COALESCE(ref_price_new_e9::text, ''), COALESCE(gap_delta_e9::text, ''), \
                COALESCE(ref_source, '') \
         FROM cme_roll.hfq_offsets \
         WHERE product = '{prod}' ORDER BY trading_day ASC"
    );
    let rows = sources::psql(st, &sql)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let mut series = Vec::with_capacity(rows.len());
    let mut events = Vec::new();
    let mut prev_active_contract = String::new();
    let mut flat_days = 0i64;

    for r in rows {
        if r.len() < 11 {
            continue;
        }
        let day = &r[0];
        let contract = &r[1];
        let ric = &r[2];
        let seg = r[3].parse::<i64>().unwrap_or(0);
        let off_e9 = r[4].parse::<i64>().unwrap_or(0);
        let roll_event = &r[5];
        let ref_day = &r[6];
        let old_e9 = r[7].parse::<i64>().ok();
        let new_e9 = r[8].parse::<i64>().ok();
        let delta_e9 = r[9].parse::<i64>().ok();
        let ref_source = &r[10];

        if contract.is_empty() {
            flat_days += 1;
        }
        series.push(json!([day, contract, seg, off_e9 as f64 / 1e9]));

        if !roll_event.is_empty() {
            events.push(json!({
                "trading_day": day,
                "from_contract": if roll_event == "seed" { "" } else { prev_active_contract.as_str() },
                "to_contract": contract,
                "ric": ric,
                "segment_id": seg,
                "roll_event": roll_event,
                "ref_day": ref_day,
                "ref_price_old": old_e9.map(|v| v as f64 / 1e9),
                "ref_price_new": new_e9.map(|v| v as f64 / 1e9),
                "gap_delta": delta_e9.map(|v| v as f64 / 1e9),
                "cumulative_offset": off_e9 as f64 / 1e9,
                "ref_source": ref_source,
            }));
        }
        if !contract.is_empty() {
            prev_active_contract = contract.clone();
        }
    }

    let payload = json!({
        "product": prod,
        "meta": meta,
        "total_days": series.len(),
        "flat_days": flat_days,
        "events_count": events.len(),
        "series": series,
        "events": events,
    });
    st.drill_cache
        .lock()
        .unwrap()
        .put(cache_key, payload.clone());
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_extracts_from_lseg_directory_path() {
        assert_eq!(
            exchange_from_dir("/mnt/nfs/30.100_cta_data/lseg/cme/2025/ESH25"),
            "cme"
        );
        assert_eq!(
            exchange_from_dir("/mnt/nfs/30.100_cta_data/lseg/ice_europe/2024/LCOF24"),
            "ice_europe"
        );
        assert_eq!(exchange_from_dir("/other/path"), "unknown");
    }

    #[test]
    fn ident_rejects_sql_injection() {
        assert!(valid_ident("ES"));
        assert!(valid_ident("S1R"));
        assert!(!valid_ident("ES'; DROP TABLE x;--"));
        assert!(!valid_ident(""));
    }
}
