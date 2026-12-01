//! Read-only APIs for the overseas futures three-layer roll & deadline rules
//! visualization (`/roll-rules`).
//!
//! Strictly read-only: queries `market_metadata.cme_roll` via `sources::psql`
//! (`default_transaction_read_only=on`) and reads IBKR `state.json`.
use crate::{search::Market, sources, AppState};
use axum::http::StatusCode;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};

/// Validates an identifier used in read-only SQL filters (ASCII letters, digits, `_`, `.`, `-`).
fn valid_ident(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 32
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// Parses PostgreSQL boolean text representations (`t`/`f` or `true`/`false`).
fn pg_bool(s: &str) -> bool {
    matches!(s.trim(), "t" | "true" | "TRUE" | "1")
}

#[derive(Clone, Default)]
struct NameMeta {
    name_cn: String,
    category: String,
    exchange: String,
}

/// Looks up `NameMeta` maps for LSEG and IB products from the in-memory dashboard index.
/// Returns `(lseg_map, ib_map, index_ready)`.
async fn product_name_maps(
    st: &AppState,
) -> (HashMap<String, NameMeta>, HashMap<String, NameMeta>, bool) {
    let guard = st.index.read().await;
    let Some(ix) = guard.as_ref() else {
        return (HashMap::new(), HashMap::new(), false);
    };
    let mut lseg = HashMap::new();
    let mut ib = HashMap::new();
    for p in &ix.products {
        let Some(cn) = p.name_cn.as_ref().filter(|s| !s.is_empty()) else {
            continue;
        };
        let meta = NameMeta {
            name_cn: cn.clone(),
            category: p.category.clone().unwrap_or_default(),
            exchange: p.exchanges.first().cloned().unwrap_or_default(),
        };
        match p.market {
            Market::Lseg => {
                lseg.insert(p.code.clone(), meta);
            }
            Market::Ib => {
                ib.insert(p.code.clone(), meta);
            }
            Market::Cn => {}
        }
    }
    (lseg, ib, true)
}

/// Overview payload for `/roll-rules`:
/// - `ibkr_state`: latest `state.json` from `ibkr-delivery-daily`
/// - `source_summary`: row & product counts by `(source, constraint_kind, time_precision)`
/// - `exchange_coverage`: per-exchange coverage breakdown (IBKR live / exchange_rule / hrd_ltd)
/// - `products`: every covered product with min/max month, timezone, precision, and IBKR counts
/// - `sync_runs`: latest 20 sync audit runs from `cme_roll.ibkr_delivery_sync_runs`
/// - `rule_families`: structured encyclopedia of all 13 verified exchange rule families
pub async fn overview(st: &AppState) -> Result<Value, (StatusCode, String)> {
    let cache_key = "roll_rules:overview".to_string();
    if let Some(hit) = st.drill_cache.lock().unwrap().get(&cache_key) {
        return Ok(hit);
    }

    let ibkr_state = st
        .cfg
        .ib
        .delivery_state
        .as_deref()
        .and_then(|p| std::fs::read(p).ok())
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .unwrap_or(Value::Null);

    let source_rows = sources::psql(
        st,
        "SELECT source, constraint_kind, COALESCE(time_precision, 'minute'), \
                count(*)::text, \
                count(DISTINCT (COALESCE(lseg_exchange_dir, ibkr_exchange), COALESCE(lseg_product, ibkr_trading_class)))::text, \
                count(DISTINCT (lseg_exchange_dir, lseg_product)) FILTER (WHERE lseg_product IS NOT NULL)::text, \
                min(contract_month), max(contract_month) \
         FROM cme_roll.contract_deadlines \
         GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let source_summary: Vec<Value> = source_rows
        .into_iter()
        .filter(|r| r.len() >= 8)
        .map(|r| {
            json!({
                "source": r[0],
                "constraint_kind": r[1],
                "time_precision": r[2],
                "rows": r[3].parse::<i64>().unwrap_or(0),
                "total_products": r[4].parse::<i64>().unwrap_or(0),
                "lseg_products": r[5].parse::<i64>().unwrap_or(0),
                "min_month": r[6],
                "max_month": r[7],
            })
        })
        .collect();

    let prod_rows = sources::psql(
        st,
        "SELECT COALESCE(lseg_exchange_dir, lower(ibkr_exchange)) AS ex_dir, \
                COALESCE(lseg_product, ibkr_trading_class) AS prod, \
                bool_or(lseg_product IS NOT NULL)::text AS is_lseg, \
                max(ibkr_exchange) AS ibkr_ex, \
                max(ibkr_trading_class) AS ibkr_tc, \
                max(description) AS desc, \
                COALESCE(max(timezone), '') AS tz, \
                bool_or(source = 'ibkr_physicaldelivery' AND active_in_latest_sync)::text AS has_ibkr, \
                bool_or(source = 'exchange_rule')::text AS has_rule, \
                bool_or(source = 'hrd_ltd')::text AS has_hrd, \
                bool_or(COALESCE(time_precision, 'minute') = 'minute')::text AS has_minute, \
                count(DISTINCT conid) FILTER (WHERE source = 'ibkr_physicaldelivery' AND active_in_latest_sync)::text AS ibkr_active, \
                count(DISTINCT contract_month)::text AS total_months, \
                min(contract_month) AS min_m, \
                max(contract_month) AS max_m \
         FROM cme_roll.contract_deadlines \
         GROUP BY 1, 2 \
         ORDER BY 1, 2",
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let (lseg_names, ib_names, names_ready) = product_name_maps(st).await;

    let mut by_exchange: BTreeMap<String, (usize, usize, usize, usize, usize)> = BTreeMap::new();
    let mut products = Vec::with_capacity(prod_rows.len());
    let mut lseg_covered = 0usize;
    let mut ibkr_only_extra = 0usize;

    for r in prod_rows {
        if r.len() < 15 {
            continue;
        }
        let is_lseg = pg_bool(&r[2]);
        let has_ibkr = pg_bool(&r[7]);
        let has_rule = pg_bool(&r[8]);
        let has_hrd = pg_bool(&r[9]);
        let has_minute = pg_bool(&r[10]);
        let meta = if is_lseg {
            lseg_names
                .get(&r[1])
                .or_else(|| ib_names.get(&r[4]))
                .cloned()
                .unwrap_or_default()
        } else {
            ib_names
                .get(&r[4])
                .or_else(|| ib_names.get(&r[1]))
                .or_else(|| lseg_names.get(&r[1]))
                .cloned()
                .unwrap_or_default()
        };
        let name_cn = meta.name_cn;
        let category = meta.category;
        if is_lseg {
            lseg_covered += 1;
            let e = by_exchange.entry(r[0].clone()).or_default();
            e.0 += 1;
            if has_ibkr && has_rule {
                e.1 += 1; // dual: live IBKR + historical rule
            } else if has_hrd {
                e.2 += 1; // cash HRD
            } else if has_ibkr {
                e.3 += 1; // live IBKR only
            } else {
                e.4 += 1;
            }
        } else {
            ibkr_only_extra += 1;
        }
        products.push(json!({
            "exchange_dir": r[0],
            "product": r[1],
            "name_cn": name_cn,
            "category": category,
            "is_lseg": is_lseg,
            "ibkr_exchange": r[3],
            "ibkr_trading_class": r[4],
            "description": r[5],
            "timezone": r[6],
            "has_ibkr": has_ibkr,
            "has_rule": has_rule,
            "has_hrd": has_hrd,
            "has_minute": has_minute,
            "ibkr_active_contracts": r[11].parse::<i64>().unwrap_or(0),
            "total_months": r[12].parse::<i64>().unwrap_or(0),
            "min_month": r[13],
            "max_month": r[14],
        }));
    }

    let exchange_coverage: Vec<Value> = by_exchange
        .into_iter()
        .map(|(ex, (total, dual, cash, ibkr_only, other))| {
            json!({
                "exchange": ex,
                "total": total,
                "dual_phys": dual,
                "cash_hrd": cash,
                "ibkr_live_only": ibkr_only,
                "other": other,
            })
        })
        .collect();

    let run_rows = sources::psql(
        st,
        "SELECT run_id::text, to_char(fetched_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), \
                COALESCE(to_char(source_date_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), ''), \
                row_count::text, exchange_count::text, product_count::text, \
                inserted_or_changed::text, unchanged::text, deactivated::text, \
                cross_check_checked::text, cross_check_mismatches::text, status, COALESCE(notes, '') \
         FROM cme_roll.ibkr_delivery_sync_runs \
         ORDER BY run_id DESC LIMIT 20",
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let sync_runs: Vec<Value> = run_rows
        .into_iter()
        .filter(|r| r.len() >= 13)
        .map(|r| {
            json!({
                "run_id": r[0].parse::<i64>().unwrap_or(0),
                "fetched_utc": r[1],
                "source_date_utc": r[2],
                "row_count": r[3].parse::<i64>().unwrap_or(0),
                "exchange_count": r[4].parse::<i64>().unwrap_or(0),
                "product_count": r[5].parse::<i64>().unwrap_or(0),
                "inserted_or_changed": r[6].parse::<i64>().unwrap_or(0),
                "unchanged": r[7].parse::<i64>().unwrap_or(0),
                "deactivated": r[8].parse::<i64>().unwrap_or(0),
                "cross_check_checked": r[9].parse::<i64>().unwrap_or(0),
                "cross_check_mismatches": r[10].parse::<i64>().unwrap_or(0),
                "status": r[11],
                "notes": r[12],
            })
        })
        .collect();

    let payload = json!({
        "generated_at": crate::util::now_utc(),
        "totals": {
            "lseg_universe": 188,
            "lseg_covered": lseg_covered,
            "ibkr_extra_products": ibkr_only_extra,
            "physical_rules_approved": 42,
            "physical_rules_total": 42,
            "ibkr_verified_contracts": 289,
            "risk_days_verified_rows": 752,
        },
        "ibkr_state": ibkr_state,
        "source_summary": source_summary,
        "exchange_coverage": exchange_coverage,
        "products": products,
        "sync_runs": sync_runs,
        "rule_families": rule_families_json(),
    });

    if names_ready {
        st.drill_cache
            .lock()
            .unwrap()
            .put(cache_key, payload.clone());
    }
    Ok(payload)
}

/// Product detail payload: returns all `cme_roll.contract_deadlines` rows for one product
/// (matched by `lseg_product` or `ibkr_trading_class`, optionally filtered by `exchange`).
pub async fn product_detail(
    st: &AppState,
    exchange: Option<&str>,
    product: &str,
) -> Result<Value, (StatusCode, String)> {
    let prod = product.trim();
    if !valid_ident(prod) {
        return Err((StatusCode::BAD_REQUEST, "无效品种代码".into()));
    }
    let ex_clean = match exchange.map(str::trim).filter(|s| !s.is_empty()) {
        Some(e) if valid_ident(e) => Some(e),
        Some(_) => return Err((StatusCode::BAD_REQUEST, "无效交易所代码".into())),
        None => None,
    };

    let cache_key = format!("roll_rules:prod:{}:{}", ex_clean.unwrap_or("*"), prod);
    if let Some(hit) = st.drill_cache.lock().unwrap().get(&cache_key) {
        return Ok(hit);
    }

    let where_clause = match ex_clean {
        Some(ex) => format!(
            "(lseg_product = '{prod}' AND lseg_exchange_dir = '{ex}') \
             OR (lseg_product IS NULL AND ibkr_trading_class = '{prod}' AND lower(ibkr_exchange) = '{ex}')"
        ),
        None => format!("lseg_product = '{prod}' OR (lseg_product IS NULL AND ibkr_trading_class = '{prod}')"),
    };

    let sql = format!(
        "SELECT conid, ibkr_exchange, ibkr_trading_class, \
                COALESCE(lseg_exchange_dir, lower(ibkr_exchange)), \
                COALESCE(lseg_product, ibkr_trading_class), \
                contract_month, description, constraint_kind, direction, source, \
                to_char(deadline_local, 'YYYY-MM-DD HH24:MI'), \
                COALESCE(timezone, ''), \
                COALESCE(to_char(deadline_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI\"Z\"'), ''), \
                COALESCE(time_precision, 'minute'), \
                cash_accounts_only::text, \
                COALESCE(liquid_time_limit, ''), \
                active_in_latest_sync::text \
         FROM cme_roll.contract_deadlines \
         WHERE {where_clause} \
         ORDER BY contract_month, direction, constraint_kind, source"
    );

    let rows = sources::psql(st, &sql)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let deadlines: Vec<Value> = rows
        .into_iter()
        .filter(|r| r.len() >= 17)
        .map(|r| {
            json!({
                "conid": r[0],
                "ibkr_exchange": r[1],
                "ibkr_trading_class": r[2],
                "exchange_dir": r[3],
                "product": r[4],
                "contract_month": r[5],
                "description": r[6],
                "constraint_kind": r[7],
                "direction": r[8],
                "source": r[9],
                "deadline_local": r[10],
                "timezone": r[11],
                "deadline_utc": r[12],
                "time_precision": r[13],
                "cash_accounts_only": pg_bool(&r[14]),
                "liquid_time_limit": r[15],
                "active": pg_bool(&r[16]),
            })
        })
        .collect();

    let (lseg_names, ib_names, names_ready) = product_name_maps(st).await;
    let meta = lseg_names
        .get(prod)
        .or_else(|| ib_names.get(prod))
        .cloned()
        .unwrap_or_default();

    let payload = json!({
        "exchange": ex_clean,
        "product": prod,
        "name_cn": meta.name_cn,
        "category": meta.category,
        "count": deadlines.len(),
        "deadlines": deadlines,
    });

    if names_ready {
        st.drill_cache
            .lock()
            .unwrap()
            .put(cache_key, payload.clone());
    }
    Ok(payload)
}

/// Fast directory catalog of all products with generated roll histories (`cme_roll.roll_daily`).
/// Powers the multi-page index (`#/`) where each product opens its own dedicated detail page.
pub async fn catalog(st: &AppState) -> Result<Value, (StatusCode, String)> {
    let cache_key = "roll_rules:catalog".to_string();
    if let Some(hit) = st.drill_cache.lock().unwrap().get(&cache_key) {
        return Ok(hit);
    }

    let rows = sources::psql(
        st,
        "WITH agg AS ( \
           SELECT product, \
                  count(*)::text AS days, \
                  min(trading_day)::text AS first_day, \
                  max(trading_day)::text AS last_day, \
                  bool_or(from_volume IS NOT NULL OR cand_volume IS NOT NULL)::text AS has_vol_l2, \
                  count(*) FILTER (WHERE long_ric IS DISTINCT FROM short_ric)::text AS ls_diff_days, \
                  COALESCE(round(avg(short_deadline_date - long_deadline_date) FILTER ( \
                    WHERE short_deadline_date IS NOT NULL AND long_deadline_date IS NOT NULL AND long_ric = short_ric \
                  ), 1)::text, '0') AS avg_dl_gap \
           FROM cme_roll.roll_daily \
           GROUP BY product \
         ), latest AS ( \
           SELECT DISTINCT ON (product) \
                  product, \
                  COALESCE(long_ric, '') AS latest_long_ric, \
                  COALESCE(short_ric, '') AS latest_short_ric, \
                  COALESCE(market_ric, '') AS latest_mkt_ric \
           FROM cme_roll.roll_daily \
           ORDER BY product, trading_day DESC \
         ), evs AS ( \
           SELECT product, \
                  count(*) FILTER (WHERE track = 'strategy_long' AND trigger_reason IN ('roll_market', 'score'))::text AS l_mkt, \
                  count(*) FILTER (WHERE track = 'strategy_long' AND trigger_reason IN ('roll_deadline', 'roll_window'))::text AS l_ddl, \
                  count(*) FILTER (WHERE track = 'strategy_long' AND trigger_reason = 'flatten')::text AS l_flat, \
                  count(*) FILTER (WHERE track = 'strategy_short' AND trigger_reason = 'flatten')::text AS s_flat, \
                  COALESCE(max(effective_day) FILTER (WHERE track = 'strategy_long')::text, '') AS last_ev_day \
           FROM cme_roll.roll_events \
           GROUP BY product \
         ) \
         SELECT a.product, a.days, a.first_day, a.last_day, a.has_vol_l2, \
                l.latest_long_ric, l.latest_short_ric, l.latest_mkt_ric, \
                COALESCE(e.l_mkt, '0'), COALESCE(e.l_ddl, '0'), COALESCE(e.l_flat, '0'), \
                COALESCE(e.s_flat, '0'), COALESCE(e.last_ev_day, ''), \
                a.ls_diff_days, a.avg_dl_gap \
         FROM agg a \
         JOIN latest l ON l.product = a.product \
         LEFT JOIN evs e ON e.product = a.product \
         ORDER BY a.product",
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let (lseg_names, ib_names, names_ready) = product_name_maps(st).await;
    let mut items = Vec::with_capacity(rows.len());
    let mut v2_count = 0usize;
    for r in rows {
        if r.len() < 15 {
            continue;
        }
        let has_vol_l2 = pg_bool(&r[4]);
        if has_vol_l2 {
            v2_count += 1;
        }
        let m = lseg_names
            .get(&r[0])
            .or_else(|| ib_names.get(&r[0]))
            .cloned()
            .unwrap_or_default();
        items.push(json!({
            "product": r[0],
            "exchange": m.exchange,
            "name_cn": m.name_cn,
            "category": m.category,
            "days": r[1].parse::<i64>().unwrap_or(0),
            "first_day": r[2],
            "last_day": r[3],
            "has_vol_l2": has_vol_l2,
            "latest_long_ric": r[5],
            "latest_short_ric": r[6],
            "latest_mkt_ric": r[7],
            "long_market_rolls": r[8].parse::<i64>().unwrap_or(0),
            "long_deadline_rolls": r[9].parse::<i64>().unwrap_or(0),
            "long_flattens": r[10].parse::<i64>().unwrap_or(0),
            "short_flattens": r[11].parse::<i64>().unwrap_or(0),
            "last_event_day": r[12],
            "long_short_diff_days": r[13].parse::<i64>().unwrap_or(0),
            "avg_dl_gap_days": r[14].parse::<f64>().unwrap_or(0.0),
        }));
    }

    let payload = json!({
        "generated_at": crate::util::now_utc(),
        "total": items.len(),
        "v2_ready": v2_count,
        "products": items,
    });
    if names_ready {
        st.drill_cache
            .lock()
            .unwrap()
            .put(cache_key, payload.clone());
    }
    Ok(payload)
}

/// Historical CME roll time series & event attribution for interactive line charts.
/// Reads `cme_roll.roll_daily` and `cme_roll.roll_events` strictly read-only.
pub async fn roll_history(st: &AppState, product: &str) -> Result<Value, (StatusCode, String)> {
    let prod = product.trim().to_uppercase();
    if !valid_ident(&prod) {
        return Err((StatusCode::BAD_REQUEST, "无效品种代码".into()));
    }
    let cache_key = format!("roll_rules:history:{prod}");
    if let Some(hit) = st.drill_cache.lock().unwrap().get(&cache_key) {
        return Ok(hit);
    }

    let avail_rows = sources::psql(
        st,
        "SELECT d.product, count(*)::text, \
                bool_or(d.from_volume IS NOT NULL OR d.cand_volume IS NOT NULL)::text, \
                COALESCE(e.cnt, 0)::text, \
                max(d.trading_day)::text \
         FROM cme_roll.roll_daily d \
         LEFT JOIN ( \
           SELECT product, count(*) AS cnt \
           FROM cme_roll.roll_events \
           WHERE track = 'strategy_long' \
           GROUP BY product \
         ) e ON e.product = d.product \
         GROUP BY d.product, e.cnt \
         ORDER BY d.product",
    )
    .await
    .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;
    let avail_stats: Vec<(String, i64, bool, i64, String)> = avail_rows
        .into_iter()
        .filter(|r| r.len() >= 5)
        .map(|r| {
            (
                r[0].clone(),
                r[1].parse::<i64>().unwrap_or(0),
                pg_bool(&r[2]),
                r[3].parse::<i64>().unwrap_or(0),
                r[4].clone(),
            )
        })
        .collect();
    let available_products: Vec<String> = avail_stats.iter().map(|s| s.0.clone()).collect();

    let daily_sql = format!(
        "SELECT trading_day::text, \
                COALESCE(market_contract, ''), COALESCE(market_ric, ''), market_reason, \
                COALESCE(from_contract, ''), COALESCE(from_ric, ''), \
                COALESCE(cand_contract, ''), COALESCE(cand_ric, ''), \
                COALESCE(from_oi::text, ''), COALESCE(cand_oi::text, ''), \
                COALESCE(from_volume::text, ''), COALESCE(cand_volume::text, ''), \
                COALESCE(round(from_depth::numeric, 2)::text, ''), \
                COALESCE(round(cand_depth::numeric, 2)::text, ''), \
                COALESCE(round(r_oi::numeric, 4)::text, ''), \
                COALESCE(round(r_volume::numeric, 4)::text, ''), \
                COALESCE(round(r_depth::numeric, 4)::text, ''), \
                COALESCE(round(combined_score::numeric, 4)::text, ''), \
                COALESCE(long_ric, ''), long_action, \
                COALESCE(long_deadline_date::text, ''), COALESCE(long_exit_day::text, ''), \
                COALESCE(short_ric, ''), short_action, \
                COALESCE(short_deadline_date::text, ''), COALESCE(short_exit_day::text, ''), \
                COALESCE(lag_days::text, '') \
         FROM cme_roll.roll_daily \
         WHERE product = '{prod}' \
         ORDER BY trading_day"
    );
    let daily_rows = sources::psql(st, &daily_sql)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let opt_i64 = |s: &str| s.parse::<i64>().ok();
    let opt_f64 = |s: &str| s.parse::<f64>().ok();
    let opt_str = |s: &str| (!s.is_empty()).then(|| s.to_string());

    let daily: Vec<Value> = daily_rows
        .into_iter()
        .filter(|r| r.len() >= 27)
        .map(|r| {
            json!({
                "day": r[0],
                "mkt_c": opt_str(&r[1]),
                "mkt_ric": opt_str(&r[2]),
                "mkt_reason": r[3],
                "from_c": opt_str(&r[4]),
                "from_ric": opt_str(&r[5]),
                "cand_c": opt_str(&r[6]),
                "cand_ric": opt_str(&r[7]),
                "from_oi": opt_i64(&r[8]),
                "cand_oi": opt_i64(&r[9]),
                "from_vol": opt_i64(&r[10]),
                "cand_vol": opt_i64(&r[11]),
                "from_dep": opt_f64(&r[12]),
                "cand_dep": opt_f64(&r[13]),
                "r_oi": opt_f64(&r[14]),
                "r_vol": opt_f64(&r[15]),
                "r_dep": opt_f64(&r[16]),
                "score": opt_f64(&r[17]),
                "l_ric": opt_str(&r[18]),
                "l_act": r[19],
                "l_dl": opt_str(&r[20]),
                "l_exit": opt_str(&r[21]),
                "s_ric": opt_str(&r[22]),
                "s_act": r[23],
                "s_dl": opt_str(&r[24]),
                "s_exit": opt_str(&r[25]),
                "lag": opt_i64(&r[26]),
            })
        })
        .collect();

    let events_sql = format!(
        "SELECT track, effective_day::text, from_contract, from_ric, \
                COALESCE(to_contract, ''), COALESCE(to_ric, ''), trigger_reason, \
                COALESCE(round(combined_score::numeric, 4)::text, ''), \
                COALESCE(round(r_oi::numeric, 4)::text, ''), \
                COALESCE(round(r_volume::numeric, 4)::text, ''), \
                COALESCE(round(r_depth::numeric, 4)::text, ''), \
                COALESCE(from_oi::text, ''), COALESCE(to_oi::text, ''), \
                COALESCE(from_volume::text, ''), COALESCE(to_volume::text, ''), \
                COALESCE(round(from_depth::numeric, 2)::text, ''), \
                COALESCE(round(to_depth::numeric, 2)::text, ''), \
                COALESCE(deadline_date::text, ''), \
                COALESCE(days_before_deadline::text, ''), \
                summary_zh \
         FROM cme_roll.roll_events \
         WHERE product = '{prod}' \
         ORDER BY effective_day, track"
    );
    let event_rows = sources::psql(st, &events_sql)
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e))?;

    let events: Vec<Value> = event_rows
        .into_iter()
        .filter(|r| r.len() >= 20)
        .map(|r| {
            json!({
                "track": r[0],
                "day": r[1],
                "from_c": r[2],
                "from_ric": r[3],
                "to_c": opt_str(&r[4]),
                "to_ric": opt_str(&r[5]),
                "reason": r[6],
                "score": opt_f64(&r[7]),
                "r_oi": opt_f64(&r[8]),
                "r_vol": opt_f64(&r[9]),
                "r_dep": opt_f64(&r[10]),
                "from_oi": opt_i64(&r[11]),
                "to_oi": opt_i64(&r[12]),
                "from_vol": opt_i64(&r[13]),
                "to_vol": opt_i64(&r[14]),
                "from_dep": opt_f64(&r[15]),
                "to_dep": opt_f64(&r[16]),
                "deadline": opt_str(&r[17]),
                "days_before": opt_i64(&r[18]),
                "summary": r[19],
            })
        })
        .collect();

    let (lseg_names, ib_names, names_ready) = product_name_maps(st).await;
    let meta = lseg_names
        .get(&prod)
        .or_else(|| ib_names.get(&prod))
        .cloned()
        .unwrap_or_default();
    let has_vol_l2 = avail_stats
        .iter()
        .find(|s| s.0 == prod)
        .map(|s| s.2)
        .unwrap_or(false);
    let product_names: BTreeMap<String, Value> = avail_stats
        .iter()
        .map(|(p, _, _, _, _)| {
            let m = lseg_names
                .get(p)
                .or_else(|| ib_names.get(p))
                .cloned()
                .unwrap_or_default();
            (
                p.clone(),
                json!({ "name_cn": m.name_cn, "category": m.category, "exchange": m.exchange }),
            )
        })
        .collect();
    let available_meta: Vec<Value> = avail_stats
        .iter()
        .map(|(p, days, has_vl, long_evs, last_day)| {
            let m = lseg_names
                .get(p)
                .or_else(|| ib_names.get(p))
                .cloned()
                .unwrap_or_default();
            json!({
                "product": p,
                "exchange": m.exchange,
                "name_cn": m.name_cn,
                "category": m.category,
                "days": days,
                "has_vol_l2": has_vl,
                "long_events": long_evs,
                "last_day": last_day,
            })
        })
        .collect();

    let payload = json!({
        "product": prod,
        "exchange": meta.exchange,
        "name_cn": meta.name_cn,
        "category": meta.category,
        "has_vol_l2": has_vol_l2,
        "available_products": available_products,
        "product_names": product_names,
        "available_meta": available_meta,
        "days": daily.len(),
        "daily": daily,
        "events": events,
    });
    if names_ready {
        st.drill_cache
            .lock()
            .unwrap()
            .put(cache_key, payload.clone());
    }
    Ok(payload)
}

fn rule_families_json() -> Value {
    json!([
        {
            "id": "cbot_treasury_short",
            "group": "CBOT 中短期美债（2Y/3Y/5Y）",
            "products": ["TU (ZT)", "YR (Z3N)", "FV (ZF)"],
            "calendar": "多头 UsFed / 空头 CmeGlobex",
            "long_formula": "交割月首营业日前第 2 个营业日（首次意向日）",
            "long_time": "15:15",
            "short_formula": "交割月最后一个 CME 营业日（最后交易日）",
            "short_time": "12:01",
            "timezone": "America/Chicago",
            "verified": "100%（IBKR 6/6 + risk_days）",
            "settlement": "实物交割"
        },
        {
            "id": "cbot_treasury_long",
            "group": "CBOT 中长期美债（10Y/超长10Y/20Y/30Y/超长30Y）",
            "products": ["TY (ZN)", "TN (TN)", "ZP (TWE)", "US (ZB)", "AUL (UB)"],
            "calendar": "多头 UsFed / 空头 CmeGlobex",
            "long_formula": "交割月首营业日前第 2 个营业日（首次意向日）",
            "long_time": "15:15",
            "short_formula": "交割月最后营业日前第 7 个营业日（倒数第 8 个 CME 营业日）",
            "short_time": "12:01",
            "timezone": "America/Chicago",
            "verified": "100%（IBKR 15/15 + risk_days）",
            "settlement": "实物交割"
        },
        {
            "id": "cbot_grains",
            "group": "CBOT 谷物与油籽",
            "products": ["C (ZC)", "S (ZS)", "W (ZW)", "KW (KE)", "BO (ZL)", "SM (ZM)"],
            "calendar": "CmeGlobex",
            "long_formula": "交割月首营业日前第 2 个 CME 营业日（首次持仓日）",
            "long_time": "13:15（玉米 13:20）",
            "short_formula": "IBKR 双向统一取首次持仓日（保守风控口径）",
            "short_time": "13:15（玉米 13:20）",
            "timezone": "America/Chicago",
            "verified": "100%（IBKR 38/38）",
            "settlement": "实物交割"
        },
        {
            "id": "comex_metals",
            "group": "COMEX 贵金属与基本金属",
            "products": ["GC", "SI", "HG", "ALI"],
            "calendar": "多头 UsFed / 空头 CmeGlobex",
            "long_formula": "交割月首营业日前第 2 个营业日（首次持仓日）",
            "long_time": "16:00（ALI 14:30）",
            "short_formula": "交割月倒数第 3 个 CME 营业日（ALI 同 FPD）",
            "short_time": "GC 13:30 / SI 13:25 / HG 13:00",
            "timezone": "America/New_York",
            "verified": "100%（IBKR 48/48 + risk_days）",
            "settlement": "实物交割"
        },
        {
            "id": "nymex_cl",
            "group": "NYMEX WTI 原油",
            "products": ["CL"],
            "calendar": "CmeGlobex（含周六圣诞/独立日周五调休）",
            "long_formula": "交割月前月 25 日前第 3 个营业日（25 日非营业日取第 4 个）",
            "long_time": "14:00",
            "short_formula": "同多头（交割月前终止交易）",
            "short_time": "14:00",
            "timezone": "America/New_York",
            "verified": "100%（IBKR 12/12 + risk_days 96/96）",
            "settlement": "实物交割"
        },
        {
            "id": "nymex_products",
            "group": "NYMEX 成品油与天然气",
            "products": ["HO", "RB", "NG"],
            "calendar": "CmeGlobex",
            "long_formula": "HO/RB：前月最后营业日；NG：前月倒数第 3 个营业日",
            "long_time": "14:00",
            "short_formula": "同多头（交割月前终止交易）",
            "short_time": "14:00",
            "timezone": "America/New_York",
            "verified": "100%（IBKR 36/36）",
            "settlement": "实物交割"
        },
        {
            "id": "nymex_pm",
            "group": "NYMEX 铂金 / 钯金",
            "products": ["PL", "PA"],
            "calendar": "UsFed",
            "long_formula": "交割月首营业日前第 2 个营业日（首次持仓日）",
            "long_time": "16:00",
            "short_formula": "IBKR 双向统一取首次持仓日",
            "short_time": "16:00",
            "timezone": "America/New_York",
            "verified": "100%（IBKR 12/12）",
            "settlement": "实物交割"
        },
        {
            "id": "cme_fx",
            "group": "CME 主要外汇与新兴货币（12 品种）",
            "products": ["AD(6A)", "BP(6B)", "CD(6C)", "URO(6E)", "JY(6J)", "MP(6M)", "NE(6N)", "SF(6S)", "RA(6Z)", "NOKA", "PLZ", "SEKA"],
            "calendar": "UsFed",
            "long_formula": "交割月第 3 个周三前第 2 个营业日（加元 CD 为前 1 个营业日）",
            "long_time": "09:16",
            "short_formula": "同多头（最后交易日）",
            "short_time": "09:16",
            "timezone": "America/Chicago",
            "verified": "100%（IBKR 104/104 + risk_days）",
            "settlement": "实物交割"
        },
        {
            "id": "eurex_bonds",
            "group": "Eurex 欧洲国债（德/法/意）",
            "products": ["FGBS", "FGBM", "FGBL", "FGBX", "FOAT", "FBTP"],
            "calendar": "TARGET2（欧元区结算日历）",
            "long_formula": "交割月 10 日（非营业日顺延）前第 2 个 TARGET2 营业日",
            "long_time": "12:30",
            "short_formula": "同多头（最后交易日）",
            "short_time": "12:30",
            "timezone": "Europe/Berlin",
            "verified": "100%（IBKR 18/18）",
            "settlement": "实物交割"
        },
        {
            "id": "cme_equity_index",
            "group": "CME / CBOT 美股股指（现金结算）",
            "products": ["ES", "NQ", "RTY", "YM"],
            "calendar": "LSEG HRD + Databento GLBX.MDP3",
            "long_formula": "交割月第 3 个周五（非营业日提前），开盘 SOQ 现金结算",
            "long_time": "08:30",
            "short_formula": "同多头（最后交易时刻 08:30 CT）",
            "short_time": "08:30",
            "timezone": "America/Chicago",
            "verified": "100%（HRD 123 合约 + Databento 秒级校验）",
            "settlement": "现金结算"
        },
        {
            "id": "ibkr_global_live",
            "group": "其余全球实物品种（ICE / 蒙特利尔 / 大阪 / 马来 / 韩国 / 新加坡）",
            "products": ["CC/CT/KC/SB/DX/OJ/RS", "LGO/FLG/G/H/LSU/CFI2", "CGB/CGF/CGZ", "JGB", "FCPO", "KRW", "STF"],
            "calendar": "IBKR 每日实时同步（00:30 上海）",
            "long_formula": "在市与未来合约直接取 IBKR 精确到分钟的交易所截止 + 多头强平",
            "long_time": "按交易所当地时刻",
            "short_formula": "在市与未来合约直接取 IBKR 精确到分钟的空头截止 + 空头强平",
            "short_time": "按交易所当地时刻",
            "timezone": "19 家交易所已全部映射 IANA 时区",
            "verified": "实时每日自动校验（771 在市合约）",
            "settlement": "实物交割"
        },
        {
            "id": "hrd_cash_all",
            "group": "全市场其余现金交割品种（97 品种：CFE VIX / ASX / HKEX / SGX / B3 等）",
            "products": ["CFE VX* (51)", "Eurex 股指", "ICE Brent LCO", "HKEX/SGX/ASX/B3 等"],
            "calendar": "LSEG HRD Last Trading Day",
            "long_formula": "取 HRD Last Trading Day（标注 time_precision = date_only，零冲突）",
            "long_time": "date_only（按 00:00 保守处理）",
            "short_formula": "同多头（不编造未核对的具体停盘分钟）",
            "short_time": "date_only",
            "timezone": "未核对时刻留空",
            "verified": "3,090 合约已入库，75 条 HRD 冲突已跳过拦截",
            "settlement": "现金结算"
        }
    ])
}
