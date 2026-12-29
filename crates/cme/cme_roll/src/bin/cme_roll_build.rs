//! `cme-roll-build`: runs the three-layer ("三分法") CME roll engine over historical
//! `lseg_open_interest` + `cme_roll.daily_indicators` + `cme_roll.contract_deadlines`
//! (2020–present) and writes `cme_roll.roll_daily` and `cme_roll.roll_events` into PostgreSQL.
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use cme_roll::{
    calendar::trade_dates,
    contract::{all_verified_products, exchange_of_product, parse_ric, Month, CME_GROUP_PRODUCTS},
    deadlines::{
        load_deadlines_for_product, resolve_account_deadline, resolve_strategy_action_with_soft,
        strategy_exit_day, AccountDeadline, AccountPolicy, Direction, RollTrigger,
        SoftRollCandidate, SoftRollConfig, StrategyAction,
    },
    ibkr_delivery::{validate_schema_name, DEFAULT_DATABASE_URL, DEFAULT_SCHEMA},
    indicators::ExchangeSession,
    rule::{Activity, Calendar, Engine, Reason, RuleConfig},
};
use futures_util::TryStreamExt;
use sqlx::{postgres::PgPoolOptions, AssertSqlSafe, PgPool, Row};
use std::collections::{BTreeMap, HashMap};

const ROLL_HISTORY_SQL: &str = include_str!("../../sql/roll_history.sql");

/// Calendar days projected behind the last decided day (more than the soft window of any product).
const PROJECTED_DAYS: i64 = 30;

#[derive(Parser)]
#[command(
    about = "Build three-layer historical CME roll time series & event attribution into PostgreSQL cme_roll"
)]
struct Args {
    /// Start trading date.
    #[arg(long, default_value = "2020-01-02")]
    start: NaiveDate,
    /// Last trading date to write (daily runs: the last day whose data is complete).
    #[arg(long)]
    end: Option<NaiveDate>,
    /// Refuse to write a product whose `long_contract` would change on a day that is already published.
    #[arg(long)]
    keep_history: bool,
    /// Products to build (comma-separated; default: CME Group 53 products; use `--all` for all 91 verified global products).
    #[arg(long, value_delimiter = ',')]
    products: Vec<String>,
    /// Build all 91 verified global products (CME Group 53 + Non-CME 38).
    #[arg(long)]
    all: bool,
    /// Layer-1 combined score threshold.
    #[arg(long, default_value_t = 1.1)]
    threshold: f64,
    /// Layer-3 fixed safety exit buffer in full trading sessions before the account deadline.
    #[arg(long, default_value_t = 1)]
    buffer_sessions: usize,
    /// Layer-3 pre-deadline soft handoff window in trading sessions (0 disables soft handoff).
    #[arg(long, default_value_t = 3)]
    soft_window_sessions: usize,
    /// Layer-3 pre-deadline soft handoff minimum top-2 average indicator ratio (`top2_avg >= thr`).
    #[arg(long, default_value_t = 0.50)]
    soft_top2_threshold: f64,
    /// PostgreSQL URL.
    #[arg(long)]
    database_url: Option<String>,
    /// Target PostgreSQL schema (default: cme_roll).
    #[arg(long, default_value = DEFAULT_SCHEMA)]
    schema: String,
}

fn resolve_database_url(cli_url: Option<&str>) -> String {
    if let Some(u) = cli_url {
        return u.to_string();
    }
    for key in ["IBKR_DELIVERY_DATABASE_URL", "LSEG_OI_DATABASE_URL"] {
        if let Ok(u) = std::env::var(key) {
            if !u.trim().is_empty() {
                return u;
            }
        }
    }
    DEFAULT_DATABASE_URL.to_string()
}

fn reason_str(r: Reason) -> &'static str {
    match r {
        Reason::Seed => "seed",
        Reason::Hold => "hold",
        Reason::Oi => "oi",
        Reason::Score => "score",
        Reason::Guard => "guard",
        Reason::Expired => "expired",
        Reason::Blocked => "blocked",
    }
}

fn action_str(a: &StrategyAction) -> &'static str {
    match a {
        StrategyAction::Seed { .. } => "seed",
        StrategyAction::Flat => "flat",
        StrategyAction::Hold { .. } => "hold",
        StrategyAction::Roll {
            trigger: RollTrigger::MarketDominant,
            ..
        } => "roll_market",
        StrategyAction::Roll {
            trigger: RollTrigger::SoftWindow,
            ..
        } => "roll_window",
        StrategyAction::Roll {
            trigger: RollTrigger::DeadlineExit,
            ..
        } => "roll_deadline",
        StrategyAction::Flatten { .. } => "flatten",
        StrategyAction::BlockedMissingDeadline { .. } => "blocked",
    }
}

fn apply_action(cur: Option<Month>, a: &StrategyAction) -> Option<Month> {
    match *a {
        StrategyAction::Seed { contract } | StrategyAction::Hold { contract } => Some(contract),
        StrategyAction::Roll { to, .. } => Some(to),
        StrategyAction::Flatten { .. } | StrategyAction::Flat => None,
        StrategyAction::BlockedMissingDeadline { .. } => cur,
    }
}

/// Trade dates observed in `lseg_open_interest` for `product`: days whose total OI changed
/// (identical to `cme_roll_evidence::calendar`).
async fn load_calendar(pool: &PgPool, product: &str, from: NaiveDate) -> Result<Calendar> {
    let pattern = format!("^{product}[FGHJKMNQUVXZ][0-9]{{1,2}}$");
    let rows: Vec<(NaiveDate,)> = sqlx::query_as(
        "WITH v AS (
             SELECT ric, oi_date, (array_agg(open_interest ORDER BY first_published_ns DESC))[1] AS oi
             FROM lseg_open_interest.observations
             WHERE ric ~ $1 AND oi_date >= $2 GROUP BY 1, 2),
         t AS (SELECT oi_date, sum(oi) AS total FROM v GROUP BY 1),
         l AS (SELECT oi_date, total, lag(total) OVER (ORDER BY oi_date) AS prev FROM t)
         SELECT oi_date FROM l WHERE prev IS NULL OR total <> prev ORDER BY 1",
    )
    .bind(&pattern)
    .bind(from)
    .fetch_all(pool)
    .await?;
    Ok(Calendar(rows.into_iter().map(|(d,)| d).collect()))
}

struct DailyRec {
    trading_day: NaiveDate,
    market_contract: Option<String>,
    market_ric: Option<String>,
    market_reason: String,
    oi_date: Option<NaiveDate>,
    activity_date: Option<NaiveDate>,
    lag_days: Option<i32>,
    from_contract: Option<String>,
    from_ric: Option<String>,
    cand_contract: Option<String>,
    cand_ric: Option<String>,
    from_oi: Option<i64>,
    cand_oi: Option<i64>,
    from_volume: Option<i64>,
    cand_volume: Option<i64>,
    from_depth: Option<f64>,
    cand_depth: Option<f64>,
    r_oi: Option<f64>,
    r_volume: Option<f64>,
    r_depth: Option<f64>,
    combined_score: Option<f64>,
    long_contract: Option<String>,
    long_ric: Option<String>,
    long_action: String,
    long_deadline_date: Option<NaiveDate>,
    long_deadline_kind: Option<String>,
    long_exit_day: Option<NaiveDate>,
    short_contract: Option<String>,
    short_ric: Option<String>,
    short_action: String,
    short_deadline_date: Option<NaiveDate>,
    short_deadline_kind: Option<String>,
    short_exit_day: Option<NaiveDate>,
}

struct EventRec {
    track: &'static str,
    effective_day: NaiveDate,
    from_contract: String,
    from_ric: String,
    to_contract: Option<String>,
    to_ric: Option<String>,
    trigger_reason: String,
    combined_score: Option<f64>,
    r_oi: Option<f64>,
    r_volume: Option<f64>,
    r_depth: Option<f64>,
    from_oi: Option<i64>,
    to_oi: Option<i64>,
    from_volume: Option<i64>,
    to_volume: Option<i64>,
    from_depth: Option<f64>,
    to_depth: Option<f64>,
    deadline_date: Option<NaiveDate>,
    days_before_deadline: Option<i32>,
    summary_zh: String,
}

fn fmt_opt_f(v: Option<f64>, suffix: &str) -> String {
    match v {
        Some(x) => format!("{x:.2}{suffix}"),
        None => "—".to_string(),
    }
}

fn trading_days_between(cal: &Calendar, from_idx: usize, target_date: NaiveDate) -> Option<i32> {
    let target_idx = cal.0.partition_point(|d| *d < target_date);
    Some(target_idx as i32 - from_idx as i32)
}

async fn build_product(
    pool: &PgPool,
    schema: &str,
    product: &str,
    start: NaiveDate,
    end: Option<NaiveDate>,
    keep_history: bool,
    threshold: f64,
    buffer_sessions: usize,
    soft_cfg: SoftRollConfig,
) -> Result<(usize, usize)> {
    let warm = start - chrono::Duration::days(14);
    let mut cal = load_calendar(pool, product, warm).await?;
    if cal.0.is_empty() {
        log::warn!("{product}: no OI calendar dates; skipping");
        return Ok((0, 0));
    }

    let last = *cal.0.last().unwrap();
    if CME_GROUP_PRODUCTS.iter().any(|(p, _)| *p == product) {
        let until = last.max(end.unwrap_or(last)) + chrono::Duration::days(PROJECTED_DAYS);
        let session = ExchangeSession::for_product(product, "cme");
        let mut days = trade_dates(&cal.0, until);
        days.retain(|d| session.is_trade_date(*d));
        let carried: Vec<String> = days
            .iter()
            .filter(|d| **d >= start && **d < last && cal.index_of(**d).is_none())
            .map(|d| d.to_string())
            .collect();
        if !carried.is_empty() {
            log::info!(
                "{product}: {} regular days without new OI, newest: {}",
                carried.len(),
                carried[carried.len().saturating_sub(5)..].join(" ")
            );
        }
        cal.0 = days;
    }
    // Days with a decision; the days behind them only serve the deadline arithmetic.
    let decided = cal.0.partition_point(|d| *d <= end.unwrap_or(last));

    // Load Layer-2 deadlines from PostgreSQL cme_roll.contract_deadlines.
    let raw_deadlines = load_deadlines_for_product(pool, schema, product).await?;
    let policy = AccountPolicy::default();
    let mut long_dls: BTreeMap<Month, AccountDeadline> = BTreeMap::new();
    let mut short_dls: BTreeMap<Month, AccountDeadline> = BTreeMap::new();
    let months_seen: Vec<Month> = raw_deadlines.iter().map(|r| r.contract_month).collect();
    for m in months_seen {
        if let std::collections::btree_map::Entry::Vacant(ent) = long_dls.entry(m) {
            if let Some(dl) = resolve_account_deadline(&raw_deadlines, m, Direction::Long, &policy)
            {
                ent.insert(dl);
            }
        }
        if let std::collections::btree_map::Entry::Vacant(ent) = short_dls.entry(m) {
            if let Some(dl) = resolve_account_deadline(&raw_deadlines, m, Direction::Short, &policy)
            {
                ent.insert(dl);
            }
        }
    }

    // Load daily_indicators if present for this product.
    let mut activity: BTreeMap<NaiveDate, Vec<(Month, Activity)>> = BTreeMap::new();
    let ind_rows: Vec<(String, NaiveDate, i64, Option<f64>)> = sqlx::query_as(
        "SELECT contract_month, trade_date, volume, depth_twa FROM cme_roll.daily_indicators
         WHERE product = $1 AND trade_date >= $2",
    )
    .bind(product)
    .bind(warm)
    .fetch_all(pool)
    .await?;
    let has_indicators = !ind_rows.is_empty();
    for (m, d, v, dep) in ind_rows {
        activity.entry(d).or_default().push((
            Month::parse(&m)?,
            Activity {
                volume: v.max(0) as u64,
                depth: dep,
            },
        ));
    }

    let mut cfg = RuleConfig::market_dominant();
    cfg.threshold = threshold;
    cfg.indicators = true; // Geometric mean naturally falls back to OI alone when activity is empty!
    cfg.next_only = product == "CL";
    let mut engine = Engine::new(product, cfg.clone());

    let session =
        ExchangeSession::for_product(product, exchange_of_product(product).unwrap_or("cme"));

    let pattern = format!("^{product}[FGHJKMNQUVXZ][0-9]{{1,2}}$");
    let oi_sql = if product == "KS" {
        // KRX broadcasts intraday OI ticks every ~10 s; keep the latest value per UTC hour so
        // daily causal cutoffs are preserved without streaming millions of redundant ticks.
        "SELECT ric, oi_date, open_interest, first_published_ns
         FROM (
           SELECT DISTINCT ON (ric, oi_date, first_published_ns / 3600000000000)
                  ric, oi_date, open_interest, first_published_ns
           FROM lseg_open_interest.observations
           WHERE ric ~ $1 AND oi_date >= $2
           ORDER BY ric, oi_date, first_published_ns / 3600000000000, first_published_ns DESC
         ) s
         ORDER BY first_published_ns"
    } else {
        "SELECT ric, oi_date, open_interest, first_published_ns
         FROM lseg_open_interest.observations
         WHERE ric ~ $1 AND oi_date >= $2
         ORDER BY first_published_ns"
    };
    let mut oi_stream = sqlx::query(oi_sql).bind(&pattern).bind(warm).fetch(pool);

    let mut fed_until: Option<NaiveDate> = None;
    let mut pending: Option<(String, NaiveDate, i64, i64)> = None;
    let mut held_long: Option<Month> = None;
    let mut held_short: Option<Month> = None;
    let mut daily_recs: Vec<DailyRec> = Vec::new();
    let mut events: Vec<EventRec> = Vec::new();

    let first = cal.0.partition_point(|d| *d < start);
    for e_idx in first..decided {
        let e = cal.0[e_idx];
        let cutoff = session.cutoff_ns(e, cfg.cutoff_minutes);

        // Feed finished trade-date activity strictly before E.
        let from_bound = fed_until.map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        for (d, list) in activity.range((from_bound, std::ops::Bound::Excluded(e))) {
            for (m, a) in list {
                engine.observe_activity(*m, *d, *a);
            }
            fed_until = Some(*d);
        }

        // Feed OI published on or before 16:55 CT cutoff.
        loop {
            if pending.is_none() {
                pending = match oi_stream.try_next().await? {
                    Some(r) => Some((r.try_get(0)?, r.try_get(1)?, r.try_get(2)?, r.try_get(3)?)),
                    None => break,
                };
            }
            let (ric, oi_date, val, published) = pending.as_ref().unwrap();
            if *published > cutoff {
                break;
            }
            let is_copy = cal.index_of(*oi_date).is_none()
                && *oi_date >= cal.0[0]
                && oi_date <= cal.0.last().unwrap();
            if !is_copy {
                if let Some(m) = parse_ric(product, ric, Month::of(*oi_date)) {
                    engine.observe(m, *oi_date, *val);
                }
            }
            pending = None;
        }

        // Layer 1: pure market dominant decision.
        let mkt_before = engine.current();
        let dec = engine.decide_market(&cal, e_idx);

        // Extract raw values for the compared pair (mkt_before vs best candidate).
        let cand_month = dec
            .score
            .map(|s| s.month)
            .or_else(|| dec.best.map(|(m, _)| m));
        let from_oi = mkt_before.and_then(|m| dec.oi_date.and_then(|d| engine.oi_at(m, d)));
        let cand_oi = cand_month.and_then(|m| dec.oi_date.and_then(|d| engine.oi_at(m, d)));
        let from_act =
            mkt_before.and_then(|m| dec.activity_date.and_then(|d| engine.activity_at(m, d)));
        let cand_act =
            cand_month.and_then(|m| dec.activity_date.and_then(|d| engine.activity_at(m, d)));

        let r_oi = dec.score.and_then(|s| s.oi);
        let r_volume = dec.score.and_then(|s| s.volume);
        let r_depth = dec.score.and_then(|s| s.depth);
        let combined_score = dec.score.map(|s| s.score);

        // Unified overlay roll rule: normal Score > 1.10 + deadline redline + 3-day soft window (Top2Geo >= 0.50).
        let long_before = held_long;
        let long_soft_cand = if soft_cfg.window_sessions > 0 {
            held_long.and_then(|cur| {
                engine.best_soft_candidate(cur, e, |m| {
                    long_dls
                        .get(&m)
                        .and_then(|dl| strategy_exit_day(&cal, dl, buffer_sessions))
                        .is_some_and(|ex| e < ex)
                })
            })
        } else {
            None
        };
        let long_act = resolve_strategy_action_with_soft(
            e,
            &cal,
            held_long,
            dec.contract,
            long_soft_cand.map(|c| SoftRollCandidate {
                contract: c.month,
                top2_avg: c.top2_avg,
            }),
            &long_dls,
            buffer_sessions,
            soft_cfg,
        );
        held_long = apply_action(held_long, &long_act);

        let short_before = held_short;
        let short_soft_cand = if soft_cfg.window_sessions > 0 {
            held_short.and_then(|cur| {
                engine.best_soft_candidate(cur, e, |m| {
                    short_dls
                        .get(&m)
                        .and_then(|dl| strategy_exit_day(&cal, dl, buffer_sessions))
                        .is_some_and(|ex| e < ex)
                })
            })
        } else {
            None
        };
        let short_act = resolve_strategy_action_with_soft(
            e,
            &cal,
            held_short,
            dec.contract,
            short_soft_cand.map(|c| SoftRollCandidate {
                contract: c.month,
                top2_avg: c.top2_avg,
            }),
            &short_dls,
            buffer_sessions,
            soft_cfg,
        );
        held_short = apply_action(held_short, &short_act);

        // Emit strategy_long & strategy_short roll/flatten events.
        for (track, before_opt, act, soft_cand_opt, dls, label) in [
            (
                "strategy_long",
                long_before,
                &long_act,
                long_soft_cand,
                &long_dls,
                "多头",
            ),
            (
                "strategy_short",
                short_before,
                &short_act,
                short_soft_cand,
                &short_dls,
                "空头",
            ),
        ] {
            match act {
                StrategyAction::Roll { from, to, trigger } => {
                    let dl = dls.get(from);
                    let dl_date = dl.map(|d| d.deadline_local.date());
                    let days_before = dl_date.and_then(|dd| trading_days_between(&cal, e_idx, dd));
                    let (
                        ev_score,
                        ev_r_oi,
                        ev_r_vol,
                        ev_r_dep,
                        ev_from_oi,
                        ev_to_oi,
                        ev_from_act,
                        ev_to_act,
                    ) = if matches!(trigger, RollTrigger::SoftWindow) {
                        if let Some(sc) = soft_cand_opt {
                            (
                                sc.score,
                                sc.oi,
                                sc.volume,
                                sc.depth,
                                sc.oi_date.and_then(|d| engine.oi_at(*from, d)),
                                sc.oi_date.and_then(|d| engine.oi_at(*to, d)),
                                sc.activity_date.and_then(|d| engine.activity_at(*from, d)),
                                sc.activity_date.and_then(|d| engine.activity_at(*to, d)),
                            )
                        } else {
                            (
                                combined_score,
                                r_oi,
                                r_volume,
                                r_depth,
                                from_oi,
                                cand_oi,
                                from_act,
                                cand_act,
                            )
                        }
                    } else {
                        (
                            combined_score,
                            r_oi,
                            r_volume,
                            r_depth,
                            from_oi,
                            cand_oi,
                            from_act,
                            cand_act,
                        )
                    };
                    let summary_zh = match trigger {
                        RollTrigger::MarketDominant => format!(
                            "{label}跟随层1自然换月：综合分 {}（OI {} · 量 {} · L2 {}）{}",
                            fmt_opt_f(ev_score, ""),
                            fmt_opt_f(ev_r_oi, "×"),
                            fmt_opt_f(ev_r_vol, "×"),
                            fmt_opt_f(ev_r_dep, "×"),
                            days_before
                                .map(|n| format!("，距{label}红线 {n} 交易日"))
                                .unwrap_or_default()
                        ),
                        RollTrigger::SoftWindow => {
                            let t2 = soft_cand_opt.map(|c| c.top2_avg);
                            format!(
                                "{label}进入红线前 {} 日软切窗口{}，Top2均值 {} ≥ {:.2}×（OI {} · 量 {} · L2 {}）平滑切往 {}",
                                soft_cfg.window_sessions,
                                days_before
                                    .map(|n| format!("（距{label}红线 {n} 交易日）"))
                                    .unwrap_or_default(),
                                fmt_opt_f(t2, "×"),
                                soft_cfg.top2_threshold,
                                fmt_opt_f(ev_r_oi, "×"),
                                fmt_opt_f(ev_r_vol, "×"),
                                fmt_opt_f(ev_r_dep, "×"),
                                to.ric(product),
                            )
                        }
                        RollTrigger::DeadlineExit => format!(
                            "{label}到达层3安全退出日（红线前 {buffer_sessions} 交易时段），切往安全远月 {}（当日综合分 {}）",
                            to.ric(product),
                            fmt_opt_f(ev_score, "")
                        ),
                    };
                    events.push(EventRec {
                        track,
                        effective_day: e,
                        from_contract: from.to_string(),
                        from_ric: from.ric(product),
                        to_contract: Some(to.to_string()),
                        to_ric: Some(to.ric(product)),
                        trigger_reason: action_str(act).to_string(),
                        combined_score: ev_score,
                        r_oi: ev_r_oi,
                        r_volume: ev_r_vol,
                        r_depth: ev_r_dep,
                        from_oi: ev_from_oi,
                        to_oi: ev_to_oi,
                        from_volume: ev_from_act.map(|a| a.volume as i64),
                        to_volume: ev_to_act.map(|a| a.volume as i64),
                        from_depth: ev_from_act.and_then(|a| a.depth),
                        to_depth: ev_to_act.and_then(|a| a.depth),
                        deadline_date: dl_date,
                        days_before_deadline: days_before,
                        summary_zh,
                    });
                }
                StrategyAction::Flatten {
                    contract,
                    exit_day,
                    deadline,
                } => {
                    let dl_date = deadline.deadline_local.date();
                    let days_before = trading_days_between(&cal, e_idx, dl_date);
                    let t2_str = soft_cand_opt
                        .map(|c| {
                            format!(
                                "，Top2均值 {:.2}× < {:.2}×",
                                c.top2_avg, soft_cfg.top2_threshold
                            )
                        })
                        .unwrap_or_default();
                    let summary_zh = format!(
                        "{label}到达退出日 {exit_day}（红线 {dl_date} 前 {buffer_sessions} 交易时段），层1未切出（综合分 {}{}）→ 强制平仓空仓",
                        fmt_opt_f(combined_score, ""),
                        t2_str
                    );
                    events.push(EventRec {
                        track,
                        effective_day: e,
                        from_contract: contract.to_string(),
                        from_ric: contract.ric(product),
                        to_contract: None,
                        to_ric: None,
                        trigger_reason: "flatten".to_string(),
                        combined_score,
                        r_oi,
                        r_volume,
                        r_depth,
                        from_oi,
                        to_oi: cand_oi,
                        from_volume: from_act.map(|a| a.volume as i64),
                        to_volume: cand_act.map(|a| a.volume as i64),
                        from_depth: from_act.and_then(|a| a.depth),
                        to_depth: cand_act.and_then(|a| a.depth),
                        deadline_date: Some(dl_date),
                        days_before_deadline: days_before,
                        summary_zh,
                    });
                }
                StrategyAction::Seed { contract } if before_opt.is_none() && e_idx > first => {
                    // Re-entry after a Flatten period once Layer 1 has moved to a safe new contract.
                    let dl_date = dls.get(contract).map(|d| d.deadline_local.date());
                    let days_before = dl_date.and_then(|dd| trading_days_between(&cal, e_idx, dd));
                    events.push(EventRec {
                        track,
                        effective_day: e,
                        from_contract: "FLAT".into(),
                        from_ric: "FLAT".into(),
                        to_contract: Some(contract.to_string()),
                        to_ric: Some(contract.ric(product)),
                        trigger_reason: "reenter".into(),
                        combined_score,
                        r_oi,
                        r_volume,
                        r_depth,
                        from_oi,
                        to_oi: cand_oi,
                        from_volume: from_act.map(|a| a.volume as i64),
                        to_volume: cand_act.map(|a| a.volume as i64),
                        from_depth: from_act.and_then(|a| a.depth),
                        to_depth: cand_act.and_then(|a| a.depth),
                        deadline_date: dl_date,
                        days_before_deadline: days_before,
                        summary_zh: format!(
                            "{label}空仓后层1已切至安全新主力 {}，重新入场",
                            contract.ric(product)
                        ),
                    });
                }
                _ => {}
            }
        }

        let long_dl_cur = held_long.and_then(|m| long_dls.get(&m));
        let short_dl_cur = held_short.and_then(|m| short_dls.get(&m));

        daily_recs.push(DailyRec {
            trading_day: e,
            market_contract: dec.contract.map(|m| m.to_string()),
            market_ric: dec.contract.map(|m| m.ric(product)),
            market_reason: reason_str(dec.reason).to_string(),
            oi_date: dec.oi_date,
            activity_date: dec.activity_date,
            lag_days: dec.lag.map(|l| l as i32),
            from_contract: mkt_before.map(|m| m.to_string()),
            from_ric: mkt_before.map(|m| m.ric(product)),
            cand_contract: cand_month.map(|m| m.to_string()),
            cand_ric: cand_month.map(|m| m.ric(product)),
            from_oi,
            cand_oi,
            from_volume: from_act.map(|a| a.volume as i64),
            cand_volume: cand_act.map(|a| a.volume as i64),
            from_depth: from_act.and_then(|a| a.depth),
            cand_depth: cand_act.and_then(|a| a.depth),
            r_oi,
            r_volume,
            r_depth,
            combined_score,
            long_contract: held_long.map(|m| m.to_string()),
            long_ric: held_long.map(|m| m.ric(product)),
            long_action: action_str(&long_act).to_string(),
            long_deadline_date: long_dl_cur.map(|d| d.deadline_local.date()),
            long_deadline_kind: long_dl_cur.map(|d| d.constraint_kind.as_str().to_string()),
            long_exit_day: long_dl_cur.and_then(|d| strategy_exit_day(&cal, d, buffer_sessions)),
            short_contract: held_short.map(|m| m.to_string()),
            short_ric: held_short.map(|m| m.ric(product)),
            short_action: action_str(&short_act).to_string(),
            short_deadline_date: short_dl_cur.map(|d| d.deadline_local.date()),
            short_deadline_kind: short_dl_cur.map(|d| d.constraint_kind.as_str().to_string()),
            short_exit_day: short_dl_cur.and_then(|d| strategy_exit_day(&cal, d, buffer_sessions)),
        });
    }

    // Write atomically per product.
    let mut tx = pool.begin().await?;
    if keep_history {
        let old: Vec<(NaiveDate, Option<String>)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT trading_day, long_contract FROM {schema}.roll_daily WHERE product = $1 ORDER BY 1"
        )))
        .bind(product)
        .fetch_all(&mut *tx)
        .await?;
        let new: BTreeMap<NaiveDate, &Option<String>> = daily_recs
            .iter()
            .map(|r| (r.trading_day, &r.long_contract))
            .collect();
        let changed: Vec<String> = old
            .iter()
            .filter(|(d, c)| new.get(d) != Some(&c))
            .map(|(d, c)| {
                let show = |c: &Option<String>| c.clone().unwrap_or_else(|| "flat".into());
                let now = new.get(d).map_or("no row".to_string(), |c| show(c));
                format!("{d} {}->{now}", show(c))
            })
            .collect();
        if !changed.is_empty() {
            bail!(
                "HISTORY-CHANGED {product} {} days: {}",
                changed.len(),
                changed[..changed.len().min(10)].join(", ")
            );
        }
    }
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM {schema}.roll_daily WHERE product = $1"
    )))
    .bind(product)
    .execute(&mut *tx)
    .await?;
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM {schema}.roll_events WHERE product = $1"
    )))
    .bind(product)
    .execute(&mut *tx)
    .await?;

    let ins_daily = format!(
        "INSERT INTO {schema}.roll_daily ( \
            product, trading_day, market_contract, market_ric, market_reason, \
            oi_date, activity_date, lag_days, \
            from_contract, from_ric, cand_contract, cand_ric, \
            from_oi, cand_oi, from_volume, cand_volume, from_depth, cand_depth, \
            r_oi, r_volume, r_depth, combined_score, \
            long_contract, long_ric, long_action, long_deadline_date, long_deadline_kind, long_exit_day, \
            short_contract, short_ric, short_action, short_deadline_date, short_deadline_kind, short_exit_day, \
            buffer_sessions \
         ) VALUES ( \
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22, \
            $23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35 \
         )"
    );
    for r in &daily_recs {
        sqlx::query(AssertSqlSafe(ins_daily.clone()))
            .bind(product)
            .bind(r.trading_day)
            .bind(&r.market_contract)
            .bind(&r.market_ric)
            .bind(&r.market_reason)
            .bind(r.oi_date)
            .bind(r.activity_date)
            .bind(r.lag_days)
            .bind(&r.from_contract)
            .bind(&r.from_ric)
            .bind(&r.cand_contract)
            .bind(&r.cand_ric)
            .bind(r.from_oi)
            .bind(r.cand_oi)
            .bind(r.from_volume)
            .bind(r.cand_volume)
            .bind(r.from_depth)
            .bind(r.cand_depth)
            .bind(r.r_oi)
            .bind(r.r_volume)
            .bind(r.r_depth)
            .bind(r.combined_score)
            .bind(&r.long_contract)
            .bind(&r.long_ric)
            .bind(&r.long_action)
            .bind(r.long_deadline_date)
            .bind(&r.long_deadline_kind)
            .bind(r.long_exit_day)
            .bind(&r.short_contract)
            .bind(&r.short_ric)
            .bind(&r.short_action)
            .bind(r.short_deadline_date)
            .bind(&r.short_deadline_kind)
            .bind(r.short_exit_day)
            .bind(buffer_sessions as i32)
            .execute(&mut *tx)
            .await?;
    }

    let ins_event = format!(
        "INSERT INTO {schema}.roll_events ( \
            product, track, effective_day, from_contract, from_ric, to_contract, to_ric, \
            trigger_reason, combined_score, r_oi, r_volume, r_depth, \
            from_oi, to_oi, from_volume, to_volume, from_depth, to_depth, \
            deadline_date, days_before_deadline, summary_zh \
         ) VALUES ( \
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21 \
         )"
    );
    for ev in &events {
        sqlx::query(AssertSqlSafe(ins_event.clone()))
            .bind(product)
            .bind(ev.track)
            .bind(ev.effective_day)
            .bind(&ev.from_contract)
            .bind(&ev.from_ric)
            .bind(&ev.to_contract)
            .bind(&ev.to_ric)
            .bind(&ev.trigger_reason)
            .bind(ev.combined_score)
            .bind(ev.r_oi)
            .bind(ev.r_volume)
            .bind(ev.r_depth)
            .bind(ev.from_oi)
            .bind(ev.to_oi)
            .bind(ev.from_volume)
            .bind(ev.to_volume)
            .bind(ev.from_depth)
            .bind(ev.to_depth)
            .bind(ev.deadline_date)
            .bind(ev.days_before_deadline)
            .bind(&ev.summary_zh)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;

    let mut counts: HashMap<&str, usize> = HashMap::new();
    for ev in &events {
        *counts.entry(ev.track).or_default() += 1;
    }
    log::info!(
        "{product}: {} days, events={:?} (indicators={has_indicators})",
        daily_recs.len(),
        counts
    );
    Ok((daily_recs.len(), events.len()))
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();
    validate_schema_name(&args.schema)?;

    let db_url = resolve_database_url(args.database_url.as_deref());
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&db_url)
        .await
        .context("connect to PostgreSQL market_metadata")?;

    let ddl = if args.schema == DEFAULT_SCHEMA {
        ROLL_HISTORY_SQL.to_string()
    } else {
        ROLL_HISTORY_SQL
            .replace(
                "CREATE SCHEMA IF NOT EXISTS cme_roll",
                &format!("CREATE SCHEMA IF NOT EXISTS {}", args.schema),
            )
            .replace("cme_roll.", &format!("{}.", args.schema))
    };
    sqlx::raw_sql(AssertSqlSafe(ddl)).execute(&pool).await?;

    let targets: Vec<String> = if !args.products.is_empty() {
        args.products.clone()
    } else if args.all {
        all_verified_products()
            .into_iter()
            .map(|(p, _)| p.to_string())
            .collect()
    } else {
        CME_GROUP_PRODUCTS
            .iter()
            .map(|(p, _)| (*p).to_string())
            .collect()
    };

    let soft_cfg = SoftRollConfig {
        window_sessions: args.soft_window_sessions,
        top2_threshold: args.soft_top2_threshold,
    };
    let mut total_days = 0usize;
    let mut total_events = 0usize;
    let mut refused = Vec::new();
    for prod in &targets {
        let built = build_product(
            &pool,
            &args.schema,
            prod,
            args.start,
            args.end,
            args.keep_history,
            args.threshold,
            args.buffer_sessions,
            soft_cfg,
        )
        .await;
        let (d, ev) = match built {
            Err(e) if e.to_string().starts_with("HISTORY-CHANGED") => {
                eprintln!("{e}");
                refused.push(prod.clone());
                continue;
            }
            r => r?,
        };
        total_days += d;
        total_events += ev;
    }
    println!(
        "{}",
        serde_json::json!({
            "products": targets.len(),
            "total_days": total_days,
            "total_events": total_events,
            "threshold": args.threshold,
            "buffer_sessions": args.buffer_sessions,
            "soft_window_sessions": args.soft_window_sessions,
            "soft_top2_threshold": args.soft_top2_threshold,
        })
    );
    if !refused.is_empty() {
        bail!("history changed, not written: {}", refused.join(","));
    }
    Ok(())
}
