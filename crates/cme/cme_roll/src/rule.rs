//! The unified CME dominant rule (docs/cme_roll.md), as a pure day-by-day engine.
//!
//! For trading day E the decision cutoff is `session_open(E) - 5 min`, with
//! `session_open(E)` = 17:00 America/Chicago on the calendar day before E. The caller feeds
//! every OI observation published at or before the cutoff (`observe`) and then calls
//! `decide`; nothing later can reach a decision. Each contract's value is compared on one
//! common trade date D*: the latest date the current dominant has a published value for.
//!
//! - **OI switch:** a later, deadline-safe contract with OI(D*) > threshold x current OI(D*)
//!   becomes dominant on E (largest OI; tie -> nearer month). Only later months; never back.
//! - **Deadline guard:** from the trading day `guard_days` before the current contract's risk
//!   day, the largest-OI later safe contract takes over without the threshold.
//! - **v2, three indicators** (`RuleConfig::indicators`, docs/cme_roll.md section 1A): instead of
//!   the OI alone, each later safe contract gets the geometric mean of its candidate/current
//!   ratios of OI (on D*), volume and L2 depth (on the latest trade date the current dominant
//!   has activity for, fed by `observe_activity` before the cutoff). A ratio counts only when
//!   both sides have the value and the current one is positive. The highest score above the
//!   threshold switches (`Score`); the guard takes the highest score, or the largest OI when
//!   no candidate has any ratio.
use crate::contract::Month;
use crate::risk::RiskTable;
use chrono::{Duration, NaiveDate, NaiveTime, TimeZone};
use chrono_tz::America::Chicago;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};

#[derive(Clone, Debug)]
pub struct RuleConfig {
    pub threshold: f64,
    pub guard_days: usize,
    /// When true, enforce the legacy coupled deadline guard inside the dominant engine.
    /// In the three-layer architecture ("三分法"), Layer 1 market dominant sets this to
    /// `false` (see `RuleConfig::market_dominant()`), and deadlines are enforced in Layer 2/3.
    pub guard: bool,
    /// When true, contracts without a risk-day entry are excluded from candidates.
    /// Kept true for legacy/counterfactual `cme_roll_evidence` parity; set to `false` in
    /// `RuleConfig::market_dominant()` so Layer 1 works across all 188+ products with no risk table.
    pub require_risk_day: bool,
    /// Minutes before the session open at which the decision is taken.
    pub cutoff_minutes: i64,
    /// Without the guard: a current contract whose latest value is older than this many
    /// trading days is treated as gone (expired) and replaced.
    pub stale_days: usize,
    /// Only the next listed later month is a candidate (instead of the largest-OI later
    /// month). For CL, whose December contracts carry OI as large as the front month but trade about a tenth as much (docs/cme_roll.md section 4).
    pub next_only: bool,
    /// v2: OI, volume and L2 depth together (geometric mean of the ratios).
    pub indicators: bool,
}

impl Default for RuleConfig {
    fn default() -> Self {
        Self {
            threshold: 1.1,
            guard_days: 1,
            guard: true,
            require_risk_day: true,
            cutoff_minutes: 5,
            stale_days: 5,
            next_only: false,
            indicators: false,
        }
    }
}

impl RuleConfig {
    /// Layer-1 pure market dominant config ("三分法"): three-indicator v2 geometric mean
    /// (> 1.1x, forward-only) with deadline guard stripped out so any product can run
    /// without a risk-day table.
    pub fn market_dominant() -> Self {
        Self {
            threshold: 1.1,
            guard_days: 0,
            guard: false,
            require_risk_day: false,
            cutoff_minutes: 5,
            stale_days: 5,
            next_only: false,
            indicators: true,
        }
    }
}

/// Trading days, ascending.
#[derive(Clone, Debug)]
pub struct Calendar(pub Vec<NaiveDate>);

impl Calendar {
    pub fn index_of(&self, d: NaiveDate) -> Option<usize> {
        self.0.binary_search(&d).ok()
    }
    /// The `n`-th trading day strictly before `d` (n >= 1).
    pub fn nth_before(&self, d: NaiveDate, n: usize) -> Option<NaiveDate> {
        let idx = self.0.partition_point(|x| *x < d);
        (n >= 1 && idx >= n).then(|| self.0[idx - n])
    }
}

/// 17:00 America/Chicago on the calendar day before trading day `e`, as UTC ns.
pub fn session_open_ns(e: NaiveDate) -> i64 {
    let local = (e - Duration::days(1)).and_time(NaiveTime::from_hms_opt(17, 0, 0).unwrap());
    Chicago
        .from_local_datetime(&local)
        .single()
        .expect("17:00 Chicago is never ambiguous")
        .timestamp_nanos_opt()
        .unwrap()
}

pub fn cutoff_ns(cfg: &RuleConfig, e: NaiveDate) -> i64 {
    session_open_ns(e) - cfg.cutoff_minutes * 60_000_000_000
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// First day: largest OI among safe contracts.
    Seed,
    Hold,
    /// OI of a later contract exceeded threshold x current.
    Oi,
    /// v2: the combined score of a later contract exceeded the threshold.
    Score,
    /// Deadline guard reached.
    Guard,
    /// Counterfactual path only: the current contract stopped publishing (expired).
    Expired,
    /// The guard is reached but no later safe contract has a value: no switch possible.
    Blocked,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Decision {
    pub day: NaiveDate,
    pub contract: Option<Month>,
    pub reason: Reason,
    /// Common trade date the comparison used.
    pub oi_date: Option<NaiveDate>,
    /// Trading days from `oi_date` to the decided day (2 when nothing is missing).
    pub lag: Option<usize>,
    pub current_oi: Option<i64>,
    pub best: Option<(Month, i64)>,
    /// v2: trade date of the volume / depth comparison.
    pub activity_date: Option<NaiveDate>,
    /// v2: the best-scoring later contract, its score and its ratios (OI, volume, depth).
    pub score: Option<Scored>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Scored {
    pub month: Month,
    pub score: f64,
    pub oi: Option<f64>,
    pub volume: Option<f64>,
    pub depth: Option<f64>,
}

/// Candidate evaluated by the Layer-3 pre-deadline soft handoff window (`top2_avg >= 0.50`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SoftCandidate {
    pub month: Month,
    pub top2_avg: f64,
    pub score: Option<f64>,
    pub oi: Option<f64>,
    pub volume: Option<f64>,
    pub depth: Option<f64>,
    pub oi_date: Option<NaiveDate>,
    pub activity_date: Option<NaiveDate>,
}

/// One trade date of a contract: volume and L2 top-5 depth (None: no L2 that day).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Activity {
    pub volume: u64,
    pub depth: Option<f64>,
}

fn ratio(c: Option<f64>, p: Option<f64>) -> Option<f64> {
    match (c, p) {
        (Some(c), Some(p)) if p > 0.0 => Some(c / p),
        _ => None,
    }
}

/// Geometric mean of the ratios present; None when none is.
pub fn geometric_mean(ratios: &[Option<f64>]) -> Option<f64> {
    let r: Vec<f64> = ratios.iter().flatten().copied().collect();
    if r.is_empty() {
        return None;
    }
    if r.iter().any(|x| *x <= 0.0) {
        return Some(0.0);
    }
    Some((r.iter().map(|x| x.ln()).sum::<f64>() / r.len() as f64).exp())
}

/// Geometric mean of the largest `min(2, k)` finite ratios present; `None` when none is.
///
/// Used by the Layer-3 pre-deadline soft handoff window (`DL - 3d ..= DL - 1d`):
/// - When all 3 indicators (`OI`, `Vol`, `L2`) exist (`k = 3`), drops the single weakest lagging
///   metric and takes `sqrt(v_1 * v_2)` of the top 2.
/// - When 2 indicators exist (`k = 2`, early history without L2), takes `sqrt(v_1 * v_2)`.
/// - When 1 indicator exists (`k = 1`), returns `v_1`.
/// - When `k >= 2`, requires the 2nd-largest ratio `v_2 >= 0.20` (returning `0.0` otherwise) so a
///   single passive-L2 quote spike on a zero-OI/zero-volume far contract (e.g. `NQU25` with
///   `OI=0.001, Vol=0.000, L2=1.76`) can NEVER beat the real next contract or trigger a roll.
pub fn top2_avg(ratios: &[Option<f64>]) -> Option<f64> {
    let mut r: Vec<f64> = ratios
        .iter()
        .flatten()
        .copied()
        .filter(|x| x.is_finite())
        .collect();
    if r.is_empty() {
        return None;
    }
    r.sort_by(|a, b| b.total_cmp(a));
    if r.len() == 1 {
        return Some(r[0].max(0.0));
    }
    let (v1, v2) = (r[0], r[1]);
    if v1 <= 0.0 || v2 < 0.20 {
        return Some(0.0);
    }
    Some((v1 * v2).sqrt())
}

pub struct Engine {
    cfg: RuleConfig,
    product: String,
    /// Latest published value per (contract, trade date); only recent dates are kept.
    known: HashMap<Month, BTreeMap<NaiveDate, i64>>,
    /// v2: volume and depth per (contract, trade date); only recent dates are kept.
    activity: HashMap<Month, BTreeMap<NaiveDate, Activity>>,
    current: Option<Month>,
}

const KEEP_DATES: usize = 16;

impl Engine {
    pub fn new(product: &str, cfg: RuleConfig) -> Self {
        Self {
            cfg,
            product: product.into(),
            known: HashMap::new(),
            activity: HashMap::new(),
            current: None,
        }
    }

    pub fn current(&self) -> Option<Month> {
        self.current
    }

    pub fn oi_at(&self, month: Month, oi_date: NaiveDate) -> Option<i64> {
        self.known
            .get(&month)
            .and_then(|dates| dates.get(&oi_date))
            .copied()
    }

    pub fn activity_at(&self, month: Month, trade_date: NaiveDate) -> Option<Activity> {
        self.activity
            .get(&month)
            .and_then(|dates| dates.get(&trade_date))
            .copied()
    }

    /// One observation published at or before the next decision's cutoff. A later
    /// publication for the same (contract, date) replaces the earlier one (final after
    /// preliminary).
    pub fn observe(&mut self, month: Month, oi_date: NaiveDate, value: i64) {
        let dates = self.known.entry(month).or_default();
        dates.insert(oi_date, value);
        while dates.len() > KEEP_DATES {
            dates.pop_first();
        }
    }

    /// v2: volume and depth of a trade date whose session ended before the next cutoff.
    pub fn observe_activity(&mut self, month: Month, trade_date: NaiveDate, a: Activity) {
        let dates = self.activity.entry(month).or_default();
        dates.insert(trade_date, a);
        while dates.len() > KEEP_DATES {
            dates.pop_first();
        }
    }

    /// The day `guard_days` trading days before the contract's risk day. A risk day after the
    /// end of the calendar is returned as is: its guard day is later than every calendar day.
    pub fn guard_day(&self, cal: &Calendar, risk: &RiskTable, m: Month) -> Option<NaiveDate> {
        let b = risk.get(&self.product, m)?;
        if cal.0.last().is_none_or(|last| b > *last) {
            return Some(b);
        }
        cal.nth_before(b, self.cfg.guard_days)
    }

    /// Layer-1 pure market dominant decision ("三分法"): needs no `RiskTable` and never
    /// enforces deadline guards. Requires `cfg.guard == false && cfg.require_risk_day == false`
    /// (as constructed by `RuleConfig::market_dominant()`).
    pub fn decide_market(&mut self, cal: &Calendar, e_idx: usize) -> Decision {
        debug_assert!(
            !self.cfg.guard && !self.cfg.require_risk_day,
            "decide_market requires guard=false and require_risk_day=false"
        );
        let empty = RiskTable::default();
        self.decide_inner(cal, e_idx, &empty, false)
    }

    pub fn decide(&mut self, cal: &Calendar, e_idx: usize, risk: &RiskTable) -> Decision {
        let enforce_safe = self.cfg.guard || self.cfg.require_risk_day;
        self.decide_inner(cal, e_idx, risk, enforce_safe)
    }

    fn decide_inner(
        &mut self,
        cal: &Calendar,
        e_idx: usize,
        risk: &RiskTable,
        enforce_safe: bool,
    ) -> Decision {
        let e = cal.0[e_idx];
        // When coupled guard or require_risk_day is active, a contract without a known risk day
        // is never chosen. In pure Layer-1 market mode (`enforce_safe == false`), every contract
        // with data is eligible and deadlines are enforced separately in Layer 2/3.
        let safe = |m: Month| !enforce_safe || self.guard_day(cal, risk, m).is_some_and(|r| e < r);
        let value_at = |m: Month, d: NaiveDate| self.known.get(&m).and_then(|v| v.get(&d)).copied();
        let lag_of = |d: NaiveDate| cal.index_of(d).map(|i| e_idx.saturating_sub(i));
        let best_at = |d: NaiveDate, after: Option<Month>| {
            let mut best: Option<(Month, i64)> = None;
            for (&m, dates) in &self.known {
                if after.is_some_and(|c| m <= c) || !safe(m) {
                    continue;
                }
                if let Some(&v) = dates.get(&d) {
                    let better = if self.cfg.next_only {
                        best.is_none_or(|(bm, _)| m < bm)
                    } else {
                        best.is_none_or(|(bm, bv)| v > bv || (v == bv && m < bm))
                    };
                    if better {
                        best = Some((m, v));
                    }
                }
            }
            best
        };
        let Some(cur) = self.current else {
            // Seed: the latest trade date any safe contract has a value for.
            let latest = self
                .known
                .iter()
                .filter(|(m, _)| safe(**m))
                .filter_map(|(_, d)| d.keys().next_back().copied())
                .max();
            let best = latest.and_then(|d| best_at(d, None));
            self.current = best.map(|(m, _)| m);
            return Decision {
                day: e,
                contract: self.current,
                reason: if best.is_some() {
                    Reason::Seed
                } else {
                    Reason::Blocked
                },
                oi_date: latest,
                lag: latest.and_then(lag_of),
                current_oi: best.map(|(_, v)| v),
                best,
                activity_date: None,
                score: None,
            };
        };
        let d_star = self
            .known
            .get(&cur)
            .and_then(|v| v.keys().next_back().copied());
        let lag = d_star.and_then(lag_of);
        let current_oi = d_star.and_then(|d| value_at(cur, d));
        let best = d_star.and_then(|d| best_at(d, Some(cur)));
        let guarded = self.cfg.guard && self.guard_day(cal, risk, cur).is_none_or(|r| e >= r);
        let stale = lag.is_none_or(|l| l > self.cfg.stale_days);
        let oi_met = matches!((best, current_oi),
            (Some((_, v)), Some(c)) if (v as f64) > self.cfg.threshold * c as f64);
        // v2: the activity date is the latest trade date the current contract has activity for
        let t_star = self
            .activity
            .get(&cur)
            .and_then(|v| v.range(..e).next_back().map(|(d, _)| *d));
        let scored = if self.cfg.indicators {
            self.best_score(cur, d_star, t_star, safe)
        } else {
            None
        };
        let met = if self.cfg.indicators {
            scored.is_some_and(|s| s.score > self.cfg.threshold)
        } else {
            oi_met
        };
        // the contract a switch goes to: by score in v2 (largest OI when nothing scores)
        let target = if self.cfg.indicators {
            scored.map(|s| s.month).or(best.map(|(m, _)| m))
        } else {
            best.map(|(m, _)| m)
        };
        // `Guard` only when the guard changes the outcome; on a day both hold it is `Oi`/`Score`.
        let reason = if met {
            if self.cfg.indicators {
                Reason::Score
            } else {
                Reason::Oi
            }
        } else if guarded {
            if target.is_some() {
                Reason::Guard
            } else {
                Reason::Blocked
            }
        } else if !self.cfg.guard && stale {
            if target.is_some() {
                Reason::Expired
            } else {
                Reason::Blocked
            }
        } else {
            Reason::Hold
        };
        if matches!(
            reason,
            Reason::Oi | Reason::Score | Reason::Guard | Reason::Expired
        ) {
            self.current = target;
        }
        Decision {
            day: e,
            contract: self.current,
            reason,
            oi_date: d_star,
            lag,
            current_oi,
            best,
            activity_date: t_star,
            score: scored,
        }
    }

    /// Layer-3 pre-deadline soft handoff helper: evaluates strictly later safe contracts
    /// relative to the currently held contract `cur` using only data already causally observed
    /// before trading day `e`, and returns the candidate with the highest `top2_avg`
    /// (tie -> nearer month; respects `cfg.next_only` for CL).
    pub fn best_soft_candidate(
        &self,
        cur: Month,
        e: NaiveDate,
        safe: impl Fn(Month) -> bool,
    ) -> Option<SoftCandidate> {
        let d_star = self
            .known
            .get(&cur)
            .and_then(|v| v.keys().next_back().copied());
        let t_star = self
            .activity
            .get(&cur)
            .and_then(|v| v.range(..e).next_back().map(|(d, _)| *d));
        let oi = |m: Month| {
            d_star.and_then(|d| {
                self.known
                    .get(&m)
                    .and_then(|v| v.get(&d))
                    .map(|x| *x as f64)
            })
        };
        let act =
            |m: Month| t_star.and_then(|t| self.activity.get(&m).and_then(|v| v.get(&t)).copied());
        let (cur_oi, cur_act) = (oi(cur), act(cur));
        let mut months: Vec<Month> = self
            .known
            .keys()
            .chain(self.activity.keys())
            .copied()
            .filter(|m| *m > cur && safe(*m))
            .collect();
        months.sort();
        months.dedup();
        let mut best: Option<SoftCandidate> = None;
        for m in months {
            let a = act(m);
            let r_oi = ratio(oi(m), cur_oi);
            let r_vol = ratio(a.map(|x| x.volume as f64), cur_act.map(|x| x.volume as f64));
            let r_dep = ratio(a.and_then(|x| x.depth), cur_act.and_then(|x| x.depth));
            let Some(t2) = top2_avg(&[r_oi, r_vol, r_dep]) else {
                continue;
            };
            let cand = SoftCandidate {
                month: m,
                top2_avg: t2,
                score: geometric_mean(&[r_oi, r_vol, r_dep]),
                oi: r_oi,
                volume: r_vol,
                depth: r_dep,
                oi_date: d_star,
                activity_date: t_star,
            };
            if self.cfg.next_only {
                return Some(cand);
            }
            if best.is_none_or(|b| cand.top2_avg > b.top2_avg) {
                best = Some(cand);
            }
        }
        best
    }

    /// v2: the later safe contract with the highest combined score (tie -> nearer month; with
    /// `next_only` only the nearest later month that has any ratio).
    fn best_score(
        &self,
        cur: Month,
        d_star: Option<NaiveDate>,
        t_star: Option<NaiveDate>,
        safe: impl Fn(Month) -> bool,
    ) -> Option<Scored> {
        let oi = |m: Month| {
            d_star.and_then(|d| {
                self.known
                    .get(&m)
                    .and_then(|v| v.get(&d))
                    .map(|x| *x as f64)
            })
        };
        let act =
            |m: Month| t_star.and_then(|t| self.activity.get(&m).and_then(|v| v.get(&t)).copied());
        let (cur_oi, cur_act) = (oi(cur), act(cur));
        let mut months: Vec<Month> = self
            .known
            .keys()
            .chain(self.activity.keys())
            .copied()
            .filter(|m| *m > cur && safe(*m))
            .collect();
        months.sort();
        months.dedup();
        let mut best: Option<Scored> = None;
        for m in months {
            let a = act(m);
            let r_oi = ratio(oi(m), cur_oi);
            let r_vol = ratio(a.map(|x| x.volume as f64), cur_act.map(|x| x.volume as f64));
            let r_dep = ratio(a.and_then(|x| x.depth), cur_act.and_then(|x| x.depth));
            let Some(score) = geometric_mean(&[r_oi, r_vol, r_dep]) else {
                continue;
            };
            let s = Scored {
                month: m,
                score,
                oi: r_oi,
                volume: r_vol,
                depth: r_dep,
            };
            if self.cfg.next_only {
                return Some(s);
            }
            if best.is_none_or(|b| score > b.score) {
                best = Some(s);
            }
        }
        best
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::RiskDay;

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    fn setup() -> (Calendar, RiskTable) {
        let cal = Calendar(
            [
                "2026-08-20",
                "2026-08-21",
                "2026-08-24",
                "2026-08-25",
                "2026-08-26",
                "2026-08-27",
                "2026-08-28",
                "2026-08-31",
            ]
            .iter()
            .map(|s| d(s))
            .collect(),
        );
        let mut risk = RiskTable::default();
        for (m, r) in [("2026-09", "2026-08-28"), ("2026-12", "2026-11-27")] {
            risk.insert(RiskDay {
                product: "TY".into(),
                delivery_month: m.into(),
                risk_day: d(r),
                kind: "first_intention_day".into(),
                source: "t".into(),
            })
            .unwrap();
        }
        (cal, risk)
    }

    #[test]
    fn cutoff_is_five_minutes_before_17_chicago_previous_day() {
        // 2026-08-27 trading day opens 2026-08-26 17:00 CDT = 22:00 UTC.
        let open = session_open_ns(d("2026-08-27"));
        assert_eq!(
            open,
            d("2026-08-26")
                .and_hms_opt(22, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_nanos_opt()
                .unwrap()
        );
        assert_eq!(
            cutoff_ns(&RuleConfig::default(), d("2026-08-27")),
            open - 300_000_000_000
        );
        // Winter: CST, 23:00 UTC.
        let w = session_open_ns(d("2026-12-01"));
        assert_eq!(
            w,
            d("2026-11-30")
                .and_hms_opt(23, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_nanos_opt()
                .unwrap()
        );
    }

    #[test]
    fn oi_threshold_and_forward_only() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let mut e = Engine::new("TY", RuleConfig::default());
        e.observe(u, d("2026-08-20"), 100);
        e.observe(z, d("2026-08-20"), 50);
        assert_eq!(e.decide(&cal, 2, &risk).reason, Reason::Seed);
        assert_eq!(e.current(), Some(u));
        // 1.1x exactly is not enough.
        e.observe(u, d("2026-08-21"), 100);
        e.observe(z, d("2026-08-21"), 110);
        let x = e.decide(&cal, 3, &risk);
        assert_eq!(
            (x.reason, x.oi_date, x.lag),
            (Reason::Hold, Some(d("2026-08-21")), Some(2))
        );
        e.observe(u, d("2026-08-24"), 100);
        e.observe(z, d("2026-08-24"), 111);
        let x = e.decide(&cal, 4, &risk);
        assert_eq!((x.reason, x.contract), (Reason::Oi, Some(z)));
        // Never back to an earlier month even if its OI is larger again.
        e.observe(u, d("2026-08-25"), 1000);
        e.observe(z, d("2026-08-25"), 10);
        assert_eq!(e.decide(&cal, 5, &risk).contract, Some(z));
    }

    fn v2() -> RuleConfig {
        RuleConfig {
            indicators: true,
            ..RuleConfig::default()
        }
    }
    fn act(volume: u64, depth: Option<f64>) -> Activity {
        Activity { volume, depth }
    }

    #[test]
    fn v2_volume_and_depth_can_lead_the_oi() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let mut e = Engine::new("TY", v2());
        e.observe(u, d("2026-08-20"), 100);
        e.observe(z, d("2026-08-20"), 50);
        assert_eq!(e.decide(&cal, 2, &risk).reason, Reason::Seed);
        // OI equal, volume 1.5x, depth 1.2x: (1 * 1.5 * 1.2)^(1/3) = 1.216 > 1.1
        e.observe(u, d("2026-08-21"), 100);
        e.observe(z, d("2026-08-21"), 100);
        e.observe_activity(u, d("2026-08-24"), act(1000, Some(500.0)));
        e.observe_activity(z, d("2026-08-24"), act(1500, Some(600.0)));
        let x = e.decide(&cal, 3, &risk);
        assert_eq!((x.reason, x.contract), (Reason::Score, Some(z)));
        let s = x.score.unwrap();
        assert_eq!((s.oi, s.volume, s.depth), (Some(1.0), Some(1.5), Some(1.2)));
        assert!((s.score - 1.8f64.powf(1.0 / 3.0)).abs() < 1e-12);
        assert_eq!(x.activity_date, Some(d("2026-08-24")));
    }

    #[test]
    fn v2_without_l2_uses_the_other_two_and_one_alone_does_not_switch() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let mut e = Engine::new("TY", v2());
        e.observe(u, d("2026-08-20"), 100);
        e.observe(z, d("2026-08-20"), 50);
        e.decide(&cal, 2, &risk);
        // volume 2x but OI half: sqrt(0.5 * 2) = 1 -> hold
        e.observe(u, d("2026-08-21"), 100);
        e.observe(z, d("2026-08-21"), 50);
        e.observe_activity(u, d("2026-08-21"), act(1000, None));
        e.observe_activity(z, d("2026-08-21"), act(2000, None));
        let x = e.decide(&cal, 3, &risk);
        assert_eq!(x.reason, Reason::Hold);
        assert_eq!(x.score.unwrap().depth, None);
        // OI 1.05, volume 1.2: sqrt(1.26) = 1.122 -> switch
        e.observe(u, d("2026-08-24"), 100);
        e.observe(z, d("2026-08-24"), 105);
        e.observe_activity(u, d("2026-08-24"), act(1000, None));
        e.observe_activity(z, d("2026-08-24"), act(1200, None));
        assert_eq!(e.decide(&cal, 4, &risk).reason, Reason::Score);
    }

    #[test]
    fn v2_activity_on_or_after_the_decision_day_is_not_used() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let mut e = Engine::new("TY", v2());
        e.observe(u, d("2026-08-20"), 100);
        e.observe(z, d("2026-08-20"), 50);
        e.decide(&cal, 2, &risk);
        e.observe(u, d("2026-08-21"), 100);
        e.observe(z, d("2026-08-21"), 100);
        // the decision day itself (2026-08-25, index 3) is not finished yet
        e.observe_activity(u, d("2026-08-25"), act(1, Some(1.0)));
        e.observe_activity(z, d("2026-08-25"), act(9, Some(9.0)));
        let x = e.decide(&cal, 3, &risk);
        assert_eq!((x.reason, x.activity_date), (Reason::Hold, None));
    }

    #[test]
    fn v2_ratio_rules() {
        assert_eq!(geometric_mean(&[None, None]), None);
        assert_eq!(geometric_mean(&[Some(4.0), None, Some(1.0)]), Some(2.0));
        assert_eq!(geometric_mean(&[Some(0.0), Some(9.0)]), Some(0.0));
        assert_eq!(ratio(Some(3.0), Some(0.0)), None);
        assert_eq!(ratio(Some(3.0), None), None);
    }

    #[test]
    fn guard_forces_the_switch_one_trading_day_before_the_risk_day() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let mut e = Engine::new("TY", RuleConfig::default());
        e.observe(u, d("2026-08-20"), 100);
        e.observe(z, d("2026-08-20"), 10);
        e.decide(&cal, 2, &risk);
        for (i, day) in [(3, "2026-08-21"), (4, "2026-08-24")] {
            e.observe(u, d(day), 100);
            e.observe(z, d(day), 20);
            assert_eq!(e.decide(&cal, i, &risk).reason, Reason::Hold);
        }
        // Risk day 08-28 -> guard day 08-27 (index 5): switch without the threshold.
        let x = e.decide(&cal, 5, &risk);
        assert_eq!(
            (x.day, x.reason, x.contract),
            (d("2026-08-27"), Reason::Guard, Some(z))
        );
    }

    #[test]
    fn next_only_ignores_a_larger_farther_month() {
        let (cal, mut risk) = setup();
        risk.insert(RiskDay {
            product: "TY".into(),
            delivery_month: "2027-03".into(),
            risk_day: d("2027-02-25"),
            kind: "first_intention_day".into(),
            source: "t".into(),
        })
        .unwrap();
        let (u, z, h) = (
            Month::new(2026, 9),
            Month::new(2026, 12),
            Month::new(2027, 3),
        );
        for next_only in [false, true] {
            let cfg = RuleConfig {
                next_only,
                ..RuleConfig::default()
            };
            let mut e = Engine::new("TY", cfg);
            e.observe(u, d("2026-08-20"), 100);
            e.decide(&cal, 2, &risk);
            e.observe(u, d("2026-08-21"), 100);
            e.observe(z, d("2026-08-21"), 120);
            e.observe(h, d("2026-08-21"), 150);
            let x = e.decide(&cal, 3, &risk);
            assert_eq!(
                x.contract,
                Some(if next_only { z } else { h }),
                "next_only={next_only}"
            );
        }
    }

    #[test]
    fn a_contract_past_its_guard_day_is_never_a_candidate() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let mut e = Engine::new("TY", RuleConfig::default());
        e.observe(u, d("2026-08-26"), 1000);
        e.observe(z, d("2026-08-26"), 10);
        // Seed on 08-28: U is past its guard day 08-27, so Z is chosen despite smaller OI.
        let x = e.decide(&cal, 6, &risk);
        assert_eq!((x.reason, x.contract), (Reason::Seed, Some(z)));
    }

    #[test]
    fn without_guard_an_expired_contract_is_replaced() {
        let (cal, risk) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        let cfg = RuleConfig {
            guard: false,
            stale_days: 2,
            ..RuleConfig::default()
        };
        let mut e = Engine::new("TY", cfg);
        e.observe(u, d("2026-08-20"), 100);
        e.observe(z, d("2026-08-20"), 10);
        e.decide(&cal, 1, &risk);
        assert_eq!(e.decide(&cal, 2, &risk).reason, Reason::Hold);
        // Same values, but now 08-20 is 4 trading days old: U is treated as gone.
        let x = e.decide(&cal, 5, &risk);
        assert_eq!((x.reason, x.contract), (Reason::Expired, Some(z)));
    }

    #[test]
    fn layer1_market_dominant_runs_without_any_risk_table() {
        let (cal, _) = setup();
        let (u, z) = (Month::new(2026, 9), Month::new(2026, 12));
        // Arbitrary product with zero risk-day entries (e.g. a product outside the original 16).
        let mut e = Engine::new("FGBL", RuleConfig::market_dominant());
        e.observe(u, d("2026-08-20"), 200);
        e.observe(z, d("2026-08-20"), 50);
        let s = e.decide_market(&cal, 2);
        assert_eq!((s.reason, s.contract), (Reason::Seed, Some(u)));

        // Still holds even on dates that would have been guarded in TY, until score > 1.1.
        e.observe(u, d("2026-08-21"), 200);
        e.observe(z, d("2026-08-21"), 180);
        e.observe_activity(u, d("2026-08-24"), act(1000, Some(500.0)));
        e.observe_activity(z, d("2026-08-24"), act(1000, Some(500.0)));
        let h = e.decide_market(&cal, 3);
        assert_eq!((h.reason, h.contract), (Reason::Hold, Some(u)));

        // Switches purely on three-indicator score > 1.1 without touching any risk table.
        e.observe(u, d("2026-08-24"), 200);
        e.observe(z, d("2026-08-24"), 240);
        e.observe_activity(u, d("2026-08-25"), act(1000, Some(500.0)));
        e.observe_activity(z, d("2026-08-25"), act(1300, Some(600.0)));
        let r = e.decide_market(&cal, 4);
        assert_eq!((r.reason, r.contract), (Reason::Score, Some(z)));
    }

    #[test]
    fn top2_avg_handles_three_two_one_and_empty_ratios() {
        assert_eq!(top2_avg(&[None, None, None]), None);
        assert_eq!(top2_avg(&[Some(0.8), None, None]), Some(0.8));
        // k = 2: geometric mean sqrt(0.8 * 0.45) = 0.6
        assert!((top2_avg(&[Some(0.8), Some(0.45), None]).unwrap() - 0.6).abs() < 1e-12);
        // k = 3: drops the smallest (0.2) and takes geometric mean of top 2: sqrt(1.0 * 0.64) = 0.8
        assert!((top2_avg(&[Some(1.0), Some(0.2), Some(0.64)]).unwrap() - 0.8).abs() < 1e-12);
        // Single-L2 spike on dead far contract (OI=0.001, Vol=0, L2=2.06) MUST return 0.0!
        assert_eq!(top2_avg(&[Some(0.001), Some(0.0), Some(2.06)]), Some(0.0));
        assert_eq!(top2_avg(&[Some(0.05), Some(0.0), Some(4.86)]), Some(0.0));
    }

    #[test]
    fn best_soft_candidate_is_strictly_causal_and_respects_next_only() {
        let (u, z, h) = (
            Month::new(2026, 9),
            Month::new(2026, 12),
            Month::new(2027, 3),
        );
        let mut e = Engine::new("TY", RuleConfig::market_dominant());
        e.observe(u, d("2026-08-24"), 1000);
        e.observe(z, d("2026-08-24"), 700); // r_oi = 0.70
        e.observe(h, d("2026-08-24"), 1); // dead far contract r_oi = 0.001
        e.observe_activity(u, d("2026-08-24"), act(1000, Some(500.0)));
        e.observe_activity(z, d("2026-08-24"), act(300, Some(400.0))); // r_vol = 0.30, r_dep = 0.80
        e.observe_activity(h, d("2026-08-24"), act(0, Some(1500.0))); // L2 spike = 3.0x, Vol = 0
                                                                      // Decision day 08-25 activity must be ignored by causality (`..e`)
        e.observe_activity(u, d("2026-08-25"), act(1, Some(1.0)));
        e.observe_activity(z, d("2026-08-25"), act(999, Some(999.0)));

        let cand = e.best_soft_candidate(u, d("2026-08-25"), |_| true).unwrap();
        // Real next contract Z beats dead far contract H despite H's 3.0x passive L2 depth!
        assert_eq!(cand.month, z);
        // top2 geomean of (0.70, 0.30, 0.80) = sqrt(0.80 * 0.70)
        assert!((cand.top2_avg - (0.80_f64 * 0.70_f64).sqrt()).abs() < 1e-12);
        assert_eq!(cand.activity_date, Some(d("2026-08-24")));

        // With next_only = true, ignores higher-ratio farther month H.
        let mut cfg = RuleConfig::market_dominant();
        cfg.next_only = true;
        let mut cl = Engine::new("CL", cfg);
        cl.observe(u, d("2026-08-24"), 100);
        cl.observe(z, d("2026-08-24"), 60);
        cl.observe(h, d("2026-08-24"), 200);
        assert_eq!(
            cl.best_soft_candidate(u, d("2026-08-25"), |_| true)
                .unwrap()
                .month,
            z
        );
    }
}
