//! Layer 2 (Account Holding Deadlines) and Layer 3 (Strategy Exit Time) of the
//! three-layer roll architecture ("三分法").
//!
//! - Layer 1 (`rule::Engine::decide_market`): pure market dominant contract selection (OI,
//!   volume, L2 depth geometric mean > 1.1x, forward-only), completely independent of
//!   delivery/expiration deadlines.
//! - Layer 2 (`resolve_account_deadline`): given a contract, holding direction (`Long`/`Short`),
//!   and account policy (e.g. IBKR margin vs cash/IRA, whether broker liquidation applies),
//!   selects the **earliest** applicable constraint from `cme_roll.contract_deadlines`.
//! - Layer 3 (`resolve_strategy_action`): backs up `buffer_sessions` trading sessions (default 1)
//!   before the Layer-2 account deadline to get the strategy's hard exit day. Once reached, the
//!   old contract MUST be exited: if a safe newer Layer-1 dominant exists, roll to it; otherwise
//!   emit `Flatten` (go flat / cash) — never hold past the exit time and never guess a contract.
use crate::{contract::Month, ibkr_delivery::validate_schema_name, rule::Calendar};
use anyhow::Result;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{AssertSqlSafe, PgPool, Row};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Long,
    Short,
}

impl Direction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Long => "long",
            Self::Short => "short",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "long" => Some(Self::Long),
            "short" => Some(Self::Short),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConstraintKind {
    ExchangeCutoff,
    BrokerLiquidation,
}

impl ConstraintKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ExchangeCutoff => "exchange_cutoff",
            Self::BrokerLiquidation => "broker_liquidation",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim() {
            "exchange_cutoff" => Some(Self::ExchangeCutoff),
            "broker_liquidation" => Some(Self::BrokerLiquidation),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimePrecision {
    Minute,
    DateOnly,
}

impl TimePrecision {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Minute => "minute",
            Self::DateOnly => "date_only",
        }
    }

    pub fn parse(s: &str) -> Self {
        match s.trim() {
            "date_only" => Self::DateOnly,
            _ => Self::Minute,
        }
    }
}

/// One row from `cme_roll.contract_deadlines`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadlineRecord {
    pub conid: String,
    pub lseg_exchange_dir: Option<String>,
    pub lseg_product: Option<String>,
    pub contract_month: Month,
    pub constraint_kind: ConstraintKind,
    pub direction: Direction,
    pub source: String,
    pub deadline_local: NaiveDateTime,
    pub timezone: Option<String>,
    pub deadline_utc: Option<DateTime<Utc>>,
    pub time_precision: TimePrecision,
    pub cash_accounts_only: bool,
}

impl DeadlineRecord {
    /// Local calendar date on which the deadline falls.
    pub fn local_date(&self) -> NaiveDate {
        self.deadline_local.date()
    }
}

/// Account-level policy controlling which Layer-2 constraints apply.
#[derive(Debug, Clone)]
pub struct AccountPolicy {
    /// True for cash / IRA accounts (constraints marked `cash_accounts_only = true` apply).
    /// False for standard margin / portfolio-margin accounts.
    pub is_cash_or_ira_account: bool,
    /// True when broker forced-liquidation constraints (e.g. IBKR close-out) apply.
    pub include_broker_liquidation: bool,
    /// Optional whitelist of sources (e.g. `["ibkr_physicaldelivery", "exchange_rule", "hrd_ltd"]`).
    /// `None` means all sources in the table are eligible.
    pub allowed_sources: Option<Vec<String>>,
}

impl Default for AccountPolicy {
    /// Default: IBKR margin account, bidirectional, both exchange cutoff & broker liquidation apply.
    fn default() -> Self {
        Self {
            is_cash_or_ira_account: false,
            include_broker_liquidation: true,
            allowed_sources: None,
        }
    }
}

/// Layer-2 output: the earliest applicable holding deadline for one contract + direction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AccountDeadline {
    pub contract_month: Month,
    pub direction: Direction,
    pub constraint_kind: ConstraintKind,
    pub source: String,
    pub deadline_local: NaiveDateTime,
    pub timezone: Option<String>,
    pub deadline_utc: Option<DateTime<Utc>>,
    pub time_precision: TimePrecision,
}

impl From<&DeadlineRecord> for AccountDeadline {
    fn from(r: &DeadlineRecord) -> Self {
        Self {
            contract_month: r.contract_month,
            direction: r.direction,
            constraint_kind: r.constraint_kind,
            source: r.source.clone(),
            deadline_local: r.deadline_local,
            timezone: r.timezone.clone(),
            deadline_utc: r.deadline_utc,
            time_precision: r.time_precision,
        }
    }
}

/// Layer 2: resolves the earliest applicable deadline for `(contract_month, direction)` under
/// `policy`. Returns `None` if no applicable deadline exists (never fabricates a deadline).
pub fn resolve_account_deadline(
    records: &[DeadlineRecord],
    contract_month: Month,
    direction: Direction,
    policy: &AccountPolicy,
) -> Option<AccountDeadline> {
    let mut best: Option<&DeadlineRecord> = None;
    for r in records {
        if r.contract_month != contract_month || r.direction != direction {
            continue;
        }
        if r.cash_accounts_only && !policy.is_cash_or_ira_account {
            continue;
        }
        if r.constraint_kind == ConstraintKind::BrokerLiquidation
            && !policy.include_broker_liquidation
        {
            continue;
        }
        if let Some(allowed) = &policy.allowed_sources {
            if !allowed.iter().any(|s| s == &r.source) {
                continue;
            }
        }
        let earlier = match best {
            None => true,
            Some(cur) => match (r.deadline_utc, cur.deadline_utc) {
                (Some(a), Some(b)) => a < b,
                // If UTC is missing on one side (e.g. date_only HRD row), fall back to local date/time.
                _ => r.deadline_local < cur.deadline_local,
            },
        };
        if earlier {
            best = Some(r);
        }
    }
    best.map(AccountDeadline::from)
}

/// Computes the Layer-3 hard exit trading day: `buffer_sessions` trading sessions before the
/// account deadline's local calendar date (0 means the deadline day itself).
/// If the deadline is beyond the end of `cal`, returns the deadline date directly (strictly later
/// than every day in `cal`).
pub fn strategy_exit_day(
    cal: &Calendar,
    deadline: &AccountDeadline,
    buffer_sessions: usize,
) -> Option<NaiveDate> {
    let d = deadline.deadline_local.date();
    if buffer_sessions == 0 {
        return Some(d);
    }
    if cal.0.last().is_none_or(|last| d > *last) {
        return Some(d);
    }
    cal.nth_before(d, buffer_sessions)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RollTrigger {
    MarketDominant,
    DeadlineExit,
}

/// Layer-3 action for a strategy on trading day `day`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum StrategyAction {
    /// Strategy was flat and enters the Layer-1 market dominant contract (which is deadline-safe).
    Seed { contract: Month },
    /// Strategy stays flat (no safe market dominant available to enter).
    Flat,
    /// Keep holding the current contract.
    Hold { contract: Month },
    /// Roll from `from` to `to` (either because Layer 1 switched or exit time was reached and
    /// a safe newer Layer-1 dominant is available).
    Roll {
        from: Month,
        to: Month,
        trigger: RollTrigger,
    },
    /// Strategy exit time reached on `contract`, and no safe newer market dominant exists yet:
    /// MUST flatten (go to cash) rather than holding past the exit time.
    Flatten {
        contract: Month,
        exit_day: NaiveDate,
        deadline: AccountDeadline,
    },
    /// The contract has no Layer-2 deadline record: cannot safely verify exit time (never guess).
    BlockedMissingDeadline { contract: Month },
}

/// Layer 3: combines Layer-1 `market_dominant` with Layer-2 `deadlines` + `buffer_sessions`
/// (default 1 full trading session) for one strategy direction on trading day `day`.
pub fn resolve_strategy_action(
    day: NaiveDate,
    cal: &Calendar,
    held: Option<Month>,
    market_dominant: Option<Month>,
    deadlines: &BTreeMap<Month, AccountDeadline>,
    buffer_sessions: usize,
) -> StrategyAction {
    let is_safe = |m: Month| -> Option<bool> {
        let dl = deadlines.get(&m)?;
        let exit = strategy_exit_day(cal, dl, buffer_sessions)?;
        Some(day < exit)
    };

    match held {
        None => match market_dominant {
            Some(m) => match is_safe(m) {
                Some(true) => StrategyAction::Seed { contract: m },
                Some(false) => StrategyAction::Flat,
                None => StrategyAction::BlockedMissingDeadline { contract: m },
            },
            None => StrategyAction::Flat,
        },
        Some(cur) => {
            let Some(cur_dl) = deadlines.get(&cur) else {
                return StrategyAction::BlockedMissingDeadline { contract: cur };
            };
            let Some(cur_exit) = strategy_exit_day(cal, cur_dl, buffer_sessions) else {
                return StrategyAction::BlockedMissingDeadline { contract: cur };
            };
            let must_exit = day >= cur_exit;

            // Check if Layer 1 already points to a strictly later contract that is deadline-safe.
            let safe_later_dominant = market_dominant
                .filter(|&m| m > cur)
                .filter(|&m| is_safe(m) == Some(true));

            if let Some(target) = safe_later_dominant {
                return StrategyAction::Roll {
                    from: cur,
                    to: target,
                    trigger: if must_exit {
                        RollTrigger::DeadlineExit
                    } else {
                        RollTrigger::MarketDominant
                    },
                };
            }

            if must_exit {
                // Exit time reached and no qualified safe new dominant exists -> flatten to cash!
                StrategyAction::Flatten {
                    contract: cur,
                    exit_day: cur_exit,
                    deadline: cur_dl.clone(),
                }
            } else {
                StrategyAction::Hold { contract: cur }
            }
        }
    }
}

/// Loads all Layer-2 deadline records for one LSEG product from PostgreSQL `cme_roll.contract_deadlines`.
pub async fn load_deadlines_for_product(
    pool: &PgPool,
    schema: &str,
    lseg_product: &str,
) -> Result<Vec<DeadlineRecord>> {
    validate_schema_name(schema)?;
    let sql = format!(
        "SELECT conid, lseg_exchange_dir, lseg_product, contract_month, constraint_kind, \
                direction, source, deadline_local, timezone, deadline_utc, \
                COALESCE(time_precision, 'minute') AS time_precision, cash_accounts_only \
         FROM {schema}.contract_deadlines \
         WHERE lseg_product = $1 \
         ORDER BY contract_month, direction, deadline_utc NULLS LAST, deadline_local"
    );
    let rows = sqlx::query(AssertSqlSafe(sql))
        .bind(lseg_product)
        .fetch_all(pool)
        .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let cm_str: String = r.try_get("contract_month")?;
        let kind_str: String = r.try_get("constraint_kind")?;
        let dir_str: String = r.try_get("direction")?;
        let prec_str: String = r.try_get("time_precision")?;
        let (Some(kind), Some(dir)) =
            (ConstraintKind::parse(&kind_str), Direction::parse(&dir_str))
        else {
            continue;
        };
        out.push(DeadlineRecord {
            conid: r.try_get("conid")?,
            lseg_exchange_dir: r.try_get("lseg_exchange_dir")?,
            lseg_product: r.try_get("lseg_product")?,
            contract_month: Month::parse(&cm_str)?,
            constraint_kind: kind,
            direction: dir,
            source: r.try_get("source")?,
            deadline_local: r.try_get("deadline_local")?,
            timezone: r.try_get("timezone")?,
            deadline_utc: r.try_get("deadline_utc")?,
            time_precision: TimePrecision::parse(&prec_str),
            cash_accounts_only: r.try_get("cash_accounts_only")?,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }
    fn dt(s: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap()
    }
    fn utc(s: &str) -> DateTime<Utc> {
        Utc.from_utc_datetime(&dt(s))
    }

    fn sample_ty_records() -> Vec<DeadlineRecord> {
        let z26 = Month::new(2026, 12);
        let h27 = Month::new(2027, 3);
        vec![
            // TYZ26 Long: exchange first intention day 11-27 15:15 CT (21:15 UTC), IBKR liq 11-27 13:15 CT (19:15 UTC)
            DeadlineRecord {
                conid: "866514750".into(),
                lseg_exchange_dir: Some("cbot".into()),
                lseg_product: Some("TY".into()),
                contract_month: z26,
                constraint_kind: ConstraintKind::ExchangeCutoff,
                direction: Direction::Long,
                source: "ibkr_physicaldelivery".into(),
                deadline_local: dt("2026-11-27 15:15:00"),
                timezone: Some("America/Chicago".into()),
                deadline_utc: Some(utc("2026-11-27 21:15:00")),
                time_precision: TimePrecision::Minute,
                cash_accounts_only: false,
            },
            DeadlineRecord {
                conid: "866514750".into(),
                lseg_exchange_dir: Some("cbot".into()),
                lseg_product: Some("TY".into()),
                contract_month: z26,
                constraint_kind: ConstraintKind::BrokerLiquidation,
                direction: Direction::Long,
                source: "ibkr_physicaldelivery".into(),
                deadline_local: dt("2026-11-27 13:15:00"),
                timezone: Some("America/Chicago".into()),
                deadline_utc: Some(utc("2026-11-27 19:15:00")),
                time_precision: TimePrecision::Minute,
                cash_accounts_only: false,
            },
            // TYZ26 Short: exchange LTD 12-21 12:01 CT, IBKR liq 12-21 10:01 CT
            DeadlineRecord {
                conid: "866514750".into(),
                lseg_exchange_dir: Some("cbot".into()),
                lseg_product: Some("TY".into()),
                contract_month: z26,
                constraint_kind: ConstraintKind::ExchangeCutoff,
                direction: Direction::Short,
                source: "ibkr_physicaldelivery".into(),
                deadline_local: dt("2026-12-21 12:01:00"),
                timezone: Some("America/Chicago".into()),
                deadline_utc: Some(utc("2026-12-21 18:01:00")),
                time_precision: TimePrecision::Minute,
                cash_accounts_only: false,
            },
            DeadlineRecord {
                conid: "866514750".into(),
                lseg_exchange_dir: Some("cbot".into()),
                lseg_product: Some("TY".into()),
                contract_month: z26,
                constraint_kind: ConstraintKind::BrokerLiquidation,
                direction: Direction::Short,
                source: "ibkr_physicaldelivery".into(),
                deadline_local: dt("2026-12-21 10:01:00"),
                timezone: Some("America/Chicago".into()),
                deadline_utc: Some(utc("2026-12-21 16:01:00")),
                time_precision: TimePrecision::Minute,
                cash_accounts_only: false,
            },
            // TYH27 Long: 2027-02-25 13:15 CT
            DeadlineRecord {
                conid: "893091617".into(),
                lseg_exchange_dir: Some("cbot".into()),
                lseg_product: Some("TY".into()),
                contract_month: h27,
                constraint_kind: ConstraintKind::BrokerLiquidation,
                direction: Direction::Long,
                source: "ibkr_physicaldelivery".into(),
                deadline_local: dt("2027-02-25 13:15:00"),
                timezone: Some("America/Chicago".into()),
                deadline_utc: Some(utc("2027-02-25 19:15:00")),
                time_precision: TimePrecision::Minute,
                cash_accounts_only: false,
            },
        ]
    }

    #[test]
    fn layer2_picks_earliest_constraint_and_distinguishes_long_vs_short() {
        let recs = sample_ty_records();
        let z26 = Month::new(2026, 12);
        let policy = AccountPolicy::default();

        let long_dl = resolve_account_deadline(&recs, z26, Direction::Long, &policy).unwrap();
        assert_eq!(long_dl.constraint_kind, ConstraintKind::BrokerLiquidation);
        assert_eq!(long_dl.deadline_local, dt("2026-11-27 13:15:00"));

        let short_dl = resolve_account_deadline(&recs, z26, Direction::Short, &policy).unwrap();
        assert_eq!(short_dl.constraint_kind, ConstraintKind::BrokerLiquidation);
        assert_eq!(short_dl.deadline_local, dt("2026-12-21 10:01:00"));

        // Exchange-only policy ignores broker liquidation and picks exchange cutoff.
        let ex_only = AccountPolicy {
            include_broker_liquidation: false,
            ..AccountPolicy::default()
        };
        let long_ex = resolve_account_deadline(&recs, z26, Direction::Long, &ex_only).unwrap();
        assert_eq!(long_ex.constraint_kind, ConstraintKind::ExchangeCutoff);
        assert_eq!(long_ex.deadline_local, dt("2026-11-27 15:15:00"));
    }

    #[test]
    fn layer3_flattens_when_exit_reached_without_new_dominant_and_rolls_when_ready() {
        let cal = Calendar(
            [
                "2026-11-23",
                "2026-11-24",
                "2026-11-25",
                "2026-11-27",
                "2026-11-30",
            ]
            .into_iter()
            .map(d)
            .collect(),
        );
        let recs = sample_ty_records();
        let z26 = Month::new(2026, 12);
        let h27 = Month::new(2027, 3);
        let policy = AccountPolicy::default();

        let mut dls = BTreeMap::new();
        dls.insert(
            z26,
            resolve_account_deadline(&recs, z26, Direction::Long, &policy).unwrap(),
        );
        dls.insert(
            h27,
            resolve_account_deadline(&recs, h27, Direction::Long, &policy).unwrap(),
        );

        // 1 session before 2026-11-27 is 2026-11-25 (11-26 is Thanksgiving).
        // On 11-24: still before exit day -> Hold.
        assert_eq!(
            resolve_strategy_action(d("2026-11-24"), &cal, Some(z26), Some(z26), &dls, 1),
            StrategyAction::Hold { contract: z26 }
        );

        // On 11-25 (exit day) with Layer-1 dominant STILL on Z26 -> MUST Flatten (go flat)!
        let act = resolve_strategy_action(d("2026-11-25"), &cal, Some(z26), Some(z26), &dls, 1);
        assert!(matches!(
            act,
            StrategyAction::Flatten {
                contract,
                exit_day,
                ..
            } if contract == z26 && exit_day == d("2026-11-25")
        ));

        // On 11-25 if Layer-1 dominant already moved to H27 (which is safe) -> Roll!
        assert_eq!(
            resolve_strategy_action(d("2026-11-25"), &cal, Some(z26), Some(h27), &dls, 1),
            StrategyAction::Roll {
                from: z26,
                to: h27,
                trigger: RollTrigger::DeadlineExit
            }
        );

        // Missing deadline on a contract -> BlockedMissingDeadline (never guesses).
        let empty = BTreeMap::new();
        assert_eq!(
            resolve_strategy_action(d("2026-11-24"), &cal, Some(z26), Some(z26), &empty, 1),
            StrategyAction::BlockedMissingDeadline { contract: z26 }
        );
    }
}
