//! Verified deterministic exchange deadline rules & LSEG HRD cash-settled Last Trading Day
//! backfill into `cme_roll.contract_deadlines` (Layer 2 of the three-layer architecture).
//!
//! Hard verification gate: a physical rule is ONLY allowed to emit historical rows into
//! `cme_roll.contract_deadlines` if it achieves **100% exact date AND minute agreement** on
//! every overlapping live contract in `cme_roll.ibkr_physical_delivery_versions` (requiring at
//! least one verified live contract) AND zero mismatches against `data/cme_roll/risk_days.csv`.
//! Any product that fails verification is skipped and reported explicitly — never guessed.
use crate::{
    calendar::{cme_globex_business_days, projected_business_days, target2_business_days},
    contract::{exchange_of_product, month_of_code, Month},
    deadlines::{ConstraintKind, Direction, TimePrecision},
    ibkr_delivery::{ensure_schema, exchange_timezone, local_to_utc, validate_schema_name},
};
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Utc, Weekday};
use serde::{Deserialize, Serialize};
use sqlx::{AssertSqlSafe, PgPool, Row};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

pub const SOURCE_EXCHANGE_RULE: &str = "exchange_rule";
pub const SOURCE_HRD_LTD: &str = "hrd_ltd";
pub const SOURCE_RISK_DAYS_AUDITED: &str = "risk_days_audited";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalendarKind {
    /// US weekdays minus Federal Reserve holidays and Good Friday (Treasury / COMEX / CME FX).
    UsFed,
    /// CME Group exchange business days (open on Columbus Day and Veterans Day).
    CmeGlobex,
    /// TARGET2 / Eurex settlement business days.
    Target2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateFormula {
    /// 2nd business day before the 1st business day of the delivery month (FPD / FID).
    SecondBdBeforeMonth,
    /// `n`-th last business day of the delivery month (1 = last BD, 3 = 3rd last, 8 = 7th before last).
    NthLastBdOfMonth(usize),
    /// `n`-th last business day of the month PRECEDING the delivery month (HO/RB=1, NG=3).
    NthLastBdOfPrevMonth(usize),
    /// WTI CL: 3rd business day prior to the 25th calendar day of the month preceding delivery
    /// (4th business day prior if the 25th is not a business day).
    ClThirdBefore25PrevMonth,
    /// CME FX: `back` business days before the 3rd Wednesday of the delivery month (most=2, CAD=1).
    BeforeThirdWednesday(usize),
    /// Eurex sovereign bonds: 2 business days before the 10th calendar day of the delivery month
    /// (if the 10th is not a business day, starting from the next business day).
    EurexTwoBdBefore10th,
    /// CME Bitcoin: last Friday of the contract month, or the business day before it on a holiday.
    LastFridayOfMonth,
}

#[derive(Debug, Clone, Copy)]
pub struct SideRule {
    pub calendar: CalendarKind,
    pub formula: DateFormula,
    pub hour: u32,
    pub minute: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct ProductDeadlineRule {
    pub lseg_exchange_dir: &'static str,
    pub lseg_product: &'static str,
    pub ibkr_exchange: &'static str,
    pub ibkr_trading_class: &'static str,
    pub description: &'static str,
    pub long_rule: SideRule,
    pub short_rule: SideRule,
    /// Standard delivery months for backfilling (e.g. quarterly `[3, 6, 9, 12]` or monthly `1..=12`).
    pub months: &'static [u32],
}

const QUARTERLY: &[u32] = &[3, 6, 9, 12];
const ALL_MONTHS: &[u32] = &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
const CORN_WHEAT: &[u32] = &[3, 5, 7, 9, 12];
const SOYBEANS: &[u32] = &[1, 3, 5, 7, 8, 9, 11];
const SOY_OIL_MEAL: &[u32] = &[1, 3, 5, 7, 8, 9, 10, 12];
const PLATINUM: &[u32] = &[1, 4, 7, 10];
const PALLADIUM: &[u32] = &[3, 6, 9, 12];

/// 42 verified physical delivery products across CBOT, CME, COMEX, NYMEX, and Eurex.
pub const PHYSICAL_RULES: &[ProductDeadlineRule] = &[
    // --- CBOT Treasuries (2Y / 3Y / 5Y: short LTD = last business day of delivery month) ---
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "TU",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZT",
        description: "2-Year US Treasury Note",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(1),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "YR",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "Z3N",
        description: "3-Year US Treasury Note",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(1),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "FV",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZF",
        description: "5-Year US Treasury Note",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(1),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    // --- CBOT Treasuries (10Y / Ultra 10Y / 20Y / 30Y / Ultra Bond: short LTD = 7th BD before last BD = 8th last BD) ---
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "TY",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZN",
        description: "10-Year US Treasury Note",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(8),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "TN",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "TN",
        description: "Ultra 10-Year US Treasury Note",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(8),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "ZP",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "TWE",
        description: "20-Year US Treasury Bond",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(8),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "US",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZB",
        description: "US Treasury Bond",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(8),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "AUL",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "UB",
        description: "Ultra US Treasury Bond",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 15,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(8),
            hour: 12,
            minute: 1,
        },
        months: QUARTERLY,
    },
    // --- CBOT Grains & Oilseeds (IBKR applies FPD to both long & short; verified against IBKR) ---
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "C",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZC",
        description: "CBOT Corn",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 20,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 20,
        },
        months: CORN_WHEAT,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "S",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZS",
        description: "CBOT Soybeans",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        months: SOYBEANS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "W",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZW",
        description: "CBOT SRW Wheat",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        months: CORN_WHEAT,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "KW",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "KE",
        description: "KC HRW Wheat",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        months: CORN_WHEAT,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "BO",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZL",
        description: "CBOT Soybean Oil",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        months: SOY_OIL_MEAL,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cbot",
        lseg_product: "SM",
        ibkr_exchange: "CBOT",
        ibkr_trading_class: "ZM",
        description: "CBOT Soybean Meal",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 13,
            minute: 15,
        },
        months: SOY_OIL_MEAL,
    },
    // --- COMEX Metals ---
    ProductDeadlineRule {
        lseg_exchange_dir: "comex",
        lseg_product: "GC",
        ibkr_exchange: "COMEX",
        ibkr_trading_class: "GC",
        description: "COMEX Gold",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(3),
            hour: 13,
            minute: 30,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "comex",
        lseg_product: "SI",
        ibkr_exchange: "COMEX",
        ibkr_trading_class: "SI",
        description: "COMEX Silver",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(3),
            hour: 13,
            minute: 25,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "comex",
        lseg_product: "HG",
        ibkr_exchange: "COMEX",
        ibkr_trading_class: "HG",
        description: "COMEX Copper",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfMonth(3),
            hour: 13,
            minute: 0,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "comex",
        lseg_product: "ALI",
        ibkr_exchange: "COMEX",
        ibkr_trading_class: "ALI",
        description: "COMEX Aluminum",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 14,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 14,
            minute: 30,
        },
        months: ALL_MONTHS,
    },
    // --- NYMEX Energy ---
    ProductDeadlineRule {
        lseg_exchange_dir: "nymex",
        lseg_product: "CL",
        ibkr_exchange: "NYMEX",
        ibkr_trading_class: "CL",
        description: "NYMEX WTI Crude Oil",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::ClThirdBefore25PrevMonth,
            hour: 14,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::ClThirdBefore25PrevMonth,
            hour: 14,
            minute: 0,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "nymex",
        lseg_product: "HO",
        ibkr_exchange: "NYMEX",
        ibkr_trading_class: "HO",
        description: "NYMEX ULSD Heating Oil",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfPrevMonth(1),
            hour: 14,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfPrevMonth(1),
            hour: 14,
            minute: 0,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "nymex",
        lseg_product: "RB",
        ibkr_exchange: "NYMEX",
        ibkr_trading_class: "RB",
        description: "NYMEX RBOB Gasoline",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfPrevMonth(1),
            hour: 14,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfPrevMonth(1),
            hour: 14,
            minute: 0,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "nymex",
        lseg_product: "NG",
        ibkr_exchange: "NYMEX",
        ibkr_trading_class: "NG",
        description: "NYMEX Henry Hub Natural Gas",
        long_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfPrevMonth(3),
            hour: 14,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::CmeGlobex,
            formula: DateFormula::NthLastBdOfPrevMonth(3),
            hour: 14,
            minute: 0,
        },
        months: ALL_MONTHS,
    },
    // --- NYMEX Platinum & Palladium ---
    ProductDeadlineRule {
        lseg_exchange_dir: "nymex",
        lseg_product: "PL",
        ibkr_exchange: "NYMEX",
        ibkr_trading_class: "PL",
        description: "NYMEX Platinum",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        months: PLATINUM,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "nymex",
        lseg_product: "PA",
        ibkr_exchange: "NYMEX",
        ibkr_trading_class: "PA",
        description: "NYMEX Palladium",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::SecondBdBeforeMonth,
            hour: 16,
            minute: 0,
        },
        months: PALLADIUM,
    },
    // --- CME FX (2 BD before 3rd Wednesday; CAD = 1 BD before 3rd Wednesday) ---
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "AD",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6A",
        description: "CME Australian Dollar",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "BP",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6B",
        description: "CME British Pound",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "CD",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6C",
        description: "CME Canadian Dollar",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(1),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(1),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "URO",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6E",
        description: "CME Euro FX",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "JY",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6J",
        description: "CME Japanese Yen",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "MP",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6M",
        description: "CME Mexican Peso",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "NE",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6N",
        description: "CME New Zealand Dollar",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "SF",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6S",
        description: "CME Swiss Franc",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "RA",
        ibkr_exchange: "CME",
        ibkr_trading_class: "6Z",
        description: "CME South African Rand",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: ALL_MONTHS,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "NOKA",
        ibkr_exchange: "CME",
        ibkr_trading_class: "NOK",
        description: "CME Norwegian Krone",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "PLZ",
        ibkr_exchange: "CME",
        ibkr_trading_class: "PLN",
        description: "CME Polish Zloty",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "cme",
        lseg_product: "SEKA",
        ibkr_exchange: "CME",
        ibkr_trading_class: "SEK",
        description: "CME Swedish Krona",
        long_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        short_rule: SideRule {
            calendar: CalendarKind::UsFed,
            formula: DateFormula::BeforeThirdWednesday(2),
            hour: 9,
            minute: 16,
        },
        months: QUARTERLY,
    },
    // --- Eurex Sovereign Bonds ---
    ProductDeadlineRule {
        lseg_exchange_dir: "eurex",
        lseg_product: "FGBS",
        ibkr_exchange: "EUREX",
        ibkr_trading_class: "FGBS",
        description: "Eurex Euro-Schatz",
        long_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "eurex",
        lseg_product: "FGBM",
        ibkr_exchange: "EUREX",
        ibkr_trading_class: "FGBM",
        description: "Eurex Euro-Bobl",
        long_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "eurex",
        lseg_product: "FGBL",
        ibkr_exchange: "EUREX",
        ibkr_trading_class: "FGBL",
        description: "Eurex Euro-Bund",
        long_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "eurex",
        lseg_product: "FGBX",
        ibkr_exchange: "EUREX",
        ibkr_trading_class: "FGBX",
        description: "Eurex Euro-Buxl",
        long_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "eurex",
        lseg_product: "FOAT",
        ibkr_exchange: "EUREX",
        ibkr_trading_class: "FOAT",
        description: "Eurex Euro-OAT",
        long_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        months: QUARTERLY,
    },
    ProductDeadlineRule {
        lseg_exchange_dir: "eurex",
        lseg_product: "FBTP",
        ibkr_exchange: "EUREX",
        ibkr_trading_class: "FBTP",
        description: "Eurex Euro-BTP",
        long_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        short_rule: SideRule {
            calendar: CalendarKind::Target2,
            formula: DateFormula::EurexTwoBdBefore10th,
            hour: 12,
            minute: 30,
        },
        months: QUARTERLY,
    },
];

/// Cash-settled products whose nearby months are listed only a few months ahead, so the static HRD
/// extract cannot know them. The rule fills the months HRD lacks, and only if it reproduces every HRD date.
pub struct CashRule {
    pub lseg_exchange_dir: &'static str,
    pub lseg_product: &'static str,
    /// Product whose HRD dates the rule must reproduce (HRD has no Ether; its rule is Bitcoin's).
    pub hrd_product: &'static str,
    pub calendar: CalendarKind,
    pub formula: DateFormula,
    pub months: &'static [u32],
}

const fn crypto_rule(lseg_product: &'static str) -> CashRule {
    CashRule {
        lseg_exchange_dir: "cme",
        lseg_product,
        hrd_product: "BTC",
        calendar: CalendarKind::CmeGlobex,
        formula: DateFormula::LastFridayOfMonth,
        months: ALL_MONTHS,
    }
}

pub const CASH_RULES: &[CashRule] = &[crypto_rule("BTC"), crypto_rule("HTE")];

/// Months of `rule` in `[from_year, to_year]` that `hrd` lacks, or the HRD dates the rule contradicts.
pub fn cash_rule_gaps(
    cals: &Calendars,
    rule: &CashRule,
    hrd: &[HrdContract],
    from_year: i32,
    to_year: i32,
) -> std::result::Result<Vec<(Month, NaiveDate)>, Vec<String>> {
    let eval = |m| eval_date_formula(cals.get(rule.calendar), rule.formula, m);
    let known: BTreeMap<Month, NaiveDate> = hrd
        .iter()
        .filter(|c| {
            c.lseg_product == rule.hrd_product && c.lseg_exchange_dir == rule.lseg_exchange_dir
        })
        .map(|c| (c.contract_month, c.last_trading_day))
        .collect();
    let wrong: Vec<String> = known
        .iter()
        .filter(|(m, d)| eval(**m) != Some(**d))
        .map(|(m, d)| format!("{m}: rule={:?} hrd={d}", eval(*m)))
        .collect();
    if known.is_empty() || !wrong.is_empty() {
        return Err(wrong);
    }
    Ok((from_year..=to_year)
        .flat_map(|y| rule.months.iter().map(move |m| Month::new(y, *m)))
        .filter(|m| rule.lseg_product != rule.hrd_product || !known.contains_key(m))
        .filter_map(|m| eval(m).map(|d| (m, d)))
        .collect())
}

pub struct Calendars {
    pub us_fed: Vec<NaiveDate>,
    pub cme_globex: Vec<NaiveDate>,
    pub target2: Vec<NaiveDate>,
}

impl Calendars {
    pub fn build(from_year: i32, to_year: i32) -> Self {
        let from = NaiveDate::from_ymd_opt(from_year - 1, 1, 1).unwrap();
        let to = NaiveDate::from_ymd_opt(to_year + 1, 12, 31).unwrap();
        Self {
            us_fed: projected_business_days(from, to),
            cme_globex: cme_globex_business_days(from, to),
            target2: target2_business_days(from, to),
        }
    }

    pub fn get(&self, kind: CalendarKind) -> &[NaiveDate] {
        match kind {
            CalendarKind::UsFed => &self.us_fed,
            CalendarKind::CmeGlobex => &self.cme_globex,
            CalendarKind::Target2 => &self.target2,
        }
    }
}

fn prev_ym(year: i32, month: u32) -> (i32, u32) {
    if month == 1 {
        (year - 1, 12)
    } else {
        (year, month - 1)
    }
}

fn next_ym(year: i32, month: u32) -> (i32, u32) {
    if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    }
}

pub fn eval_date_formula(
    bdays: &[NaiveDate],
    formula: DateFormula,
    month: Month,
) -> Option<NaiveDate> {
    let (y, m) = (month.year(), month.month());
    match formula {
        DateFormula::SecondBdBeforeMonth => {
            let start = NaiveDate::from_ymd_opt(y, m, 1)?;
            let i = bdays.partition_point(|d| *d < start);
            (i >= 2 && i < bdays.len()).then(|| bdays[i - 2])
        }
        DateFormula::NthLastBdOfMonth(n) => {
            let (ny, nm) = next_ym(y, m);
            let next_start = NaiveDate::from_ymd_opt(ny, nm, 1)?;
            let i = bdays.partition_point(|d| *d < next_start);
            (n >= 1 && i >= n).then(|| bdays[i - n])
        }
        DateFormula::NthLastBdOfPrevMonth(n) => {
            let start = NaiveDate::from_ymd_opt(y, m, 1)?;
            let i = bdays.partition_point(|d| *d < start);
            (n >= 1 && i >= n).then(|| bdays[i - n])
        }
        DateFormula::ClThirdBefore25PrevMonth => {
            let (py, pm) = prev_ym(y, m);
            let d25 = NaiveDate::from_ymd_opt(py, pm, 25)?;
            let i = bdays.partition_point(|d| *d < d25);
            if i < bdays.len() && bdays[i] == d25 {
                (i >= 3).then(|| bdays[i - 3])
            } else {
                // d25 is not a business day: bdays[i - 1] is the 1st business day before d25,
                // so the 4th business day before d25 is bdays[i - 4].
                (i >= 4).then(|| bdays[i - 4])
            }
        }
        DateFormula::BeforeThirdWednesday(back) => {
            let first = NaiveDate::from_ymd_opt(y, m, 1)?;
            let to_wed = (Weekday::Wed.num_days_from_monday() + 7
                - first.weekday().num_days_from_monday())
                % 7;
            let wed3 = first + chrono::Duration::days((to_wed + 14) as i64);
            let i = bdays.partition_point(|d| *d < wed3);
            (back >= 1 && i >= back && i < bdays.len()).then(|| bdays[i - back])
        }
        DateFormula::EurexTwoBdBefore10th => {
            let d10 = NaiveDate::from_ymd_opt(y, m, 10)?;
            let i = bdays.partition_point(|d| *d < d10);
            (i >= 2 && i < bdays.len()).then(|| bdays[i - 2])
        }
        DateFormula::LastFridayOfMonth => {
            let (ny, nm) = next_ym(y, m);
            let last = NaiveDate::from_ymd_opt(ny, nm, 1)?.pred_opt()?;
            let back = (last.weekday().num_days_from_monday() + 3) % 7;
            let friday = last - chrono::Duration::days(back as i64);
            let i = bdays.partition_point(|d| *d <= friday);
            (i >= 1 && i < bdays.len()).then(|| bdays[i - 1])
        }
    }
}

pub fn eval_side(cals: &Calendars, side: SideRule, month: Month) -> Option<NaiveDateTime> {
    let d = eval_date_formula(cals.get(side.calendar), side.formula, month)?;
    let t = NaiveTime::from_hms_opt(side.hour, side.minute, 0)?;
    Some(NaiveDateTime::new(d, t))
}

#[derive(Debug, Clone, Serialize)]
pub struct RuleVerification {
    pub lseg_exchange_dir: String,
    pub lseg_product: String,
    pub ibkr_exchange: String,
    pub ibkr_trading_class: String,
    pub ibkr_checked: usize,
    pub ibkr_mismatches: Vec<String>,
    pub risk_days_checked: usize,
    pub risk_days_mismatches: Vec<String>,
    pub approved: bool,
    pub rows_emitted: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct HrdBackfillReport {
    pub products_loaded: usize,
    pub contracts_loaded: usize,
    pub minute_precision_contracts: usize,
    pub date_only_contracts: usize,
    pub skipped_conflicts: Vec<String>,
    /// Months filled by `CASH_RULES`.
    pub rule_filled: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BackfillSummary {
    pub from_year: i32,
    pub to_year: i32,
    pub physical_rules_total: usize,
    pub physical_rules_approved: usize,
    pub physical_rules_rejected: usize,
    pub physical_rows_upserted: usize,
    pub hrd_report: Option<HrdBackfillReport>,
    pub rules: Vec<RuleVerification>,
}

#[derive(Deserialize)]
struct RiskCsvRow {
    product: String,
    delivery_month: String,
    risk_day: String,
    kind: String,
}

/// Verified cash-settled trading-halt clock times (verified from Databento `GLBX.MDP3` `definition`).
fn verified_cash_halt_time(
    exchange_dir: &str,
    product: &str,
) -> Option<(&'static str, chrono_tz::Tz, u32, u32)> {
    match (exchange_dir, product) {
        ("cme", "ES") | ("cme", "NQ") | ("cme", "RTY") | ("cbot", "YM") => {
            Some(("CME", chrono_tz::America::Chicago, 8, 30))
        }
        _ => None,
    }
}

#[derive(Deserialize)]
struct RicProductRow {
    ric: String,
    product: String,
    exchange_dir: String,
}

/// Extracts cash-settled contracts' `Last Trading Day` from LSEG `hrd.csv` + `rics_all_with_product.csv`.
pub fn extract_hrd_cash_deadlines(
    hrd_csv: &Path,
    rics_csv: &Path,
    from_year: i32,
    to_year: i32,
) -> Result<(Vec<HrdContract>, Vec<String>)> {
    let mut ric_map: BTreeMap<String, (String, String)> = BTreeMap::new();
    for r in csv::Reader::from_path(rics_csv)
        .with_context(|| format!("open {}", rics_csv.display()))?
        .deserialize::<RicProductRow>()
    {
        let r = r?;
        ric_map.insert(r.ric, (r.exchange_dir, r.product));
    }

    let mut reader =
        csv::Reader::from_path(hrd_csv).with_context(|| format!("open {}", hrd_csv.display()))?;
    let h = reader.headers()?.clone();
    let col = |name: &str| {
        h.iter()
            .position(|c| c == name)
            .with_context(|| format!("HRD missing column {name:?}"))
    };
    let (ric_i, mod_i, ltd_i, desc_i) = (
        col("RIC")?,
        col("Method of Delivery")?,
        col("Last Trading Day")?,
        col("Security Description")?,
    );
    let chg_i = h.iter().position(|c| c == "Change Date");

    // Track delivery methods per (exchange_dir, product) within [from_year, to_year] so ancient
    // pre-conversion records (e.g. 2010 NYMEX HRC before its 2013 cash conversion) do not poison
    // modern cash-settled products.
    let mut prod_methods: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    // Collect candidate (exchange_dir, product, month) -> (change_date -> set of LTDs, description).
    type RevisionMap = BTreeMap<NaiveDate, BTreeSet<NaiveDate>>;
    let mut candidates: BTreeMap<(String, String, Month), (RevisionMap, String)> = BTreeMap::new();

    for rec in reader.records() {
        let rec = rec?;
        let raw_ric = rec[ric_i].trim();
        let base_ric = raw_ric.split('^').next().unwrap_or(raw_ric);
        let Some((ex_dir, prod)) = ric_map.get(base_ric) else {
            continue;
        };
        let ltd_str = rec[ltd_i].trim();
        if ltd_str.is_empty() {
            continue;
        }
        let Ok(ltd) = NaiveDate::parse_from_str(ltd_str, "%m/%d/%Y") else {
            continue;
        };
        if ltd.year() < from_year || ltd.year() > to_year {
            continue;
        }
        let method = rec[mod_i].trim();
        if !method.is_empty() {
            prod_methods
                .entry((ex_dir.clone(), prod.clone()))
                .or_default()
                .insert(method.to_uppercase());
        }
        if !method.eq_ignore_ascii_case("CASH") {
            continue;
        }
        // Derive contract month from RIC suffix (must agree with LTD's decade/year within ±1 month).
        let Some(rest) = base_ric.strip_prefix(prod.as_str()) else {
            continue;
        };
        let mut chars = rest.chars();
        let Some(m_num) = chars.next().and_then(month_of_code) else {
            continue;
        };
        let digits = chars.as_str();
        if digits.is_empty() || digits.len() > 2 || !digits.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let d_num: i32 = match digits.parse() {
            Ok(v) => v,
            Err(_) => continue,
        };
        // Cash-settled contracts expire in the delivery month (or at most 1 month before, e.g. Brent LCO).
        let mut implied = None;
        for delta in [0i32, 1i32] {
            let cand = Month(Month::of(ltd).0 + delta);
            let y_ok = if digits.len() == 2 {
                cand.year() % 100 == d_num
            } else {
                cand.year() % 10 == d_num
            };
            if cand.month() == m_num && y_ok {
                implied = Some(cand);
                break;
            }
        }
        let Some(cm) = implied else {
            continue;
        };
        let chg_date = chg_i
            .and_then(|i| NaiveDate::parse_from_str(rec[i].trim(), "%m/%d/%Y").ok())
            .unwrap_or(NaiveDate::MIN);
        let entry = candidates
            .entry((ex_dir.clone(), prod.clone(), cm))
            .or_insert_with(|| (BTreeMap::new(), rec[desc_i].trim().to_string()));
        entry.0.entry(chg_date).or_default().insert(ltd);
        if !rec[desc_i].trim().is_empty() {
            entry.1 = rec[desc_i].trim().to_string();
        }
    }

    let mut out = Vec::new();
    let mut conflicts = Vec::new();
    for ((ex_dir, prod, cm), (revisions, desc)) in candidates {
        // Require the product to be strictly CASH-only (no PHYSICAL rows in HRD within [from_year, to_year]).
        if let Some(ms) = prod_methods.get(&(ex_dir.clone(), prod.clone())) {
            if ms.iter().any(|m| m.contains("PHYS")) {
                continue;
            }
        }
        // Take the authoritative Last Trading Day from the latest HRD Change Date (exchanges
        // routinely revise holiday schedules years before expiry, e.g. Juneteenth / Christmas).
        let Some((_latest_chg, dates)) = revisions.into_iter().next_back() else {
            continue;
        };
        if dates.len() != 1 {
            conflicts.push(format!("{ex_dir}/{prod} {cm}: conflicting LTDs {dates:?}"));
            continue;
        }
        let ltd = *dates.iter().next().unwrap();
        out.push(HrdContract {
            lseg_exchange_dir: ex_dir,
            lseg_product: prod,
            contract_month: cm,
            last_trading_day: ltd,
            description: desc,
        });
    }
    Ok((out, conflicts))
}

#[derive(Debug, Clone)]
pub struct HrdContract {
    pub lseg_exchange_dir: String,
    pub lseg_product: String,
    pub contract_month: Month,
    pub last_trading_day: NaiveDate,
    pub description: String,
}

/// Runs the hard verification gate against live PostgreSQL IBKR rows + `risk_days.csv`,
/// and (unless `dry_run`) writes verified `exchange_rule` + `hrd_ltd` rows into
/// `cme_roll.contract_deadlines`. A non-empty `products` limits every step to those products.
#[allow(clippy::too_many_arguments)]
pub async fn run_backfill(
    pool: &PgPool,
    schema: &str,
    from_year: i32,
    to_year: i32,
    risk_days_csv: Option<&Path>,
    hrd_csv: Option<&Path>,
    rics_csv: Option<&Path>,
    products: &[String],
    dry_run: bool,
) -> Result<BackfillSummary> {
    let wanted = |p: &str| products.is_empty() || products.iter().any(|x| x == p);
    validate_schema_name(schema)?;
    ensure_schema(pool, schema).await?;

    let cals = Calendars::build(from_year, to_year);
    let now = Utc::now();

    // Load live IBKR verification truth from PostgreSQL.
    let ibkr_sql = format!(
        "SELECT exchange, trading_class, contract_month, long_cutoff_local, short_cutoff_local \
         FROM {schema}.ibkr_physical_delivery_versions \
         WHERE is_latest = true AND active_in_latest_sync = true"
    );
    let ibkr_rows = sqlx::query(AssertSqlSafe(ibkr_sql)).fetch_all(pool).await?;
    type IbkrTruth = (Month, Option<NaiveDateTime>, Option<NaiveDateTime>);
    let mut ibkr_truth: BTreeMap<(String, String), Vec<IbkrTruth>> = BTreeMap::new();
    for r in ibkr_rows {
        let ex: String = r.try_get("exchange")?;
        let tc: String = r.try_get("trading_class")?;
        let cm_raw: String = r.try_get("contract_month")?;
        let cm = Month::parse(&format!("{}-{}", &cm_raw[0..4], &cm_raw[4..6]))?;
        let lc: Option<NaiveDateTime> = r.try_get("long_cutoff_local")?;
        let sc: Option<NaiveDateTime> = r.try_get("short_cutoff_local")?;
        ibkr_truth.entry((ex, tc)).or_default().push((cm, lc, sc));
    }

    // Load audited risk_days.csv for secondary historical verification.
    let mut risk_map: BTreeMap<(String, Month), (NaiveDate, String)> = BTreeMap::new();
    if let Some(p) = risk_days_csv {
        if p.is_file() {
            for rec in csv::Reader::from_path(p)?.deserialize::<RiskCsvRow>() {
                let r = rec?;
                let cm = Month::parse(&r.delivery_month)?;
                let rd = NaiveDate::parse_from_str(&r.risk_day, "%Y-%m-%d")?;
                risk_map.insert((r.product, cm), (rd, r.kind));
            }
        }
    }

    let mut rule_reports = Vec::with_capacity(PHYSICAL_RULES.len());
    let mut approved_rules: Vec<(&ProductDeadlineRule, usize)> = Vec::new();

    for rule in PHYSICAL_RULES.iter().filter(|r| wanted(r.lseg_product)) {
        let mut rep = RuleVerification {
            lseg_exchange_dir: rule.lseg_exchange_dir.into(),
            lseg_product: rule.lseg_product.into(),
            ibkr_exchange: rule.ibkr_exchange.into(),
            ibkr_trading_class: rule.ibkr_trading_class.into(),
            ibkr_checked: 0,
            ibkr_mismatches: Vec::new(),
            risk_days_checked: 0,
            risk_days_mismatches: Vec::new(),
            approved: false,
            rows_emitted: 0,
        };

        // Gate 1: 100% exact date + minute match on every live IBKR contract.
        if let Some(live) =
            ibkr_truth.get(&(rule.ibkr_exchange.into(), rule.ibkr_trading_class.into()))
        {
            for &(cm, lc_opt, sc_opt) in live {
                rep.ibkr_checked += 1;
                let exp_l = eval_side(&cals, rule.long_rule, cm);
                let exp_s = eval_side(&cals, rule.short_rule, cm);
                if exp_l != lc_opt {
                    rep.ibkr_mismatches
                        .push(format!("{cm} long: rule={exp_l:?} ibkr={lc_opt:?}"));
                }
                if exp_s != sc_opt {
                    rep.ibkr_mismatches
                        .push(format!("{cm} short: rule={exp_s:?} ibkr={sc_opt:?}"));
                }
            }
        }

        // Gate 2: 100% exact date match against audited risk_days.csv (within [from_year, to_year]).
        for ((prod, cm), (rd, kind)) in &risk_map {
            if prod != rule.lseg_product || cm.year() < from_year || cm.year() > to_year {
                continue;
            }
            rep.risk_days_checked += 1;
            let exp_side = if kind == "last_trading_day" {
                eval_side(&cals, rule.short_rule, *cm)
            } else {
                eval_side(&cals, rule.long_rule, *cm)
            };
            if exp_side.map(|dt| dt.date()) != Some(*rd) {
                rep.risk_days_mismatches
                    .push(format!("{cm} ({kind}): rule={exp_side:?} risk_days={rd}"));
            }
        }

        rep.approved = rep.ibkr_checked > 0
            && rep.ibkr_mismatches.is_empty()
            && rep.risk_days_mismatches.is_empty();
        if rep.approved {
            approved_rules.push((rule, rule_reports.len()));
        }
        rule_reports.push(rep);
    }

    let upsert_sql = format!(
        "INSERT INTO {schema}.contract_deadlines ( \
             conid, ibkr_exchange, ibkr_trading_class, lseg_exchange_dir, lseg_product, \
             contract_month, description, constraint_kind, direction, source, \
             deadline_local, timezone, deadline_utc, time_precision, cash_accounts_only, \
             liquid_time_limit, source_date_utc, fetched_utc, active_in_latest_sync \
         ) VALUES ( \
             $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,false,NULL,NULL,$15,false \
         ) ON CONFLICT (conid, constraint_kind, direction, source) DO UPDATE SET \
             description = EXCLUDED.description, \
             deadline_local = EXCLUDED.deadline_local, \
             timezone = EXCLUDED.timezone, \
             deadline_utc = EXCLUDED.deadline_utc, \
             time_precision = EXCLUDED.time_precision, \
             fetched_utc = EXCLUDED.fetched_utc"
    );

    let mut physical_rows_upserted = 0usize;
    let mut hrd_report = None;

    let mut tx = if !dry_run {
        Some(pool.begin().await.context("begin backfill transaction")?)
    } else {
        None
    };

    for (rule, idx) in &approved_rules {
        let tz = exchange_timezone(rule.ibkr_exchange)
            .with_context(|| format!("missing tz for {}", rule.ibkr_exchange))?;
        let tz_name = tz.name();
        let mut emitted = 0usize;
        for year in from_year..=to_year {
            for &m_num in rule.months {
                let cm = Month::new(year, m_num);
                let cm_iso = cm.to_string();
                let key = format!(
                    "lseg:{}:{}:{}",
                    rule.lseg_exchange_dir, rule.lseg_product, cm_iso
                );
                for (dir, side) in [
                    (Direction::Long, rule.long_rule),
                    (Direction::Short, rule.short_rule),
                ] {
                    let Some(local_dt) = eval_side(&cals, side, cm) else {
                        continue;
                    };
                    let utc_dt: Option<DateTime<Utc>> = local_to_utc(local_dt, tz);
                    if let Some(t) = tx.as_mut() {
                        sqlx::query(AssertSqlSafe(upsert_sql.clone()))
                            .bind(&key)
                            .bind(rule.ibkr_exchange)
                            .bind(rule.ibkr_trading_class)
                            .bind(rule.lseg_exchange_dir)
                            .bind(rule.lseg_product)
                            .bind(&cm_iso)
                            .bind(rule.description)
                            .bind(ConstraintKind::ExchangeCutoff.as_str())
                            .bind(dir.as_str())
                            .bind(SOURCE_EXCHANGE_RULE)
                            .bind(local_dt)
                            .bind(tz_name)
                            .bind(utc_dt)
                            .bind(TimePrecision::Minute.as_str())
                            .bind(now)
                            .execute(&mut **t)
                            .await?;
                    }
                    emitted += 1;
                    physical_rows_upserted += 1;
                }
            }
        }
        rule_reports[*idx].rows_emitted = emitted;
    }

    // Backfill cash-settled contracts from LSEG HRD + audited risk_days.csv fallback for HRD gaps.
    let mut hrd_loaded_keys: BTreeSet<(String, Month)> = BTreeSet::new();
    if let (Some(hp), Some(rp)) = (hrd_csv, rics_csv) {
        ensure!(hp.is_file(), "HRD CSV not found: {}", hp.display());
        ensure!(rp.is_file(), "RICs CSV not found: {}", rp.display());
        let (mut contracts, mut conflicts) =
            extract_hrd_cash_deadlines(hp, rp, from_year, to_year)?;
        let all_contracts = contracts.clone();
        contracts.retain(|c| wanted(&c.lseg_product));
        let mut prods = BTreeSet::new();
        let mut minute_c = 0usize;
        let mut date_only_c = 0usize;
        for c in &contracts {
            hrd_loaded_keys.insert((c.lseg_product.clone(), c.contract_month));
            prods.insert((c.lseg_exchange_dir.clone(), c.lseg_product.clone()));
            let cm_iso = c.contract_month.to_string();
            let key = format!("lseg:{}:{}:{}", c.lseg_exchange_dir, c.lseg_product, cm_iso);
            let (ibkr_ex, tz_opt, local_dt, utc_opt, prec) = if let Some((ex_code, tz, hh, mm)) =
                verified_cash_halt_time(&c.lseg_exchange_dir, &c.lseg_product)
            {
                minute_c += 1;
                let dt = NaiveDateTime::new(
                    c.last_trading_day,
                    NaiveTime::from_hms_opt(hh, mm, 0).unwrap(),
                );
                (
                    ex_code.to_string(),
                    Some(tz.name().to_string()),
                    dt,
                    local_to_utc(dt, tz),
                    TimePrecision::Minute,
                )
            } else {
                date_only_c += 1;
                let dt = NaiveDateTime::new(
                    c.last_trading_day,
                    NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
                );
                (
                    c.lseg_exchange_dir.to_uppercase(),
                    None,
                    dt,
                    None,
                    TimePrecision::DateOnly,
                )
            };
            for dir in [Direction::Long, Direction::Short] {
                if let Some(t) = tx.as_mut() {
                    sqlx::query(AssertSqlSafe(upsert_sql.clone()))
                        .bind(&key)
                        .bind(&ibkr_ex)
                        .bind(&c.lseg_product)
                        .bind(&c.lseg_exchange_dir)
                        .bind(&c.lseg_product)
                        .bind(&cm_iso)
                        .bind(&c.description)
                        .bind(ConstraintKind::ExchangeCutoff.as_str())
                        .bind(dir.as_str())
                        .bind(SOURCE_HRD_LTD)
                        .bind(local_dt)
                        .bind(&tz_opt)
                        .bind(utc_opt)
                        .bind(prec.as_str())
                        .bind(now)
                        .execute(&mut **t)
                        .await?;
                }
            }
        }

        // Supplement any pure cash-settled contract audited in `risk_days.csv` that was omitted
        // by LSEG HRD (e.g. `YM 2020-09`, `YM 2027-06/09/12`, `RTY 2027-09`).
        let physical_prods: BTreeSet<&str> =
            PHYSICAL_RULES.iter().map(|r| r.lseg_product).collect();
        let mut risk_supplemented = 0usize;
        for ((prod, cm), (rd, kind)) in &risk_map {
            if kind != "last_trading_day"
                || !wanted(prod)
                || cm.year() < from_year
                || cm.year() > to_year
                || physical_prods.contains(prod.as_str())
                || hrd_loaded_keys.contains(&(prod.clone(), *cm))
            {
                continue;
            }
            let Some(ex_dir) = exchange_of_product(prod) else {
                continue;
            };
            let cm_iso = cm.to_string();
            let key = format!("lseg:{ex_dir}:{prod}:{cm_iso}");
            let (ibkr_ex, tz_opt, local_dt, utc_opt, prec) =
                if let Some((ex_code, tz, hh, mm)) = verified_cash_halt_time(ex_dir, prod) {
                    minute_c += 1;
                    let dt = NaiveDateTime::new(*rd, NaiveTime::from_hms_opt(hh, mm, 0).unwrap());
                    (
                        ex_code.to_string(),
                        Some(tz.name().to_string()),
                        dt,
                        local_to_utc(dt, tz),
                        TimePrecision::Minute,
                    )
                } else {
                    date_only_c += 1;
                    let dt = NaiveDateTime::new(*rd, NaiveTime::from_hms_opt(0, 0, 0).unwrap());
                    (
                        ex_dir.to_uppercase(),
                        None,
                        dt,
                        None,
                        TimePrecision::DateOnly,
                    )
                };
            let desc = format!("{prod} {cm_iso} (audited risk_days.csv)");
            for dir in [Direction::Long, Direction::Short] {
                if let Some(t) = tx.as_mut() {
                    sqlx::query(AssertSqlSafe(upsert_sql.clone()))
                        .bind(&key)
                        .bind(&ibkr_ex)
                        .bind(prod)
                        .bind(ex_dir)
                        .bind(prod)
                        .bind(&cm_iso)
                        .bind(&desc)
                        .bind(ConstraintKind::ExchangeCutoff.as_str())
                        .bind(dir.as_str())
                        .bind(SOURCE_RISK_DAYS_AUDITED)
                        .bind(local_dt)
                        .bind(&tz_opt)
                        .bind(utc_opt)
                        .bind(prec.as_str())
                        .bind(now)
                        .execute(&mut **t)
                        .await?;
                }
            }
            risk_supplemented += 1;
            prods.insert((ex_dir.to_string(), prod.clone()));
        }

        let mut rule_filled = Vec::new();
        for rule in CASH_RULES.iter().filter(|r| wanted(r.lseg_product)) {
            let (ex_dir, prod) = (rule.lseg_exchange_dir, rule.lseg_product);
            let gaps = match cash_rule_gaps(&cals, rule, &all_contracts, from_year, to_year) {
                Ok(g) => g,
                Err(wrong) => {
                    conflicts.push(format!("{ex_dir}/{prod}: rule not used: {wrong:?}"));
                    continue;
                }
            };
            for (cm, date) in gaps {
                let local_dt = date.and_time(NaiveTime::MIN);
                for dir in [Direction::Long, Direction::Short] {
                    if let Some(t) = tx.as_mut() {
                        sqlx::query(AssertSqlSafe(upsert_sql.clone()))
                            .bind(format!("lseg:{ex_dir}:{prod}:{cm}"))
                            .bind(ex_dir.to_uppercase())
                            .bind(prod)
                            .bind(ex_dir)
                            .bind(prod)
                            .bind(cm.to_string())
                            .bind(format!("{prod} {cm} (rule, not in HRD)"))
                            .bind(ConstraintKind::ExchangeCutoff.as_str())
                            .bind(dir.as_str())
                            .bind(SOURCE_EXCHANGE_RULE)
                            .bind(local_dt)
                            .bind(None::<String>)
                            .bind(None::<DateTime<Utc>>)
                            .bind(TimePrecision::DateOnly.as_str())
                            .bind(now)
                            .execute(&mut **t)
                            .await?;
                    }
                }
                rule_filled.push(format!("{prod} {cm} {date}"));
            }
        }

        hrd_report = Some(HrdBackfillReport {
            products_loaded: prods.len(),
            contracts_loaded: contracts.len() + risk_supplemented,
            minute_precision_contracts: minute_c,
            date_only_contracts: date_only_c,
            skipped_conflicts: conflicts,
            rule_filled,
        });
    }

    if let Some(t) = tx {
        t.commit().await.context("commit deadlines backfill tx")?;
    }

    let approved_count = approved_rules.len();
    let total = rule_reports.len();
    Ok(BackfillSummary {
        from_year,
        to_year,
        physical_rules_total: total,
        physical_rules_approved: approved_count,
        physical_rules_rejected: total - approved_count,
        physical_rows_upserted,
        hrd_report,
        rules: rule_reports,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn deterministic_formulas_match_known_exchange_calendars() {
        let cals = Calendars::build(2020, 2028);

        // TY 2026-12: first intention day = 2026-11-27, LTD = 2026-12-21
        let ty = PHYSICAL_RULES
            .iter()
            .find(|r| r.lseg_product == "TY")
            .unwrap();
        assert_eq!(
            eval_side(&cals, ty.long_rule, Month::new(2026, 12))
                .unwrap()
                .date(),
            d("2026-11-27")
        );
        assert_eq!(
            eval_side(&cals, ty.short_rule, Month::new(2026, 12))
                .unwrap()
                .date(),
            d("2026-12-21")
        );

        // CL 2026-11 (CLX26): Oct 25 2026 is Sunday -> 4th BD before = 2026-10-20
        let cl = PHYSICAL_RULES
            .iter()
            .find(|r| r.lseg_product == "CL")
            .unwrap();
        assert_eq!(
            eval_side(&cals, cl.long_rule, Month::new(2026, 11))
                .unwrap()
                .date(),
            d("2026-10-20")
        );

        // FGBL 2026-12: Dec 10 2026 is Thursday -> 2 BD before = 2026-12-08
        let fgbl = PHYSICAL_RULES
            .iter()
            .find(|r| r.lseg_product == "FGBL")
            .unwrap();
        assert_eq!(
            eval_side(&cals, fgbl.long_rule, Month::new(2026, 12))
                .unwrap()
                .date(),
            d("2026-12-08")
        );

        // CD 2026-12: 3rd Wednesday = Dec 16 -> 1 BD before = 2026-12-15
        let cd = PHYSICAL_RULES
            .iter()
            .find(|r| r.lseg_product == "CD")
            .unwrap();
        assert_eq!(
            eval_side(&cals, cd.long_rule, Month::new(2026, 12))
                .unwrap()
                .date(),
            d("2026-12-15")
        );
    }

    #[test]
    fn bitcoin_rule_fills_months_missing_from_hrd() {
        let cals = Calendars::build(2020, 2028);
        let hrd = |y, m, day: &str| HrdContract {
            lseg_exchange_dir: "cme".into(),
            lseg_product: "BTC".into(),
            contract_month: Month::new(y, m),
            last_trading_day: d(day),
            description: String::new(),
        };
        let rule = &CASH_RULES[0];
        // Christmas and Good Friday move the date; Boxing Day (London only) does not.
        let mut known = vec![
            hrd(2020, 12, "2020-12-24"),
            hrd(2021, 12, "2021-12-31"),
            hrd(2024, 3, "2024-03-28"),
            hrd(2025, 12, "2025-12-26"),
            hrd(2026, 12, "2026-12-24"),
            hrd(2027, 3, "2027-03-25"),
        ];
        let gaps = cash_rule_gaps(&cals, rule, &known, 2027, 2027).unwrap();
        assert_eq!(gaps.len(), 11);
        assert_eq!(gaps[0], (Month::new(2027, 1), d("2027-01-29")));
        assert_eq!(gaps[1], (Month::new(2027, 2), d("2027-02-26")));
        // Ether has no HRD rows: every month comes from the rule.
        let eth = cash_rule_gaps(&cals, &CASH_RULES[1], &known, 2026, 2026).unwrap();
        assert_eq!(eth.len(), 12);
        assert_eq!(eth[8], (Month::new(2026, 9), d("2026-09-25")));
        known.push(hrd(2026, 5, "2026-05-28"));
        assert!(cash_rule_gaps(&cals, rule, &known, 2027, 2027).is_err());
        assert!(cash_rule_gaps(&cals, rule, &[], 2027, 2027).is_err());
    }

    #[test]
    fn hrd_extract_uses_latest_change_date_and_ignores_pre_window_physical_rows() {
        let dir = std::env::temp_dir().join(format!("cme_roll_hrd_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let rics_p = dir.join("rics.csv");
        let hrd_p = dir.join("hrd.csv");
        std::fs::write(
            &rics_p,
            "ric,product,exchange_dir\nMFSM6,MFS,ice_us\nHRCF0,HRC,nymex\n",
        )
        .unwrap();
        std::fs::write(
            &hrd_p,
            "RIC,Method of Delivery,Last Trading Day,Security Description,Change Date\n\
             MFSM6,CASH,06/18/2026,MSCI EAFE JUN6,04/30/2023\n\
             MFSM6,CASH,06/19/2026,MSCI EAFE JUN6,06/24/2025\n\
             HRCF0,PHYSICAL,01/26/2010,H R STEEL JAN0,01/01/2010\n\
             HRCF0,CASH,01/28/2020,H R STEEL JAN0,01/12/2017\n",
        )
        .unwrap();

        let (contracts, conflicts) =
            extract_hrd_cash_deadlines(&hrd_p, &rics_p, 2020, 2027).unwrap();
        let _ = std::fs::remove_dir_all(&dir);

        assert!(conflicts.is_empty(), "unexpected conflicts: {conflicts:?}");
        assert_eq!(contracts.len(), 2);
        let mfs = contracts.iter().find(|c| c.lseg_product == "MFS").unwrap();
        assert_eq!(mfs.contract_month, Month::new(2026, 6));
        assert_eq!(mfs.last_trading_day, d("2026-06-19"));

        let hrc = contracts.iter().find(|c| c.lseg_product == "HRC").unwrap();
        assert_eq!(hrc.contract_month, Month::new(2020, 1));
        assert_eq!(hrc.last_trading_day, d("2020-01-28"));
    }
}
