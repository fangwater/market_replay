//! IBKR physical delivery cutoffs & broker liquidation deadlines.
//!
//! Fetches `https://www.interactivebrokers.com/webrest/futures/physicaldelivery`, archives the
//! immutable raw JSON payload on NVMe, normalizes local timestamps + exchange IANA timezones into
//! UTC instants, cross-checks against `config/cme_roll/risk_days.csv`, and writes an incremental
//! versioned history + normalized Layer-2 `contract_deadlines` table into PostgreSQL
//! `market_metadata.cme_roll`.
use anyhow::{anyhow, bail, ensure, Context, Result};
use chrono::{DateTime, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, PgPool, Row};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

pub const DEFAULT_SOURCE_URL: &str =
    "https://www.interactivebrokers.com/webrest/futures/physicaldelivery";
pub const DEFAULT_DATABASE_URL: &str = "postgresql:///market_metadata?host=%2Fmnt%2Fnvme-raid0-28t%2Ffanghaizhou%2Fpostgresql%2Fdomestic_futures%2F16%2Frun&port=5433&user=u171";
pub const DEFAULT_SCHEMA: &str = "cme_roll";
pub const SOURCE_TAG: &str = "ibkr_physicaldelivery";

const ADVISORY_LOCK_KEY: i64 = 7_421_883_901;
const SCHEMA_SQL: &str = include_str!("../sql/ibkr_physical_delivery.sql");

/// One JSON element returned by IBKR `/webrest/futures/physicaldelivery`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RawIbkrRow {
    #[serde(default)]
    pub date: Option<String>,
    pub exchange: String,
    pub trading_class: String,
    #[serde(rename = "type")]
    pub contract_type: String,
    pub contract_month: String,
    pub conid: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub cash_accounts_only: String,
    #[serde(default)]
    pub liquid_time_limit: String,
    #[serde(default)]
    pub holiday_dates: Option<String>,
    #[serde(default)]
    pub long_fut_calls_short_puts_cut_off: Option<String>,
    #[serde(default)]
    pub short_fut_calls_long_puts_cut_off: Option<String>,
    #[serde(default)]
    pub long_fut_calls_short_puts_liq: Option<String>,
    #[serde(default)]
    pub short_fut_calls_long_puts_liq: Option<String>,
}

/// Verified mapping from `(ibkr_exchange, ibkr_trading_class)` to LSEG product & exchange timezone.
#[derive(Debug, Clone, Deserialize)]
pub struct ProductMapEntry {
    pub ibkr_exchange: String,
    pub ibkr_trading_class: String,
    pub lseg_exchange_dir: String,
    pub lseg_product: String,
    pub exchange_tz: String,
    #[serde(default)]
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct NormalizedIbkrRow {
    pub conid: String,
    pub record_hash: String,
    pub exchange: String,
    pub trading_class: String,
    pub contract_type: String,
    pub contract_month_raw: String,
    pub contract_month_iso: String,
    pub description: String,
    pub cash_accounts_only: bool,
    pub liquid_time_limit: String,
    pub holiday_dates: Option<String>,
    pub long_cutoff_raw: Option<String>,
    pub short_cutoff_raw: Option<String>,
    pub long_liq_raw: Option<String>,
    pub short_liq_raw: Option<String>,
    pub exchange_tz: Option<String>,
    pub long_cutoff_local: Option<NaiveDateTime>,
    pub short_cutoff_local: Option<NaiveDateTime>,
    pub long_liq_local: Option<NaiveDateTime>,
    pub short_liq_local: Option<NaiveDateTime>,
    pub long_cutoff_utc: Option<DateTime<Utc>>,
    pub short_cutoff_utc: Option<DateTime<Utc>>,
    pub long_liq_utc: Option<DateTime<Utc>>,
    pub short_liq_utc: Option<DateTime<Utc>>,
    pub source_date_utc: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CrossCheckMismatch {
    pub lseg_product: String,
    pub contract_month: String,
    pub risk_day: String,
    pub risk_kind: String,
    pub ibkr_exchange: String,
    pub ibkr_trading_class: String,
    pub conid: String,
    pub ibkr_long_cutoff_date: Option<String>,
    pub ibkr_short_cutoff_date: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CrossCheckReport {
    pub checked: usize,
    pub matched: usize,
    pub mismatches: Vec<CrossCheckMismatch>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncSummary {
    pub status: String,
    pub updated_at_utc: DateTime<Utc>,
    pub source_url: String,
    pub source_date_utc: Option<DateTime<Utc>>,
    pub raw_sha256: String,
    pub raw_path: Option<String>,
    pub row_count: usize,
    pub exchange_count: usize,
    pub product_count: usize,
    pub mapped_lseg_products: usize,
    pub unmapped_exchanges: Vec<String>,
    pub inserted: usize,
    pub modified: usize,
    pub unchanged: usize,
    pub deactivated: usize,
    pub deadlines_upserted: usize,
    pub cross_check_checked: usize,
    pub cross_check_mismatches: usize,
    pub mismatch_details: Vec<CrossCheckMismatch>,
}

/// Validates a PostgreSQL schema identifier (ASCII lowercase letters, digits, underscore).
pub fn validate_schema_name(schema: &str) -> Result<()> {
    ensure!(
        !schema.is_empty()
            && schema
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && schema
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_lowercase() || b == b'_'),
        "invalid schema name: {schema:?}"
    );
    Ok(())
}

/// Maps verified IBKR exchange codes to their local exchange IANA timezone.
/// Returns `None` for any unknown exchange (never guesses).
pub fn exchange_timezone(exchange: &str) -> Option<Tz> {
    use chrono_tz::{America, Asia, Europe};
    match exchange.trim() {
        "CBOT" | "CME" => Some(America::Chicago),
        "COMEX" | "NYMEX" | "NYBOT" | "ICEUS" => Some(America::New_York),
        "CDE" => Some(America::Toronto),
        "MEXDER" => Some(America::Mexico_City),
        "EUREX" => Some(Europe::Berlin),
        "ENDEX" => Some(Europe::Amsterdam),
        "MATIF" => Some(Europe::Paris),
        "ICEEU" | "ICEEUSOFT" | "IPE" => Some(Europe::London),
        "OSE.JPN" => Some(Asia::Tokyo),
        "BURSAMY" => Some(Asia::Kuala_Lumpur),
        "KSE" => Some(Asia::Seoul),
        "SGX" => Some(Asia::Singapore),
        "HKFE" => Some(Asia::Hong_Kong),
        _ => None,
    }
}

/// Parses IBKR local timestamp strings such as `"20261125 720"` (07:20) or `"20261127 1515"` (15:15).
pub fn parse_ibkr_local_datetime(raw: &str) -> Result<NaiveDateTime> {
    let trimmed = raw.trim();
    let mut parts = trimmed.split_whitespace();
    let d = parts
        .next()
        .ok_or_else(|| anyhow!("empty IBKR datetime: {raw:?}"))?;
    let t = parts
        .next()
        .ok_or_else(|| anyhow!("missing time component in IBKR datetime: {raw:?}"))?;
    ensure!(
        parts.next().is_none(),
        "unexpected extra tokens in IBKR datetime: {raw:?}"
    );
    ensure!(
        d.len() == 8 && d.bytes().all(|b| b.is_ascii_digit()),
        "invalid date part in IBKR datetime: {raw:?}"
    );
    ensure!(
        (t.len() == 3 || t.len() == 4) && t.bytes().all(|b| b.is_ascii_digit()),
        "invalid time part in IBKR datetime: {raw:?}"
    );
    let year: i32 = d[0..4].parse()?;
    let month: u32 = d[4..6].parse()?;
    let day: u32 = d[6..8].parse()?;
    let (hour_str, min_str) = if t.len() == 3 {
        (&t[0..1], &t[1..3])
    } else {
        (&t[0..2], &t[2..4])
    };
    let hour: u32 = hour_str.parse()?;
    let min: u32 = min_str.parse()?;
    let date = NaiveDate::from_ymd_opt(year, month, day)
        .ok_or_else(|| anyhow!("invalid calendar date in IBKR datetime: {raw:?}"))?;
    let time = NaiveTime::from_hms_opt(hour, min, 0)
        .ok_or_else(|| anyhow!("invalid clock time in IBKR datetime: {raw:?}"))?;
    Ok(NaiveDateTime::new(date, time))
}

/// Converts a local exchange datetime to UTC using the given IANA timezone.
/// On ambiguous DST fall-back times, returns the earlier instant (conservative for deadlines).
pub fn local_to_utc(dt: NaiveDateTime, tz: Tz) -> Option<DateTime<Utc>> {
    match tz.from_local_datetime(&dt) {
        LocalResult::Single(t) => Some(t.with_timezone(&Utc)),
        LocalResult::Ambiguous(early, _late) => Some(early.with_timezone(&Utc)),
        LocalResult::None => None,
    }
}

/// Converts `"202612"` -> `"2026-12"`.
pub fn normalize_contract_month(raw: &str) -> Result<String> {
    let s = raw.trim();
    ensure!(
        s.len() == 6 && s.bytes().all(|b| b.is_ascii_digit()),
        "invalid IBKR contractMonth: {raw:?}"
    );
    let m: u32 = s[4..6].parse()?;
    ensure!(
        (1..=12).contains(&m),
        "invalid month in contractMonth: {raw:?}"
    );
    Ok(format!("{}-{}", &s[0..4], &s[4..6]))
}

fn clean_opt(opt: &Option<String>) -> Option<String> {
    opt.as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Computes the canonical content hash for one IBKR contract record (excludes the volatile
/// fetch `date` field so unchanged contracts keep the same hash across daily runs).
fn compute_record_hash(
    conid: &str,
    exchange: &str,
    trading_class: &str,
    contract_type: &str,
    contract_month: &str,
    description: &str,
    cash_accounts_only: bool,
    liquid_time_limit: &str,
    holiday_dates: Option<&str>,
    long_cutoff: Option<&str>,
    short_cutoff: Option<&str>,
    long_liq: Option<&str>,
    short_liq: Option<&str>,
) -> String {
    let canonical = format!(
        "v1|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        conid,
        exchange,
        trading_class,
        contract_type,
        contract_month,
        description,
        if cash_accounts_only { "1" } else { "0" },
        liquid_time_limit,
        holiday_dates.unwrap_or(""),
        long_cutoff.unwrap_or(""),
        short_cutoff.unwrap_or(""),
        long_liq.unwrap_or(""),
        short_liq.unwrap_or(""),
    );
    sha256_hex(canonical.as_bytes())
}

pub fn normalize_row(raw: &RawIbkrRow) -> Result<NormalizedIbkrRow> {
    let conid = raw.conid.trim().to_string();
    ensure!(!conid.is_empty(), "empty conid in IBKR row");
    let exchange = raw.exchange.trim().to_string();
    ensure!(!exchange.is_empty(), "empty exchange for conid {conid}");
    let trading_class = raw.trading_class.trim().to_string();
    let contract_type = raw.contract_type.trim().to_string();
    let contract_month_raw = raw.contract_month.trim().to_string();
    let contract_month_iso = normalize_contract_month(&contract_month_raw)?;
    let description = raw.description.trim().to_string();
    let cash_accounts_only = match raw.cash_accounts_only.trim() {
        "0" | "" | "false" | "False" => false,
        "1" | "true" | "True" => true,
        other => bail!("unexpected cashAccountsOnly value {other:?} for conid {conid}"),
    };
    let liquid_time_limit = raw.liquid_time_limit.trim().to_string();
    let holiday_dates = clean_opt(&raw.holiday_dates);
    let long_cutoff_raw = clean_opt(&raw.long_fut_calls_short_puts_cut_off);
    let short_cutoff_raw = clean_opt(&raw.short_fut_calls_long_puts_cut_off);
    let long_liq_raw = clean_opt(&raw.long_fut_calls_short_puts_liq);
    let short_liq_raw = clean_opt(&raw.short_fut_calls_long_puts_liq);

    let parse_opt = |opt: &Option<String>, label: &str| -> Result<Option<NaiveDateTime>> {
        match opt {
            Some(s) => Ok(Some(parse_ibkr_local_datetime(s).with_context(|| {
                format!("parse {label} for {exchange}/{trading_class}/{contract_month_raw} (conid={conid})")
            })?)),
            None => Ok(None),
        }
    };

    let long_cutoff_local = parse_opt(&long_cutoff_raw, "longCutoff")?;
    let short_cutoff_local = parse_opt(&short_cutoff_raw, "shortCutoff")?;
    let long_liq_local = parse_opt(&long_liq_raw, "longLiq")?;
    let short_liq_local = parse_opt(&short_liq_raw, "shortLiq")?;

    let tz = exchange_timezone(&exchange);
    let exchange_tz = tz.map(|z| z.name().to_string());
    let to_utc = |dt: Option<NaiveDateTime>| dt.and_then(|d| tz.and_then(|z| local_to_utc(d, z)));

    let source_date_utc = match clean_opt(&raw.date) {
        Some(s) => Some(
            DateTime::parse_from_rfc3339(&s)
                .with_context(|| format!("parse IBKR source date {s:?} for conid {conid}"))?
                .with_timezone(&Utc),
        ),
        None => None,
    };

    let record_hash = compute_record_hash(
        &conid,
        &exchange,
        &trading_class,
        &contract_type,
        &contract_month_raw,
        &description,
        cash_accounts_only,
        &liquid_time_limit,
        holiday_dates.as_deref(),
        long_cutoff_raw.as_deref(),
        short_cutoff_raw.as_deref(),
        long_liq_raw.as_deref(),
        short_liq_raw.as_deref(),
    );

    Ok(NormalizedIbkrRow {
        conid,
        record_hash,
        exchange,
        trading_class,
        contract_type,
        contract_month_raw,
        contract_month_iso,
        description,
        cash_accounts_only,
        liquid_time_limit,
        holiday_dates,
        long_cutoff_raw,
        short_cutoff_raw,
        long_liq_raw,
        short_liq_raw,
        exchange_tz,
        long_cutoff_local,
        short_cutoff_local,
        long_liq_local,
        short_liq_local,
        long_cutoff_utc: to_utc(long_cutoff_local),
        short_cutoff_utc: to_utc(short_cutoff_local),
        long_liq_utc: to_utc(long_liq_local),
        short_liq_utc: to_utc(short_liq_local),
        source_date_utc,
    })
}

/// Parses raw JSON bytes from IBKR into normalized rows and deduplication check.
pub fn parse_payload(bytes: &[u8]) -> Result<(String, Vec<NormalizedIbkrRow>)> {
    let raw_sha256 = sha256_hex(bytes);
    let raw_rows: Vec<RawIbkrRow> =
        serde_json::from_slice(bytes).context("parse IBKR physicaldelivery JSON array")?;
    ensure!(
        !raw_rows.is_empty(),
        "IBKR physicaldelivery returned an empty JSON array"
    );
    let mut seen = BTreeSet::new();
    let mut rows = Vec::with_capacity(raw_rows.len());
    for r in &raw_rows {
        let norm = normalize_row(r)?;
        ensure!(
            seen.insert(norm.conid.clone()),
            "duplicate conid {} in IBKR payload",
            norm.conid
        );
        rows.push(norm);
    }
    Ok((raw_sha256, rows))
}

/// Loads `config/cme_roll/ibkr_product_map.csv` keyed by `(ibkr_exchange, ibkr_trading_class)`.
pub fn load_product_map(path: &Path) -> Result<BTreeMap<(String, String), ProductMapEntry>> {
    let mut rdr = csv::Reader::from_path(path)
        .with_context(|| format!("open IBKR product map {}", path.display()))?;
    let mut map = BTreeMap::new();
    for rec in rdr.deserialize::<ProductMapEntry>() {
        let entry = rec.with_context(|| format!("parse row in {}", path.display()))?;
        let key = (
            entry.ibkr_exchange.trim().to_string(),
            entry.ibkr_trading_class.trim().to_string(),
        );
        ensure!(
            map.insert(key.clone(), entry).is_none(),
            "duplicate mapping for {:?} in {}",
            key,
            path.display()
        );
    }
    Ok(map)
}

#[derive(Deserialize)]
struct RiskDayCsvRow {
    product: String,
    delivery_month: String,
    risk_day: String,
    kind: String,
}

/// Cross-checks mapped IBKR contracts against `config/cme_roll/risk_days.csv`.
pub fn cross_check_risk_days(
    rows: &[NormalizedIbkrRow],
    product_map: &BTreeMap<(String, String), ProductMapEntry>,
    risk_days_csv: &Path,
) -> Result<CrossCheckReport> {
    let mut rdr = csv::Reader::from_path(risk_days_csv)
        .with_context(|| format!("open risk days CSV {}", risk_days_csv.display()))?;
    let mut risk_map: BTreeMap<(String, String), (String, String)> = BTreeMap::new();
    for rec in rdr.deserialize::<RiskDayCsvRow>() {
        let r = rec?;
        risk_map.insert((r.product, r.delivery_month), (r.risk_day, r.kind));
    }

    let mut report = CrossCheckReport::default();
    for row in rows {
        let Some(mapping) = product_map.get(&(row.exchange.clone(), row.trading_class.clone()))
        else {
            continue;
        };
        let Some((risk_day, risk_kind)) =
            risk_map.get(&(mapping.lseg_product.clone(), row.contract_month_iso.clone()))
        else {
            continue;
        };
        report.checked += 1;
        let long_date = row
            .long_cutoff_local
            .map(|dt| dt.date().format("%Y-%m-%d").to_string());
        let short_date = row
            .short_cutoff_local
            .map(|dt| dt.date().format("%Y-%m-%d").to_string());

        let expected_matches = match risk_kind.as_str() {
            "last_trading_day" => {
                short_date.as_deref() == Some(risk_day.as_str())
                    || long_date.as_deref() == Some(risk_day.as_str())
            }
            _ => long_date.as_deref() == Some(risk_day.as_str()),
        };

        if expected_matches {
            report.matched += 1;
        } else {
            report.mismatches.push(CrossCheckMismatch {
                lseg_product: mapping.lseg_product.clone(),
                contract_month: row.contract_month_iso.clone(),
                risk_day: risk_day.clone(),
                risk_kind: risk_kind.clone(),
                ibkr_exchange: row.exchange.clone(),
                ibkr_trading_class: row.trading_class.clone(),
                conid: row.conid.clone(),
                ibkr_long_cutoff_date: long_date,
                ibkr_short_cutoff_date: short_date,
            });
        }
    }
    Ok(report)
}

/// Atomically writes bytes to `path` via temp file + rename in the same directory.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create parent dir {}", parent.display()))?;
    }
    let tmp = path.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    fs::write(&tmp, bytes).with_context(|| format!("write temp file {}", tmp.display()))?;
    fs::rename(&tmp, path)
        .with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))?;
    Ok(())
}

/// Saves the immutable raw JSON snapshot under `<state_dir>/snapshots/<YYYYMMDD>/`.
pub fn archive_raw_snapshot(
    state_dir: &Path,
    fetched_utc: DateTime<Utc>,
    raw_sha256: &str,
    bytes: &[u8],
) -> Result<PathBuf> {
    let day = fetched_utc.format("%Y%m%d").to_string();
    let ts = fetched_utc.format("%Y%m%dT%H%M%SZ").to_string();
    let short = &raw_sha256[..12];
    let path = state_dir
        .join("snapshots")
        .join(day)
        .join(format!("{ts}_{short}.json"));
    write_atomic(&path, bytes)?;
    Ok(path)
}

/// Ensures the schema and tables exist idempotently.
pub async fn ensure_schema(pool: &PgPool, schema: &str) -> Result<()> {
    validate_schema_name(schema)?;
    let ddl = if schema == DEFAULT_SCHEMA {
        SCHEMA_SQL.to_string()
    } else {
        SCHEMA_SQL
            .replace(
                "CREATE SCHEMA IF NOT EXISTS cme_roll",
                &format!("CREATE SCHEMA IF NOT EXISTS {schema}"),
            )
            .replace("cme_roll.", &format!("{schema}."))
    };
    sqlx::raw_sql(AssertSqlSafe(ddl))
        .execute(pool)
        .await
        .with_context(|| format!("initialize IBKR delivery schema {schema}"))?;
    Ok(())
}

/// Persists a parsed IBKR snapshot into PostgreSQL in a single atomic transaction.
#[allow(clippy::too_many_arguments)]
pub async fn sync_to_db(
    pool: &PgPool,
    schema: &str,
    source_url: &str,
    fetched_utc: DateTime<Utc>,
    raw_sha256: &str,
    raw_path: &str,
    rows: &[NormalizedIbkrRow],
    product_map: &BTreeMap<(String, String), ProductMapEntry>,
    cross_check: &CrossCheckReport,
) -> Result<SyncSummary> {
    ensure_schema(pool, schema).await?;

    let mut tx = pool.begin().await.context("begin PostgreSQL transaction")?;

    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .fetch_one(&mut *tx)
        .await
        .context("acquire advisory lock")?;
    ensure!(locked, "another ibkr-delivery-sync transaction is running");

    // Load currently latest active/inactive hashes per conid.
    let existing_sql = format!(
        "SELECT conid, record_hash, active_in_latest_sync \
         FROM {schema}.ibkr_physical_delivery_versions WHERE is_latest = true"
    );
    let existing_rows = sqlx::query(AssertSqlSafe(existing_sql))
        .fetch_all(&mut *tx)
        .await?;
    let mut existing: BTreeMap<String, (String, bool)> = BTreeMap::new();
    for r in existing_rows {
        let conid: String = r.try_get("conid")?;
        let hash: String = r.try_get("record_hash")?;
        let active: bool = r.try_get("active_in_latest_sync")?;
        existing.insert(conid, (hash, active));
    }

    let mut inserted = 0usize;
    let mut modified = 0usize;
    let mut unchanged = 0usize;
    let mut deadlines_upserted = 0usize;

    let update_unchanged_sql = format!(
        "UPDATE {schema}.ibkr_physical_delivery_versions \
         SET last_seen_utc = $1, source_date_utc = $2, active_in_latest_sync = true \
         WHERE conid = $3 AND record_hash = $4"
    );
    let demote_old_sql = format!(
        "UPDATE {schema}.ibkr_physical_delivery_versions \
         SET is_latest = false, active_in_latest_sync = false \
         WHERE conid = $1 AND is_latest = true"
    );
    let upsert_version_sql = format!(
        "INSERT INTO {schema}.ibkr_physical_delivery_versions ( \
             conid, record_hash, exchange, trading_class, contract_type, contract_month, \
             description, cash_accounts_only, liquid_time_limit, holiday_dates, \
             long_cutoff_raw, short_cutoff_raw, long_liq_raw, short_liq_raw, \
             exchange_tz, long_cutoff_local, short_cutoff_local, long_liq_local, short_liq_local, \
             long_cutoff_utc, short_cutoff_utc, long_liq_utc, short_liq_utc, \
             source_date_utc, first_seen_utc, last_seen_utc, is_latest, active_in_latest_sync \
         ) VALUES ( \
             $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,true,true \
         ) ON CONFLICT (conid, record_hash) DO UPDATE SET \
             last_seen_utc = EXCLUDED.last_seen_utc, \
             source_date_utc = EXCLUDED.source_date_utc, \
             is_latest = true, \
             active_in_latest_sync = true"
    );
    let upsert_deadline_sql = format!(
        "INSERT INTO {schema}.contract_deadlines ( \
             conid, ibkr_exchange, ibkr_trading_class, lseg_exchange_dir, lseg_product, \
             contract_month, description, constraint_kind, direction, source, \
             deadline_local, timezone, deadline_utc, cash_accounts_only, liquid_time_limit, \
             source_date_utc, fetched_utc, active_in_latest_sync \
         ) VALUES ( \
             $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,true \
         ) ON CONFLICT (conid, constraint_kind, direction, source) DO UPDATE SET \
             ibkr_exchange = EXCLUDED.ibkr_exchange, \
             ibkr_trading_class = EXCLUDED.ibkr_trading_class, \
             lseg_exchange_dir = EXCLUDED.lseg_exchange_dir, \
             lseg_product = EXCLUDED.lseg_product, \
             contract_month = EXCLUDED.contract_month, \
             description = EXCLUDED.description, \
             deadline_local = EXCLUDED.deadline_local, \
             timezone = EXCLUDED.timezone, \
             deadline_utc = EXCLUDED.deadline_utc, \
             cash_accounts_only = EXCLUDED.cash_accounts_only, \
             liquid_time_limit = EXCLUDED.liquid_time_limit, \
             source_date_utc = EXCLUDED.source_date_utc, \
             fetched_utc = EXCLUDED.fetched_utc, \
             active_in_latest_sync = true"
    );

    let mut current_conids = Vec::with_capacity(rows.len());
    let mut exchanges = BTreeSet::new();
    let mut products = BTreeSet::new();
    let mut mapped_lseg = BTreeSet::new();
    let mut unmapped_exchanges = BTreeSet::new();
    let mut max_source_date: Option<DateTime<Utc>> = None;

    for row in rows {
        current_conids.push(row.conid.clone());
        exchanges.insert(row.exchange.clone());
        products.insert((row.exchange.clone(), row.trading_class.clone()));
        if row.exchange_tz.is_none() {
            unmapped_exchanges.insert(row.exchange.clone());
        }
        if let Some(d) = row.source_date_utc {
            max_source_date = Some(max_source_date.map_or(d, |cur| cur.max(d)));
        }

        match existing.get(&row.conid) {
            Some((prev_hash, _)) if prev_hash == &row.record_hash => {
                unchanged += 1;
                sqlx::query(AssertSqlSafe(update_unchanged_sql.clone()))
                    .bind(fetched_utc)
                    .bind(row.source_date_utc)
                    .bind(&row.conid)
                    .bind(&row.record_hash)
                    .execute(&mut *tx)
                    .await?;
            }
            prev => {
                if prev.is_some() {
                    modified += 1;
                    sqlx::query(AssertSqlSafe(demote_old_sql.clone()))
                        .bind(&row.conid)
                        .execute(&mut *tx)
                        .await?;
                } else {
                    inserted += 1;
                }
                sqlx::query(AssertSqlSafe(upsert_version_sql.clone()))
                    .bind(&row.conid)
                    .bind(&row.record_hash)
                    .bind(&row.exchange)
                    .bind(&row.trading_class)
                    .bind(&row.contract_type)
                    .bind(&row.contract_month_raw)
                    .bind(&row.description)
                    .bind(row.cash_accounts_only)
                    .bind(&row.liquid_time_limit)
                    .bind(&row.holiday_dates)
                    .bind(&row.long_cutoff_raw)
                    .bind(&row.short_cutoff_raw)
                    .bind(&row.long_liq_raw)
                    .bind(&row.short_liq_raw)
                    .bind(&row.exchange_tz)
                    .bind(row.long_cutoff_local)
                    .bind(row.short_cutoff_local)
                    .bind(row.long_liq_local)
                    .bind(row.short_liq_local)
                    .bind(row.long_cutoff_utc)
                    .bind(row.short_cutoff_utc)
                    .bind(row.long_liq_utc)
                    .bind(row.short_liq_utc)
                    .bind(row.source_date_utc)
                    .bind(fetched_utc)
                    .bind(fetched_utc)
                    .execute(&mut *tx)
                    .await?;
            }
        }

        let mapping = product_map.get(&(row.exchange.clone(), row.trading_class.clone()));
        let (lseg_ex, lseg_prod) = match mapping {
            Some(m) => {
                mapped_lseg.insert((m.lseg_exchange_dir.clone(), m.lseg_product.clone()));
                (
                    Some(m.lseg_exchange_dir.as_str()),
                    Some(m.lseg_product.as_str()),
                )
            }
            None => (None, None),
        };

        let items = [
            (
                "exchange_cutoff",
                "long",
                row.long_cutoff_local,
                row.long_cutoff_utc,
            ),
            (
                "exchange_cutoff",
                "short",
                row.short_cutoff_local,
                row.short_cutoff_utc,
            ),
            (
                "broker_liquidation",
                "long",
                row.long_liq_local,
                row.long_liq_utc,
            ),
            (
                "broker_liquidation",
                "short",
                row.short_liq_local,
                row.short_liq_utc,
            ),
        ];
        for (kind, dir, local_opt, utc_opt) in items {
            let Some(local_dt) = local_opt else {
                continue;
            };
            sqlx::query(AssertSqlSafe(upsert_deadline_sql.clone()))
                .bind(&row.conid)
                .bind(&row.exchange)
                .bind(&row.trading_class)
                .bind(lseg_ex)
                .bind(lseg_prod)
                .bind(&row.contract_month_iso)
                .bind(&row.description)
                .bind(kind)
                .bind(dir)
                .bind(SOURCE_TAG)
                .bind(local_dt)
                .bind(&row.exchange_tz)
                .bind(utc_opt)
                .bind(row.cash_accounts_only)
                .bind(&row.liquid_time_limit)
                .bind(row.source_date_utc)
                .bind(fetched_utc)
                .execute(&mut *tx)
                .await?;
            deadlines_upserted += 1;
        }
    }

    // Mark contracts no longer in IBKR's live list as inactive (preserving full history).
    let deactivate_versions_sql = format!(
        "UPDATE {schema}.ibkr_physical_delivery_versions \
         SET active_in_latest_sync = false \
         WHERE is_latest = true AND active_in_latest_sync = true AND NOT (conid = ANY($1))"
    );
    let deactivated = sqlx::query(AssertSqlSafe(deactivate_versions_sql))
        .bind(&current_conids)
        .execute(&mut *tx)
        .await?
        .rows_affected() as usize;

    let deactivate_deadlines_sql = format!(
        "UPDATE {schema}.contract_deadlines \
         SET active_in_latest_sync = false \
         WHERE source = $1 AND active_in_latest_sync = true AND NOT (conid = ANY($2))"
    );
    sqlx::query(AssertSqlSafe(deactivate_deadlines_sql))
        .bind(SOURCE_TAG)
        .bind(&current_conids)
        .execute(&mut *tx)
        .await?;

    let status = if !cross_check.mismatches.is_empty() {
        "warning_mismatch".to_string()
    } else if !unmapped_exchanges.is_empty() {
        "warning_unmapped_exchange".to_string()
    } else if inserted == 0 && modified == 0 && deactivated == 0 {
        "unchanged".to_string()
    } else {
        "ok".to_string()
    };

    let notes = if !cross_check.mismatches.is_empty() {
        Some(format!(
            "{} risk_days mismatches",
            cross_check.mismatches.len()
        ))
    } else if !unmapped_exchanges.is_empty() {
        Some(format!(
            "unmapped exchanges: {}",
            unmapped_exchanges
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(",")
        ))
    } else {
        None
    };

    let insert_run_sql = format!(
        "INSERT INTO {schema}.ibkr_delivery_sync_runs ( \
             fetched_utc, source_url, source_date_utc, raw_sha256, raw_path, \
             row_count, exchange_count, product_count, inserted_or_changed, unchanged, \
             deactivated, cross_check_checked, cross_check_mismatches, status, notes \
         ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)"
    );
    sqlx::query(AssertSqlSafe(insert_run_sql))
        .bind(fetched_utc)
        .bind(source_url)
        .bind(max_source_date)
        .bind(raw_sha256)
        .bind(raw_path)
        .bind(rows.len() as i32)
        .bind(exchanges.len() as i32)
        .bind(products.len() as i32)
        .bind((inserted + modified) as i32)
        .bind(unchanged as i32)
        .bind(deactivated as i32)
        .bind(cross_check.checked as i32)
        .bind(cross_check.mismatches.len() as i32)
        .bind(&status)
        .bind(notes)
        .execute(&mut *tx)
        .await?;

    tx.commit().await.context("commit IBKR delivery sync tx")?;

    Ok(SyncSummary {
        status,
        updated_at_utc: fetched_utc,
        source_url: source_url.to_string(),
        source_date_utc: max_source_date,
        raw_sha256: raw_sha256.to_string(),
        raw_path: Some(raw_path.to_string()),
        row_count: rows.len(),
        exchange_count: exchanges.len(),
        product_count: products.len(),
        mapped_lseg_products: mapped_lseg.len(),
        unmapped_exchanges: unmapped_exchanges.into_iter().collect(),
        inserted,
        modified,
        unchanged,
        deactivated,
        deadlines_upserted,
        cross_check_checked: cross_check.checked,
        cross_check_mismatches: cross_check.mismatches.len(),
        mismatch_details: cross_check.mismatches.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Timelike;

    #[test]
    fn parses_three_and_four_digit_ibkr_times() {
        let dt1 = parse_ibkr_local_datetime("20261125 720").unwrap();
        assert_eq!(dt1.date(), NaiveDate::from_ymd_opt(2026, 11, 25).unwrap());
        assert_eq!((dt1.time().hour(), dt1.time().minute()), (7, 20));

        let dt2 = parse_ibkr_local_datetime("20261127 1515").unwrap();
        assert_eq!(dt2.date(), NaiveDate::from_ymd_opt(2026, 11, 27).unwrap());
        assert_eq!((dt2.time().hour(), dt2.time().minute()), (15, 15));

        assert!(parse_ibkr_local_datetime("20261127 2515").is_err());
        assert!(parse_ibkr_local_datetime("20261127").is_err());
    }

    #[test]
    fn converts_exchange_local_to_utc_across_dst() {
        let chicago = exchange_timezone("CBOT").unwrap();
        // November 27, 2026 is CST (UTC-6): 15:15 CT -> 21:15 UTC
        let winter = parse_ibkr_local_datetime("20261127 1515").unwrap();
        let winter_utc = local_to_utc(winter, chicago).unwrap();
        assert_eq!(winter_utc.to_rfc3339(), "2026-11-27T21:15:00+00:00");

        // May 27, 2027 is CDT (UTC-5): 15:15 CT -> 20:15 UTC
        let summer = parse_ibkr_local_datetime("20270527 1515").unwrap();
        let summer_utc = local_to_utc(summer, chicago).unwrap();
        assert_eq!(summer_utc.to_rfc3339(), "2027-05-27T20:15:00+00:00");

        assert!(exchange_timezone("UNKNOWN_EX").is_none());
    }

    #[test]
    fn record_hash_ignores_volatile_fetch_date_and_detects_cutoff_change() {
        let base = br#"[{
            "date": "2026-11-29T15:00:02.000+00:00",
            "exchange": "CBOT",
            "tradingClass": "ZN",
            "type": "F",
            "contractMonth": "202612",
            "conid": "866514750",
            "description": "10-YR TREAS.",
            "cashAccountsOnly": "0",
            "liquidTimeLimit": "0:2",
            "holidayDates": null,
            "longFutCallsShortPutsCutOff": "20261127 1515",
            "shortFutCallsLongPutsCutOff": "20261221 1201",
            "longFutCallsShortPutsLiq": "20261127 1315",
            "shortFutCallsLongPutsLiq": "20261221 1001"
        }]"#;
        let next_day = br#"[{
            "date": "2026-11-30T15:00:02.000+00:00",
            "exchange": "CBOT",
            "tradingClass": "ZN",
            "type": "F",
            "contractMonth": "202612",
            "conid": "866514750",
            "description": "10-YR TREAS.",
            "cashAccountsOnly": "0",
            "liquidTimeLimit": "0:2",
            "holidayDates": null,
            "longFutCallsShortPutsCutOff": "20261127 1515",
            "shortFutCallsLongPutsCutOff": "20261221 1201",
            "longFutCallsShortPutsLiq": "20261127 1315",
            "shortFutCallsLongPutsLiq": "20261221 1001"
        }]"#;
        let changed = br#"[{
            "date": "2026-11-30T15:00:02.000+00:00",
            "exchange": "CBOT",
            "tradingClass": "ZN",
            "type": "F",
            "contractMonth": "202612",
            "conid": "866514750",
            "description": "10-YR TREAS.",
            "cashAccountsOnly": "0",
            "liquidTimeLimit": "0:2",
            "holidayDates": null,
            "longFutCallsShortPutsCutOff": "20261127 1515",
            "shortFutCallsLongPutsCutOff": "20261221 1201",
            "longFutCallsShortPutsLiq": "20261127 1215",
            "shortFutCallsLongPutsLiq": "20261221 1001"
        }]"#;
        let (_, r1) = parse_payload(base).unwrap();
        let (_, r2) = parse_payload(next_day).unwrap();
        let (_, r3) = parse_payload(changed).unwrap();
        assert_eq!(r1[0].record_hash, r2[0].record_hash);
        assert_ne!(r1[0].record_hash, r3[0].record_hash);
    }

    #[test]
    fn cross_check_catches_mismatch_and_accepts_exact_match() {
        let dir = tempfile::tempdir().unwrap();
        let map_path = dir.path().join("map.csv");
        let risk_path = dir.path().join("risk.csv");
        fs::write(
            &map_path,
            "ibkr_exchange,ibkr_trading_class,lseg_exchange_dir,lseg_product,exchange_tz,source\n\
             CBOT,ZN,cbot,TY,America/Chicago,test\n",
        )
        .unwrap();
        fs::write(
            &risk_path,
            "product,delivery_month,risk_day,kind,source\n\
             TY,2026-12,2026-11-27,first_intention_day,test\n\
             TY,2027-03,2027-02-26,first_intention_day,test\n",
        )
        .unwrap();
        let payload = br#"[
            {
                "date": "2026-11-29T15:00:02.000+00:00",
                "exchange": "CBOT", "tradingClass": "ZN", "type": "F",
                "contractMonth": "202612", "conid": "1", "description": "10Y",
                "cashAccountsOnly": "0", "liquidTimeLimit": "0:2",
                "longFutCallsShortPutsCutOff": "20261127 1515",
                "shortFutCallsLongPutsCutOff": "20261221 1201",
                "longFutCallsShortPutsLiq": "20261127 1315",
                "shortFutCallsLongPutsLiq": "20261221 1001"
            },
            {
                "date": "2026-11-29T15:00:02.000+00:00",
                "exchange": "CBOT", "tradingClass": "ZN", "type": "F",
                "contractMonth": "202703", "conid": "2", "description": "10Y",
                "cashAccountsOnly": "0", "liquidTimeLimit": "0:2",
                "longFutCallsShortPutsCutOff": "20270225 1515",
                "shortFutCallsLongPutsCutOff": "20270319 1201",
                "longFutCallsShortPutsLiq": "20270225 1315",
                "shortFutCallsLongPutsLiq": "20270319 1001"
            }
        ]"#;
        let (_, rows) = parse_payload(payload).unwrap();
        let map = load_product_map(&map_path).unwrap();
        let report = cross_check_risk_days(&rows, &map, &risk_path).unwrap();
        assert_eq!(report.checked, 2);
        assert_eq!(report.matched, 1);
        assert_eq!(report.mismatches.len(), 1);
        assert_eq!(report.mismatches[0].contract_month, "2027-03");
    }

    #[test]
    fn schema_validation_rejects_unsafe_names() {
        assert!(validate_schema_name("cme_roll").is_ok());
        assert!(validate_schema_name("test_ibkr_01").is_ok());
        assert!(validate_schema_name("cme_roll; DROP TABLE x").is_err());
        assert!(validate_schema_name("123bad").is_err());
        assert!(validate_schema_name("").is_err());
    }
}
