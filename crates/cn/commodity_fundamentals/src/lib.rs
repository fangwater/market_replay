//! Objective commodity fundamentals ingestion into PostgreSQL `market_metadata.commodity_fundamentals`.
//!
//! Covers 5 sanctioned free public feeds with bi-temporal point-in-time (PIT) versioning,
//! immutable raw snapshots on NVMe, atomic `state.json` for `data-dashboard`, and transactional
//! idempotent PostgreSQL upserts:
//!
//! 1. `eastmoney_warrant`: Domestic 5 commodity exchanges (XSGE/XSIE/XDCE/XZCE/XGFE) daily warrants.
//! 2. `westmetall_lme`: LME 6 base metals (Cu/Al/Zn/Ni/Pb/Sn) daily Cash, 3M, Cash-3M spread, and stocks.
//! 3. `fred`: 9 Federal Reserve daily macro/rates/oil/FX/volatility series.
//! 4. `eia_petroleum`: 7 EIA Weekly Petroleum Status Report `.xls` series (commercial crude, Cushing, SPR, gasoline, distillate, refinery util, production).
//! 5. `usda_psd`: 5 USDA FAS PSD agricultural balance-sheet ZIP CSVs (oilseeds/palm, grains, cotton, sugar, swine).
pub mod biff8;
pub mod sources;

use anyhow::{ensure, Context, Result};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, PgPool, Row};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::{Path, PathBuf},
};

pub const DEFAULT_DATABASE_URL: &str = "postgresql:///market_metadata?host=%2Fmnt%2Fnvme-raid0-28t%2Ffanghaizhou%2Fpostgresql%2Fdomestic_futures%2F16%2Frun&port=5433&user=u171";
pub const DEFAULT_SCHEMA: &str = "commodity_fundamentals";
pub const DEFAULT_STATE_DIR: &str =
    "/mnt/nvme-raid0-28t/fanghaizhou/cn_futures_data/fundamentals_runtime";

const ADVISORY_LOCK_KEY: i64 = 7_421_991_307;
const SCHEMA_SQL: &str = include_str!("../sql/commodity_fundamentals.sql");

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeriesCatalogEntry {
    pub source: String,
    pub series_id: String,
    pub metric_kind: String,
    pub description: String,
    pub unit: String,
    pub frequency: String,
    pub mapped_cn_products: Vec<String>,
    pub pit_grade: String,
    pub pit_rule: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationRow {
    pub source: String,
    pub series_id: String,
    pub obs_date: NaiveDate,
    pub period_key: String,
    pub value: f64,
    pub value_text: String,
    pub unit: String,
    pub pit_grade: String,
    pub release_utc: Option<DateTime<Utc>>,
    pub effective_cn_day: NaiveDate,
    pub payload_json: Option<String>,
    pub vintage_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WarrantRow {
    pub exchange: String,
    pub product: String,
    pub raw_security_code: String,
    pub trade_date: NaiveDate,
    pub source: String,
    pub warrant_qty: f64,
    pub warrant_qty_text: String,
    pub daily_change: Option<f64>,
    pub daily_change_text: Option<String>,
    pub unit: String,
    pub market_code: Option<String>,
    pub effective_cn_day: NaiveDate,
    pub record_hash: String,
}

#[derive(Debug, Clone)]
pub struct SyncRunMeta {
    pub source: String,
    pub dataset_key: String,
    pub source_url: String,
    pub source_modified_utc: Option<DateTime<Utc>>,
    pub raw_sha256: String,
    pub raw_path: String,
    pub status: String,
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpsertCounts {
    pub row_count: usize,
    pub inserted: usize,
    pub modified: usize,
    pub unchanged: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceRunSummary {
    pub source: String,
    pub status: String,
    pub datasets_fetched: usize,
    pub row_count: usize,
    pub inserted: usize,
    pub modified: usize,
    pub unchanged: usize,
    pub latest_obs_date: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverallSyncState {
    pub status: String,
    pub updated_at_utc: DateTime<Utc>,
    pub latest_obs_date: Option<String>,
    pub total_rows_processed: usize,
    pub total_inserted: usize,
    pub total_modified: usize,
    pub total_unchanged: usize,
    pub sources: BTreeMap<String, SourceRunSummary>,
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

pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

pub fn compute_observation_hash(
    value_text: &str,
    unit: &str,
    release_utc: Option<DateTime<Utc>>,
    payload_json: Option<&str>,
) -> String {
    let canonical = format!(
        "{}|{}|{}|{}",
        value_text,
        unit,
        release_utc.map(|t| t.to_rfc3339()).unwrap_or_default(),
        payload_json.unwrap_or("")
    );
    sha256_hex(canonical.as_bytes())
}

pub fn compute_warrant_hash(
    warrant_qty_text: &str,
    daily_change_text: Option<&str>,
    unit: &str,
    raw_security_code: &str,
    market_code: Option<&str>,
) -> String {
    let canonical = format!(
        "{}|{}|{}|{}|{}",
        warrant_qty_text,
        daily_change_text.unwrap_or(""),
        unit,
        raw_security_code,
        market_code.unwrap_or("")
    );
    sha256_hex(canonical.as_bytes())
}

/// Atomically writes bytes to `path` via a sibling temporary file + rename.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create dir {}", parent.display()))?;
    }
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    fs::write(&tmp, bytes).with_context(|| format!("write temp {}", tmp.display()))?;
    fs::rename(&tmp, path)
        .with_context(|| format!("rename {} -> {}", tmp.display(), path.display()))?;
    Ok(())
}

/// Archives immutable raw bytes under `<state_dir>/snapshots/<source>/<YYYYMMDD>/<dataset>_<sha12>.<ext>`.
/// Reuses an existing file if identical content was already archived today.
pub fn archive_raw_snapshot(
    state_dir: &Path,
    source: &str,
    dataset_key: &str,
    ext: &str,
    fetched_utc: DateTime<Utc>,
    bytes: &[u8],
) -> Result<(String, PathBuf)> {
    let sha = sha256_hex(bytes);
    let safe_key: String = dataset_key
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let day = fetched_utc.format("%Y%m%d").to_string();
    let dir = state_dir.join("snapshots").join(source).join(day);
    fs::create_dir_all(&dir).with_context(|| format!("create snapshot dir {}", dir.display()))?;
    let fname = format!("{}_{}.{}", safe_key, &sha[..12], ext);
    let path = dir.join(fname);
    if !path.exists() {
        write_atomic(&path, bytes)?;
    }
    Ok((sha, path))
}

fn render_schema_sql(schema: &str) -> Result<String> {
    validate_schema_name(schema)?;
    if schema == DEFAULT_SCHEMA {
        Ok(SCHEMA_SQL.to_string())
    } else {
        Ok(SCHEMA_SQL.replace("commodity_fundamentals", schema))
    }
}

pub async fn ensure_schema(pool: &PgPool, schema: &str) -> Result<()> {
    let ddl = render_schema_sql(schema)?;
    let stripped: String = ddl
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for stmt in stripped.split(';') {
        let trimmed = stmt.trim();
        if !trimmed.is_empty() {
            sqlx::query(AssertSqlSafe(trimmed.to_string()))
                .execute(pool)
                .await
                .with_context(|| format!("execute schema DDL in {schema}"))?;
        }
    }
    Ok(())
}

pub async fn upsert_catalog(
    pool: &PgPool,
    schema: &str,
    entries: &[SeriesCatalogEntry],
    now: DateTime<Utc>,
) -> Result<()> {
    validate_schema_name(schema)?;
    if entries.is_empty() {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let sql = format!(
        "INSERT INTO {schema}.series_catalog \
         (source, series_id, metric_kind, description, unit, frequency, mapped_cn_products, pit_grade, pit_rule, updated_utc) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
         ON CONFLICT (source, series_id) DO UPDATE SET \
           metric_kind = EXCLUDED.metric_kind, \
           description = EXCLUDED.description, \
           unit = EXCLUDED.unit, \
           frequency = EXCLUDED.frequency, \
           mapped_cn_products = EXCLUDED.mapped_cn_products, \
           pit_grade = EXCLUDED.pit_grade, \
           pit_rule = EXCLUDED.pit_rule, \
           updated_utc = EXCLUDED.updated_utc"
    );
    for e in entries {
        sqlx::query(AssertSqlSafe(sql.clone()))
            .bind(&e.source)
            .bind(&e.series_id)
            .bind(&e.metric_kind)
            .bind(&e.description)
            .bind(&e.unit)
            .bind(&e.frequency)
            .bind(&e.mapped_cn_products)
            .bind(&e.pit_grade)
            .bind(&e.pit_rule)
            .bind(now)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Transactional, bi-temporal idempotent upsert of observations for one dataset.
/// Preserves historical vintages whenever an upstream value is revised.
pub async fn sync_observations_to_db(
    pool: &PgPool,
    schema: &str,
    rows: &[ObservationRow],
    meta: &SyncRunMeta,
    fetched_utc: DateTime<Utc>,
) -> Result<UpsertCounts> {
    validate_schema_name(schema)?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .execute(&mut *tx)
        .await?;

    // Deduplicate incoming batch by logical key (source, series_id, obs_date, period_key) keeping last.
    let mut dedup: BTreeMap<(&str, &str, NaiveDate, &str), &ObservationRow> = BTreeMap::new();
    for r in rows {
        dedup.insert((&r.source, &r.series_id, r.obs_date, &r.period_key), r);
    }

    // Load current latest vintage hashes for all series_ids present in this batch.
    let mut series_ids: Vec<String> = dedup.keys().map(|(_, s, _, _)| (*s).to_string()).collect();
    series_ids.sort();
    series_ids.dedup();

    let mut latest_map: HashMap<(String, NaiveDate, String), String> = HashMap::new();
    if !series_ids.is_empty() {
        let q = format!(
            "SELECT series_id, obs_date, period_key, vintage_hash \
             FROM {schema}.observations \
             WHERE source = $1 AND series_id = ANY($2) AND is_latest"
        );
        let existing = sqlx::query(AssertSqlSafe(q))
            .bind(&meta.source)
            .bind(&series_ids)
            .fetch_all(&mut *tx)
            .await?;
        for er in existing {
            let sid: String = er.try_get("series_id")?;
            let od: NaiveDate = er.try_get("obs_date")?;
            let pk: String = er.try_get("period_key")?;
            let vh: String = er.try_get("vintage_hash")?;
            latest_map.insert((sid, od, pk), vh);
        }
    }

    let mut counts = UpsertCounts {
        row_count: dedup.len(),
        ..Default::default()
    };

    let mut unchanged_keys: Vec<(String, NaiveDate, String, String)> = Vec::new();
    let mut changed_rows: Vec<&ObservationRow> = Vec::new();
    let mut flip_old_keys: Vec<(String, NaiveDate, String)> = Vec::new();

    for ((_src, sid, od, pk), row) in &dedup {
        let key = ((*sid).to_string(), *od, (*pk).to_string());
        match latest_map.get(&key) {
            Some(old_hash) if old_hash == &row.vintage_hash => {
                counts.unchanged += 1;
                unchanged_keys.push((key.0, key.1, key.2, old_hash.clone()));
            }
            Some(_) => {
                counts.modified += 1;
                flip_old_keys.push(key);
                changed_rows.push(*row);
            }
            None => {
                counts.inserted += 1;
                changed_rows.push(*row);
            }
        }
    }

    // Batch-touch `last_seen_utc` on unchanged rows via UNNEST (fast even for 20k rows).
    const CHUNK: usize = 2000;
    if !unchanged_keys.is_empty() {
        let q = format!(
            "UPDATE {schema}.observations AS o \
             SET last_seen_utc = $1 \
             FROM UNNEST($2::text[], $3::date[], $4::text[], $5::text[]) AS u(series_id, obs_date, period_key, vintage_hash) \
             WHERE o.source = $6 \
               AND o.series_id = u.series_id \
               AND o.obs_date = u.obs_date \
               AND o.period_key = u.period_key \
               AND o.vintage_hash = u.vintage_hash"
        );
        for chunk in unchanged_keys.chunks(CHUNK) {
            let sids: Vec<&str> = chunk.iter().map(|x| x.0.as_str()).collect();
            let ods: Vec<NaiveDate> = chunk.iter().map(|x| x.1).collect();
            let pks: Vec<&str> = chunk.iter().map(|x| x.2.as_str()).collect();
            let vhs: Vec<&str> = chunk.iter().map(|x| x.3.as_str()).collect();
            sqlx::query(AssertSqlSafe(q.clone()))
                .bind(fetched_utc)
                .bind(&sids)
                .bind(&ods)
                .bind(&pks)
                .bind(&vhs)
                .bind(&meta.source)
                .execute(&mut *tx)
                .await?;
        }
    }

    // Flip `is_latest = false` on superseded versions before inserting new vintages.
    if !flip_old_keys.is_empty() {
        let q = format!(
            "UPDATE {schema}.observations AS o \
             SET is_latest = false \
             FROM UNNEST($1::text[], $2::date[], $3::text[]) AS u(series_id, obs_date, period_key) \
             WHERE o.source = $4 \
               AND o.series_id = u.series_id \
               AND o.obs_date = u.obs_date \
               AND o.period_key = u.period_key \
               AND o.is_latest"
        );
        for chunk in flip_old_keys.chunks(CHUNK) {
            let sids: Vec<&str> = chunk.iter().map(|x| x.0.as_str()).collect();
            let ods: Vec<NaiveDate> = chunk.iter().map(|x| x.1).collect();
            let pks: Vec<&str> = chunk.iter().map(|x| x.2.as_str()).collect();
            sqlx::query(AssertSqlSafe(q.clone()))
                .bind(&sids)
                .bind(&ods)
                .bind(&pks)
                .bind(&meta.source)
                .execute(&mut *tx)
                .await?;
        }
    }

    // Batch-insert new or revised vintages (handling rare revert-to-earlier-hash via ON CONFLICT).
    if !changed_rows.is_empty() {
        let q = format!(
            "INSERT INTO {schema}.observations \
             (source, series_id, obs_date, period_key, vintage_hash, value, value_text, unit, \
              pit_grade, release_utc, effective_cn_day, first_seen_utc, last_seen_utc, is_latest, payload) \
             SELECT $1, u.series_id, u.obs_date, u.period_key, u.vintage_hash, u.value, u.value_text, u.unit, \
                    u.pit_grade, u.release_utc, u.effective_cn_day, $2, $2, true, u.payload_text::jsonb \
             FROM UNNEST($3::text[], $4::date[], $5::text[], $6::text[], $7::float8[], $8::text[], \
                         $9::text[], $10::text[], $11::timestamptz[], $12::date[], $13::text[]) \
               AS u(series_id, obs_date, period_key, vintage_hash, value, value_text, unit, \
                    pit_grade, release_utc, effective_cn_day, payload_text) \
             ON CONFLICT (source, series_id, obs_date, period_key, vintage_hash) DO UPDATE SET \
               last_seen_utc = EXCLUDED.last_seen_utc, \
               is_latest = true"
        );
        for chunk in changed_rows.chunks(CHUNK) {
            let sids: Vec<&str> = chunk.iter().map(|r| r.series_id.as_str()).collect();
            let ods: Vec<NaiveDate> = chunk.iter().map(|r| r.obs_date).collect();
            let pks: Vec<&str> = chunk.iter().map(|r| r.period_key.as_str()).collect();
            let vhs: Vec<&str> = chunk.iter().map(|r| r.vintage_hash.as_str()).collect();
            let vals: Vec<f64> = chunk.iter().map(|r| r.value).collect();
            let vtxts: Vec<&str> = chunk.iter().map(|r| r.value_text.as_str()).collect();
            let units: Vec<&str> = chunk.iter().map(|r| r.unit.as_str()).collect();
            let grades: Vec<&str> = chunk.iter().map(|r| r.pit_grade.as_str()).collect();
            let rels: Vec<Option<DateTime<Utc>>> = chunk.iter().map(|r| r.release_utc).collect();
            let effs: Vec<NaiveDate> = chunk.iter().map(|r| r.effective_cn_day).collect();
            let pays: Vec<Option<&str>> = chunk.iter().map(|r| r.payload_json.as_deref()).collect();
            sqlx::query(AssertSqlSafe(q.clone()))
                .bind(&meta.source)
                .bind(fetched_utc)
                .bind(&sids)
                .bind(&ods)
                .bind(&pks)
                .bind(&vhs)
                .bind(&vals)
                .bind(&vtxts)
                .bind(&units)
                .bind(&grades)
                .bind(&rels)
                .bind(&effs)
                .bind(&pays)
                .execute(&mut *tx)
                .await?;
        }
    }

    insert_sync_run_tx(&mut tx, schema, meta, &counts, fetched_utc).await?;
    tx.commit().await?;
    Ok(counts)
}

/// Transactional, versioned idempotent upsert of domestic registered warrants.
pub async fn sync_warrants_to_db(
    pool: &PgPool,
    schema: &str,
    rows: &[WarrantRow],
    meta: &SyncRunMeta,
    fetched_utc: DateTime<Utc>,
) -> Result<UpsertCounts> {
    validate_schema_name(schema)?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .execute(&mut *tx)
        .await?;

    let mut dedup: BTreeMap<(&str, &str, NaiveDate), &WarrantRow> = BTreeMap::new();
    for r in rows {
        dedup.insert((&r.exchange, &r.product, r.trade_date), r);
    }

    let q_existing = format!(
        "SELECT exchange, product, trade_date, record_hash \
         FROM {schema}.cn_warrant_daily \
         WHERE source = $1 AND is_latest"
    );
    let existing = sqlx::query(AssertSqlSafe(q_existing))
        .bind(&meta.source)
        .fetch_all(&mut *tx)
        .await?;
    let mut latest_map: HashMap<(String, String, NaiveDate), String> = HashMap::new();
    for er in existing {
        let ex: String = er.try_get("exchange")?;
        let pr: String = er.try_get("product")?;
        let td: NaiveDate = er.try_get("trade_date")?;
        let rh: String = er.try_get("record_hash")?;
        latest_map.insert((ex, pr, td), rh);
    }

    let mut counts = UpsertCounts {
        row_count: dedup.len(),
        ..Default::default()
    };

    let mut unchanged_keys: Vec<(String, String, NaiveDate, String)> = Vec::new();
    let mut flip_keys: Vec<(String, String, NaiveDate)> = Vec::new();
    let mut changed_rows: Vec<&WarrantRow> = Vec::new();

    for ((ex, pr, td), row) in &dedup {
        let key = ((*ex).to_string(), (*pr).to_string(), *td);
        match latest_map.get(&key) {
            Some(old_hash) if old_hash == &row.record_hash => {
                counts.unchanged += 1;
                unchanged_keys.push((key.0, key.1, key.2, old_hash.clone()));
            }
            Some(_) => {
                counts.modified += 1;
                flip_keys.push(key);
                changed_rows.push(*row);
            }
            None => {
                counts.inserted += 1;
                changed_rows.push(*row);
            }
        }
    }

    const CHUNK: usize = 2000;
    if !unchanged_keys.is_empty() {
        let q = format!(
            "UPDATE {schema}.cn_warrant_daily AS w \
             SET last_seen_utc = $1 \
             FROM UNNEST($2::text[], $3::text[], $4::date[], $5::text[]) AS u(exchange, product, trade_date, record_hash) \
             WHERE w.source = $6 \
               AND w.exchange = u.exchange \
               AND w.product = u.product \
               AND w.trade_date = u.trade_date \
               AND w.record_hash = u.record_hash"
        );
        for chunk in unchanged_keys.chunks(CHUNK) {
            let exs: Vec<&str> = chunk.iter().map(|x| x.0.as_str()).collect();
            let prs: Vec<&str> = chunk.iter().map(|x| x.1.as_str()).collect();
            let tds: Vec<NaiveDate> = chunk.iter().map(|x| x.2).collect();
            let rhs: Vec<&str> = chunk.iter().map(|x| x.3.as_str()).collect();
            sqlx::query(AssertSqlSafe(q.clone()))
                .bind(fetched_utc)
                .bind(&exs)
                .bind(&prs)
                .bind(&tds)
                .bind(&rhs)
                .bind(&meta.source)
                .execute(&mut *tx)
                .await?;
        }
    }

    if !flip_keys.is_empty() {
        let q = format!(
            "UPDATE {schema}.cn_warrant_daily AS w \
             SET is_latest = false \
             FROM UNNEST($1::text[], $2::text[], $3::date[]) AS u(exchange, product, trade_date) \
             WHERE w.source = $4 \
               AND w.exchange = u.exchange \
               AND w.product = u.product \
               AND w.trade_date = u.trade_date \
               AND w.is_latest"
        );
        for chunk in flip_keys.chunks(CHUNK) {
            let exs: Vec<&str> = chunk.iter().map(|x| x.0.as_str()).collect();
            let prs: Vec<&str> = chunk.iter().map(|x| x.1.as_str()).collect();
            let tds: Vec<NaiveDate> = chunk.iter().map(|x| x.2).collect();
            sqlx::query(AssertSqlSafe(q.clone()))
                .bind(&exs)
                .bind(&prs)
                .bind(&tds)
                .bind(&meta.source)
                .execute(&mut *tx)
                .await?;
        }
    }

    if !changed_rows.is_empty() {
        let q = format!(
            "INSERT INTO {schema}.cn_warrant_daily \
             (exchange, product, raw_security_code, trade_date, source, record_hash, \
              warrant_qty, warrant_qty_text, daily_change, daily_change_text, unit, market_code, \
              effective_cn_day, first_seen_utc, last_seen_utc, is_latest) \
             SELECT u.exchange, u.product, u.raw_security_code, u.trade_date, $1, u.record_hash, \
                    u.warrant_qty, u.warrant_qty_text, u.daily_change, u.daily_change_text, u.unit, u.market_code, \
                    u.effective_cn_day, $2, $2, true \
             FROM UNNEST($3::text[], $4::text[], $5::text[], $6::date[], $7::text[], $8::float8[], \
                         $9::text[], $10::float8[], $11::text[], $12::text[], $13::text[], $14::date[]) \
               AS u(exchange, product, raw_security_code, trade_date, record_hash, warrant_qty, \
                    warrant_qty_text, daily_change, daily_change_text, unit, market_code, effective_cn_day) \
             ON CONFLICT (exchange, product, trade_date, source, record_hash) DO UPDATE SET \
               last_seen_utc = EXCLUDED.last_seen_utc, \
               is_latest = true"
        );
        for chunk in changed_rows.chunks(CHUNK) {
            let exs: Vec<&str> = chunk.iter().map(|r| r.exchange.as_str()).collect();
            let prs: Vec<&str> = chunk.iter().map(|r| r.product.as_str()).collect();
            let raws: Vec<&str> = chunk.iter().map(|r| r.raw_security_code.as_str()).collect();
            let tds: Vec<NaiveDate> = chunk.iter().map(|r| r.trade_date).collect();
            let rhs: Vec<&str> = chunk.iter().map(|r| r.record_hash.as_str()).collect();
            let qtys: Vec<f64> = chunk.iter().map(|r| r.warrant_qty).collect();
            let qtxts: Vec<&str> = chunk.iter().map(|r| r.warrant_qty_text.as_str()).collect();
            let chgs: Vec<Option<f64>> = chunk.iter().map(|r| r.daily_change).collect();
            let ctxts: Vec<Option<&str>> = chunk
                .iter()
                .map(|r| r.daily_change_text.as_deref())
                .collect();
            let units: Vec<&str> = chunk.iter().map(|r| r.unit.as_str()).collect();
            let mkts: Vec<Option<&str>> = chunk.iter().map(|r| r.market_code.as_deref()).collect();
            let effs: Vec<NaiveDate> = chunk.iter().map(|r| r.effective_cn_day).collect();
            sqlx::query(AssertSqlSafe(q.clone()))
                .bind(&meta.source)
                .bind(fetched_utc)
                .bind(&exs)
                .bind(&prs)
                .bind(&raws)
                .bind(&tds)
                .bind(&rhs)
                .bind(&qtys)
                .bind(&qtxts)
                .bind(&chgs)
                .bind(&ctxts)
                .bind(&units)
                .bind(&mkts)
                .bind(&effs)
                .execute(&mut *tx)
                .await?;
        }
    }

    insert_sync_run_tx(&mut tx, schema, meta, &counts, fetched_utc).await?;
    tx.commit().await?;
    Ok(counts)
}

async fn insert_sync_run_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: &str,
    meta: &SyncRunMeta,
    counts: &UpsertCounts,
    fetched_utc: DateTime<Utc>,
) -> Result<()> {
    let q = format!(
        "INSERT INTO {schema}.sync_runs \
         (fetched_utc, source, dataset_key, source_url, source_modified_utc, raw_sha256, raw_path, \
          row_count, inserted_or_changed, unchanged, status, notes) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)"
    );
    sqlx::query(AssertSqlSafe(q))
        .bind(fetched_utc)
        .bind(&meta.source)
        .bind(&meta.dataset_key)
        .bind(&meta.source_url)
        .bind(meta.source_modified_utc)
        .bind(&meta.raw_sha256)
        .bind(&meta.raw_path)
        .bind(counts.row_count as i32)
        .bind((counts.inserted + counts.modified) as i32)
        .bind(counts.unchanged as i32)
        .bind(&meta.status)
        .bind(&meta.notes)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
