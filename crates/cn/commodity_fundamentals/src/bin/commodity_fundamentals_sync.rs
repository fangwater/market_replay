//! `commodity-fundamentals-sync`: scheduled PIT sync of objective commodity fundamentals
//! into PostgreSQL `market_metadata.commodity_fundamentals`.
//!
//! Run by `market-replay-server` via `config/market_replay.toml`.
use anyhow::{bail, Context, Result};
use chrono::{Datelike, NaiveDate, Utc};
use clap::Parser;
use commodity_fundamentals::{
    archive_raw_snapshot, ensure_schema, sha256_hex,
    sources::{eastmoney, eia, fred, usda, westmetall, HttpClients},
    sync_observations_to_db, sync_warrants_to_db, upsert_catalog, validate_schema_name,
    write_atomic, OverallSyncState, SourceRunSummary, SyncRunMeta, UpsertCounts,
    DEFAULT_DATABASE_URL, DEFAULT_SCHEMA, DEFAULT_STATE_DIR,
};
use sqlx::postgres::PgPoolOptions;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Parser)]
#[command(
    about = "PIT sync of commodity fundamentals (Eastmoney CN warrants, Westmetall LME, FRED, EIA, USDA PSD) into PostgreSQL"
)]
struct Args {
    /// Comma-separated sources to sync: eastmoney,westmetall,fred,eia,usda
    #[arg(long, default_value = "eastmoney,westmetall,fred,eia,usda")]
    sources: String,
    /// First calendar year to fetch from Westmetall LME (defaults to current UTC year; pass e.g. 2018 for backfill).
    #[arg(long)]
    lme_from_year: Option<i32>,
    /// Minimum observation date (YYYY-MM-DD) for FRED and EIA series.
    #[arg(long, default_value = "2018-01-01")]
    min_date: String,
    /// Minimum marketing year for USDA PSD balance sheets.
    #[arg(long, default_value_t = 2015)]
    usda_min_market_year: i32,
    /// Directory for immutable raw snapshots and `state.json`.
    #[arg(long, default_value = DEFAULT_STATE_DIR)]
    state_dir: PathBuf,
    /// PostgreSQL URL (defaults to $COMMODITY_FUNDAMENTALS_DATABASE_URL, $LSEG_OI_DATABASE_URL, or local market_metadata socket).
    #[arg(long)]
    database_url: Option<String>,
    /// Target PostgreSQL schema (default: commodity_fundamentals).
    #[arg(long, default_value = DEFAULT_SCHEMA)]
    schema: String,
    /// HTTP timeout per request in seconds (USDA ZIPs use at least 180s).
    #[arg(long, default_value_t = 45)]
    timeout_seconds: u64,
    /// Retries after initial HTTP attempt on transient failure.
    #[arg(long, default_value_t = 3)]
    retries: u32,
    /// DingTalk webhook env variable name.
    #[arg(long, default_value = "CN_FUTURES_DB_DINGTALK_WEBHOOK_URL")]
    dingtalk_webhook_env: String,
    /// DingTalk secret env variable name.
    #[arg(long, default_value = "CN_FUTURES_DB_DINGTALK_SECRET")]
    dingtalk_secret_env: String,
    /// Skip DingTalk notifications.
    #[arg(long)]
    no_dingtalk: bool,
    /// Fetch and parse only; do not write PostgreSQL, snapshots, or state.json.
    #[arg(long)]
    dry_run: bool,
}

fn resolve_database_url(cli_url: Option<&str>) -> String {
    if let Some(u) = cli_url {
        return u.to_string();
    }
    for var in [
        "COMMODITY_FUNDAMENTALS_DATABASE_URL",
        "LSEG_OI_DATABASE_URL",
    ] {
        if let Ok(u) = std::env::var(var) {
            if !u.trim().is_empty() {
                return u;
            }
        }
    }
    DEFAULT_DATABASE_URL.to_string()
}

fn notify(webhook_env: &str, secret_env: &str, text: &str) {
    match dingtalk::DingTalk::from_env(webhook_env, secret_env) {
        Ok(Some(d)) => {
            if let Err(e) = d.send_text(text) {
                eprintln!("commodity-fundamentals-sync: DingTalk send failed: {e:#}");
            }
        }
        Ok(None) => eprintln!(
            "commodity-fundamentals-sync: {webhook_env} unset; DingTalk notification skipped"
        ),
        Err(e) => eprintln!("commodity-fundamentals-sync: DingTalk config invalid: {e:#}"),
    }
}

fn load_existing_sources(state_path: &Path) -> BTreeMap<String, SourceRunSummary> {
    fs::read(state_path)
        .ok()
        .and_then(|b| serde_json::from_slice::<OverallSyncState>(&b).ok())
        .map(|s| s.sources)
        .unwrap_or_default()
}

fn update_max_date(acc: &mut Option<NaiveDate>, d: NaiveDate) {
    *acc = Some(acc.map_or(d, |cur| cur.max(d)));
}

fn add_counts(dst: &mut UpsertCounts, src: &UpsertCounts) {
    dst.row_count += src.row_count;
    dst.inserted += src.inserted;
    dst.modified += src.modified;
    dst.unchanged += src.unchanged;
}

async fn sync_eastmoney(
    args: &Args,
    clients: &HttpClients,
    pool: Option<&sqlx::PgPool>,
    fetched_utc: chrono::DateTime<Utc>,
) -> Result<SourceRunSummary> {
    let (raw_bytes, rows, url) = eastmoney::fetch_all(clients).await?;
    let mut max_d = None;
    for r in &rows {
        update_max_date(&mut max_d, r.trade_date);
    }

    let counts = if let Some(pool) = pool {
        upsert_catalog(
            pool,
            &args.schema,
            &eastmoney::catalog_entries(),
            fetched_utc,
        )
        .await?;
        let (sha, path) = archive_raw_snapshot(
            &args.state_dir,
            eastmoney::SOURCE_NAME,
            "all_pages",
            "json",
            fetched_utc,
            &raw_bytes,
        )?;
        let meta = SyncRunMeta {
            source: eastmoney::SOURCE_NAME.to_string(),
            dataset_key: "all_pages".to_string(),
            source_url: url,
            source_modified_utc: None,
            raw_sha256: sha,
            raw_path: path.display().to_string(),
            status: "ok".to_string(),
            notes: None,
        };
        sync_warrants_to_db(pool, &args.schema, &rows, &meta, fetched_utc).await?
    } else {
        UpsertCounts {
            row_count: rows.len(),
            ..Default::default()
        }
    };

    Ok(SourceRunSummary {
        source: eastmoney::SOURCE_NAME.to_string(),
        status: if args.dry_run { "dry_run_ok" } else { "ok" }.to_string(),
        datasets_fetched: 1,
        row_count: counts.row_count,
        inserted: counts.inserted,
        modified: counts.modified,
        unchanged: counts.unchanged,
        latest_obs_date: max_d.map(|d| d.to_string()),
        error: None,
    })
}

async fn sync_westmetall(
    args: &Args,
    clients: &HttpClients,
    pool: Option<&sqlx::PgPool>,
    fetched_utc: chrono::DateTime<Utc>,
) -> Result<SourceRunSummary> {
    let cur_year = fetched_utc.year();
    let start_year = args.lme_from_year.unwrap_or(cur_year).min(cur_year);
    if let Some(pool) = pool {
        upsert_catalog(
            pool,
            &args.schema,
            &westmetall::catalog_entries(),
            fetched_utc,
        )
        .await?;
    }

    let mut total = UpsertCounts::default();
    let mut datasets_fetched = 0usize;
    let mut max_d = None;
    let mut errors = Vec::new();

    for metal in westmetall::LME_METALS {
        for year in start_year..=cur_year {
            if datasets_fetched > 0 {
                // Polite pacing for Westmetall.
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            let url = westmetall::table_url(metal.field, year);
            let dataset_key = format!("{}_{}", metal.field, year);
            match clients.get_bytes_direct_then_proxy(&url).await {
                Ok(payload) => {
                    let html = String::from_utf8_lossy(&payload.bytes);
                    match westmetall::parse_html_table(*metal, &html) {
                        Ok(rows) => {
                            datasets_fetched += 1;
                            for r in &rows {
                                update_max_date(&mut max_d, r.obs_date);
                            }
                            let c = if let Some(pool) = pool {
                                let (sha, path) = archive_raw_snapshot(
                                    &args.state_dir,
                                    westmetall::SOURCE_NAME,
                                    &dataset_key,
                                    "html",
                                    fetched_utc,
                                    &payload.bytes,
                                )?;
                                let meta = SyncRunMeta {
                                    source: westmetall::SOURCE_NAME.to_string(),
                                    dataset_key,
                                    source_url: url,
                                    source_modified_utc: payload.last_modified_utc,
                                    raw_sha256: sha,
                                    raw_path: path.display().to_string(),
                                    status: "ok".to_string(),
                                    notes: None,
                                };
                                sync_observations_to_db(
                                    pool,
                                    &args.schema,
                                    &rows,
                                    &meta,
                                    fetched_utc,
                                )
                                .await?
                            } else {
                                UpsertCounts {
                                    row_count: rows.len(),
                                    ..Default::default()
                                }
                            };
                            add_counts(&mut total, &c);
                        }
                        Err(e) => errors.push(format!("{dataset_key}: parse error: {e:#}")),
                    }
                }
                Err(e) => errors.push(format!("{dataset_key}: fetch error: {e:#}")),
            }
        }
    }

    let status = if errors.is_empty() {
        if args.dry_run {
            "dry_run_ok"
        } else {
            "ok"
        }
    } else if datasets_fetched > 0 {
        "partial_failed"
    } else {
        "failed"
    };

    Ok(SourceRunSummary {
        source: westmetall::SOURCE_NAME.to_string(),
        status: status.to_string(),
        datasets_fetched,
        row_count: total.row_count,
        inserted: total.inserted,
        modified: total.modified,
        unchanged: total.unchanged,
        latest_obs_date: max_d.map(|d| d.to_string()),
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
    })
}

async fn sync_fred(
    args: &Args,
    clients: &HttpClients,
    pool: Option<&sqlx::PgPool>,
    min_date: NaiveDate,
    fetched_utc: chrono::DateTime<Utc>,
) -> Result<SourceRunSummary> {
    if let Some(pool) = pool {
        upsert_catalog(pool, &args.schema, &fred::catalog_entries(), fetched_utc).await?;
    }
    let cosd = min_date.to_string();
    let mut total = UpsertCounts::default();
    let mut datasets_fetched = 0usize;
    let mut max_d = None;
    let mut errors = Vec::new();

    let api_key = std::env::var("FRED_API_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    for spec in fred::FRED_SERIES {
        if datasets_fetched > 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let (safe_url, ext, payload_res) = if let Some(ref key) = api_key {
            let api_url = fred::official_api_url(spec.id, &cosd, key);
            let redacted = format!(
                "https://api.stlouisfed.org/fred/series/observations?series_id={}&observation_start={}&file_type=json",
                spec.id, cosd
            );
            (
                redacted,
                "json",
                clients.get_bytes_direct_then_proxy(&api_url).await,
            )
        } else {
            let url = fred::csv_url(spec.id, &cosd);
            (
                url.clone(),
                "csv",
                clients.get_bytes_via_curl(&url, args.timeout_seconds).await,
            )
        };
        match payload_res {
            Ok(payload) => {
                let parsed_res = if ext == "json" {
                    fred::parse_fred_api_json(*spec, &payload.bytes, min_date)
                } else {
                    fred::parse_fred_csv(*spec, &payload.bytes, min_date)
                };
                match parsed_res {
                    Ok(rows) => {
                        datasets_fetched += 1;
                        for r in &rows {
                            update_max_date(&mut max_d, r.obs_date);
                        }
                        let c = if let Some(pool) = pool {
                            let (sha, path) = archive_raw_snapshot(
                                &args.state_dir,
                                fred::SOURCE_NAME,
                                spec.id,
                                ext,
                                fetched_utc,
                                &payload.bytes,
                            )?;
                            let meta = SyncRunMeta {
                                source: fred::SOURCE_NAME.to_string(),
                                dataset_key: spec.id.to_string(),
                                source_url: safe_url,
                                source_modified_utc: payload.last_modified_utc,
                                raw_sha256: sha,
                                raw_path: path.display().to_string(),
                                status: "ok".to_string(),
                                notes: None,
                            };
                            sync_observations_to_db(pool, &args.schema, &rows, &meta, fetched_utc)
                                .await?
                        } else {
                            UpsertCounts {
                                row_count: rows.len(),
                                ..Default::default()
                            }
                        };
                        add_counts(&mut total, &c);
                    }
                    Err(e) => errors.push(format!("{}: parse error: {e:#}", spec.id)),
                }
            }
            Err(e) => errors.push(format!("{}: fetch error: {e:#}", spec.id)),
        }
    }

    let status = if errors.is_empty() {
        if args.dry_run {
            "dry_run_ok"
        } else {
            "ok"
        }
    } else if datasets_fetched > 0 {
        "partial_failed"
    } else {
        "failed"
    };

    Ok(SourceRunSummary {
        source: fred::SOURCE_NAME.to_string(),
        status: status.to_string(),
        datasets_fetched,
        row_count: total.row_count,
        inserted: total.inserted,
        modified: total.modified,
        unchanged: total.unchanged,
        latest_obs_date: max_d.map(|d| d.to_string()),
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
    })
}

async fn sync_eia(
    args: &Args,
    clients: &HttpClients,
    pool: Option<&sqlx::PgPool>,
    min_date: NaiveDate,
    fetched_utc: chrono::DateTime<Utc>,
) -> Result<SourceRunSummary> {
    if let Some(pool) = pool {
        upsert_catalog(pool, &args.schema, &eia::catalog_entries(), fetched_utc).await?;
    }
    let mut total = UpsertCounts::default();
    let mut datasets_fetched = 0usize;
    let mut max_d = None;
    let mut errors = Vec::new();

    for spec in eia::EIA_SERIES {
        if datasets_fetched > 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let url = eia::xls_url(spec.id);
        match clients.get_bytes_via_curl(&url, args.timeout_seconds).await {
            Ok(payload) => match eia::parse_eia_series(*spec, &payload.bytes, min_date) {
                Ok(rows) => {
                    datasets_fetched += 1;
                    for r in &rows {
                        update_max_date(&mut max_d, r.obs_date);
                    }
                    let c = if let Some(pool) = pool {
                        let (sha, path) = archive_raw_snapshot(
                            &args.state_dir,
                            eia::SOURCE_NAME,
                            spec.id,
                            "xls",
                            fetched_utc,
                            &payload.bytes,
                        )?;
                        let meta = SyncRunMeta {
                            source: eia::SOURCE_NAME.to_string(),
                            dataset_key: spec.id.to_string(),
                            source_url: url,
                            source_modified_utc: payload.last_modified_utc,
                            raw_sha256: sha,
                            raw_path: path.display().to_string(),
                            status: "ok".to_string(),
                            notes: None,
                        };
                        sync_observations_to_db(pool, &args.schema, &rows, &meta, fetched_utc)
                            .await?
                    } else {
                        UpsertCounts {
                            row_count: rows.len(),
                            ..Default::default()
                        }
                    };
                    add_counts(&mut total, &c);
                }
                Err(e) => errors.push(format!("{}: parse error: {e:#}", spec.id)),
            },
            Err(e) => errors.push(format!("{}: fetch error: {e:#}", spec.id)),
        }
    }

    let status = if errors.is_empty() {
        if args.dry_run {
            "dry_run_ok"
        } else {
            "ok"
        }
    } else if datasets_fetched > 0 {
        "partial_failed"
    } else {
        "failed"
    };

    Ok(SourceRunSummary {
        source: eia::SOURCE_NAME.to_string(),
        status: status.to_string(),
        datasets_fetched,
        row_count: total.row_count,
        inserted: total.inserted,
        modified: total.modified,
        unchanged: total.unchanged,
        latest_obs_date: max_d.map(|d| d.to_string()),
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
    })
}

async fn sync_usda(
    args: &Args,
    pool: Option<&sqlx::PgPool>,
    fetched_utc: chrono::DateTime<Utc>,
) -> Result<SourceRunSummary> {
    let usda_timeout = args.timeout_seconds.max(180);
    let usda_clients = HttpClients::build(usda_timeout, args.retries)?;

    let mut total = UpsertCounts::default();
    let mut datasets_fetched = 0usize;
    let mut max_d = None;
    let mut errors = Vec::new();

    for spec in usda::USDA_ZIPS {
        match usda_clients.get_bytes_direct_then_proxy(spec.url).await {
            Ok(payload) => match usda::parse_usda_zip(&payload.bytes, args.usda_min_market_year) {
                Ok((rows, catalog)) => {
                    datasets_fetched += 1;
                    for r in &rows {
                        update_max_date(&mut max_d, r.obs_date);
                    }
                    let c = if let Some(pool) = pool {
                        upsert_catalog(pool, &args.schema, &catalog, fetched_utc).await?;
                        let (sha, path) = archive_raw_snapshot(
                            &args.state_dir,
                            usda::SOURCE_NAME,
                            spec.dataset_key,
                            "zip",
                            fetched_utc,
                            &payload.bytes,
                        )?;
                        let meta = SyncRunMeta {
                            source: usda::SOURCE_NAME.to_string(),
                            dataset_key: spec.dataset_key.to_string(),
                            source_url: spec.url.to_string(),
                            source_modified_utc: payload.last_modified_utc,
                            raw_sha256: sha,
                            raw_path: path.display().to_string(),
                            status: "ok".to_string(),
                            notes: Some(format!("zip_sha256={}", sha256_hex(&payload.bytes))),
                        };
                        sync_observations_to_db(pool, &args.schema, &rows, &meta, fetched_utc)
                            .await?
                    } else {
                        UpsertCounts {
                            row_count: rows.len(),
                            ..Default::default()
                        }
                    };
                    add_counts(&mut total, &c);
                }
                Err(e) => errors.push(format!("{}: parse error: {e:#}", spec.dataset_key)),
            },
            Err(e) => errors.push(format!("{}: fetch error: {e:#}", spec.dataset_key)),
        }
    }

    let status = if errors.is_empty() {
        if args.dry_run {
            "dry_run_ok"
        } else {
            "ok"
        }
    } else if datasets_fetched > 0 {
        "partial_failed"
    } else {
        "failed"
    };

    Ok(SourceRunSummary {
        source: usda::SOURCE_NAME.to_string(),
        status: status.to_string(),
        datasets_fetched,
        row_count: total.row_count,
        inserted: total.inserted,
        modified: total.modified,
        unchanged: total.unchanged,
        latest_obs_date: max_d.map(|d| d.to_string()),
        error: if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        },
    })
}

async fn run(args: &Args) -> Result<(OverallSyncState, Vec<SourceRunSummary>)> {
    validate_schema_name(&args.schema)?;
    let min_date = NaiveDate::parse_from_str(&args.min_date, "%Y-%m-%d")
        .with_context(|| format!("invalid --min-date {:?}", args.min_date))?;
    let fetched_utc = Utc::now();
    let clients = HttpClients::build(args.timeout_seconds, args.retries)?;

    let requested: Vec<String> = args
        .sources
        .split(',')
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if requested.is_empty() {
        bail!("--sources must specify at least one source");
    }

    let pool = if args.dry_run {
        None
    } else {
        let db_url = resolve_database_url(args.database_url.as_deref());
        let p = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(15))
            .connect(&db_url)
            .await
            .context("connect PostgreSQL market_metadata")?;
        ensure_schema(&p, &args.schema).await?;
        Some(p)
    };

    let state_path = args.state_dir.join("state.json");
    let mut merged_sources = if args.dry_run {
        BTreeMap::new()
    } else {
        load_existing_sources(&state_path)
    };

    let mut run_summaries: Vec<SourceRunSummary> = Vec::new();
    for src in &requested {
        let summary = match src.as_str() {
            "eastmoney" | "eastmoney_warrant" => {
                match sync_eastmoney(args, &clients, pool.as_ref(), fetched_utc).await {
                    Ok(s) => s,
                    Err(e) => SourceRunSummary {
                        source: eastmoney::SOURCE_NAME.to_string(),
                        status: "failed".to_string(),
                        datasets_fetched: 0,
                        row_count: 0,
                        inserted: 0,
                        modified: 0,
                        unchanged: 0,
                        latest_obs_date: None,
                        error: Some(format!("{e:#}")),
                    },
                }
            }
            "westmetall" | "westmetall_lme" | "lme" => {
                sync_westmetall(args, &clients, pool.as_ref(), fetched_utc).await?
            }
            "fred" => sync_fred(args, &clients, pool.as_ref(), min_date, fetched_utc).await?,
            "eia" | "eia_petroleum" => {
                sync_eia(args, &clients, pool.as_ref(), min_date, fetched_utc).await?
            }
            "usda" | "usda_psd" => sync_usda(args, pool.as_ref(), fetched_utc).await?,
            other => {
                bail!("unknown source {other:?} (expected: eastmoney, westmetall, fred, eia, usda)")
            }
        };
        merged_sources.insert(summary.source.clone(), summary.clone());
        run_summaries.push(summary);
    }

    let failed_any = run_summaries
        .iter()
        .any(|s| s.status != "ok" && s.status != "dry_run_ok");
    let overall_status = if args.dry_run {
        if failed_any {
            "dry_run_partial"
        } else {
            "dry_run_ok"
        }
    } else if failed_any {
        "partial_failed"
    } else {
        "ok"
    };

    let latest_obs_date = merged_sources
        .values()
        .filter_map(|s| s.latest_obs_date.clone())
        .max();

    let state = OverallSyncState {
        status: overall_status.to_string(),
        updated_at_utc: fetched_utc,
        latest_obs_date,
        total_rows_processed: run_summaries.iter().map(|s| s.row_count).sum(),
        total_inserted: run_summaries.iter().map(|s| s.inserted).sum(),
        total_modified: run_summaries.iter().map(|s| s.modified).sum(),
        total_unchanged: run_summaries.iter().map(|s| s.unchanged).sum(),
        sources: merged_sources,
    };

    if !args.dry_run {
        write_atomic(&state_path, &serde_json::to_vec_pretty(&state)?)?;
    }

    Ok((state, run_summaries))
}

#[tokio::main]
async fn main() {
    env_logger::init();
    let args = Args::parse();
    match run(&args).await {
        Ok((state, run_summaries)) => {
            println!(
                "{}",
                serde_json::to_string_pretty(&state).unwrap_or_default()
            );
            // state.sources also carries the last result of sources other jobs own;
            // alert only on what this run fetched.
            let bad: Vec<String> = run_summaries
                .iter()
                .filter(|s| s.status != "ok" && s.status != "dry_run_ok")
                .map(|s| {
                    format!(
                        "{}: {} ({})",
                        s.source,
                        s.status,
                        s.error.as_deref().unwrap_or("unknown")
                    )
                })
                .collect();
            if !bad.is_empty() {
                if !args.dry_run && !args.no_dingtalk {
                    notify(
                        &args.dingtalk_webhook_env,
                        &args.dingtalk_secret_env,
                        &format!(
                            "[commodity-fundamentals-sync] 部分数据源同步异常\n{}",
                            bad.join("\n")
                        ),
                    );
                }
                std::process::exit(1);
            }
        }
        Err(e) => {
            eprintln!("commodity-fundamentals-sync failed: {e:#}");
            if !args.dry_run && !args.no_dingtalk {
                notify(
                    &args.dingtalk_webhook_env,
                    &args.dingtalk_secret_env,
                    &format!("[commodity-fundamentals-sync] 同步失败: {e:#}"),
                );
            }
            std::process::exit(1);
        }
    }
}
