//! Dashboard settings derived from `config/market_replay.toml`. Every path
//! is read-only for the dashboard.
use anyhow::Result;
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "d_listen")]
    pub listen: String,
    /// Standalone binary only (inside market-replay-server the server's HTTP
    /// port and runtime are used).
    #[serde(default = "d_workers")]
    pub workers: usize,
    /// Max concurrent filesystem / subprocess jobs started by requests.
    #[serde(default = "d_io_permits")]
    pub io_permits: usize,

    pub cn: CnConfig,
    /// Dashboard of the host that runs the domestic futures pipeline, when it
    /// is not this one. The domestic panels are then a link to it.
    #[serde(default)]
    pub cn_dashboard: Option<String>,
    pub lseg: LsegConfig,
    pub ib: IbConfig,
    pub services: ServicesConfig,
    pub names: NamesConfig,
    pub missing: crate::missing::MissingConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CnConfig {
    /// The cn-daily paths the dashboard reads.
    pub daily: CnDaily,
    /// HTTP dominant-contract API of cn-kline-server.
    pub dominant_api: String,
    /// psql binary + socket for the read-only metadata queries.
    pub psql: PathBuf,
    pub pg_host: String,
    pub pg_port: u16,
    pub pg_db: String,
    pub pg_user: String,
    /// `size_thresholds/dominant_by_day` (one `<YYYYMM>/` directory per month);
    /// only its directory listing is read, for the 任务进度 table.
    #[serde(default)]
    pub size_thresholds_dir: Option<PathBuf>,
    /// State JSON written by `commodity-fundamentals-sync` (read-only).
    #[serde(default)]
    pub fundamentals_state: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LsegConfig {
    pub catalog: PathBuf,
    pub problems_dir: PathBuf,
    /// Future lseg-daily driver state (may not exist yet).
    pub lseg_daily_state: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IbConfig {
    pub state: PathBuf,
    pub contracts_json: PathBuf,
    pub log_dir: PathBuf,
    pub problems_csv: PathBuf,
    /// State JSON written by `ibkr-delivery-daily` (read-only).
    #[serde(default)]
    pub delivery_state: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServicesConfig {
    pub mdl_replay: MdlReplay,
    pub reference_api: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NamesConfig {
    /// `lseg_exchange_groups_*/exchange_summary.csv` (Chinese exchange names).
    pub exchange_summary_csv: PathBuf,
    /// `lseg_exchange_groups_*/ric_catalog.csv` (LSEG per-RIC descriptions).
    pub ric_catalog_csv: PathBuf,
    /// `ib_tas_all_futures_*/all_ib_futures_tas_matches.csv` (IB symbol -> TAS root).
    pub ib_matches_csv: PathBuf,
    /// `ib_tas_all_futures_*/ib_futures_snapshot.json` (IB multipliers, names).
    pub ib_snapshot_json: PathBuf,
    /// Maintained Chinese-name table (`data/product_names.toml`); its
    /// entries take priority over the compiled-in names. Optional: when unset
    /// or unreadable the compiled-in names are used (load error shown as a
    /// warning).
    #[serde(default)]
    pub product_names_toml: Option<PathBuf>,
}

fn d_listen() -> String {
    "0.0.0.0:18320".into()
}
fn d_workers() -> usize {
    2
}
fn d_io_permits() -> usize {
    4
}

impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        Self::from_site(&mr_config::Site::load(path)?)
    }

    pub fn from_site(site: &mr_config::Site) -> Result<Self> {
        let delivery = &site.roots.lseg_delivery;
        let artifacts = site.lseg("artifacts");
        Ok(Self {
            listen: d_listen(),
            workers: d_workers(),
            io_permits: d_io_permits(),
            cn_dashboard: site.cn_dashboard_url(),
            cn: CnConfig {
                daily: CnDaily {
                    msg_root: site.cn("msg_http_daily"),
                    baseline_root: site.roots.cn_archive.clone(),
                    log_dir: site.cn("logs/cn_daily"),
                    state_file: site.cn("cn_daily_state.json"),
                    ready_after: d_ready(),
                    roll_root: Some(site.cn("roll")),
                    session_as_of: if site.serves_cn() {
                        Some(site.cn_session_as_of()?)
                    } else {
                        None
                    },
                },
                dominant_api: site.dominant_api(),
                psql: site.postgres.psql.clone(),
                pg_host: site.postgres.socket.display().to_string(),
                pg_port: mr_config::PG_PORT,
                pg_db: mr_config::PG_DB.into(),
                pg_user: mr_config::PG_USER.into(),
                size_thresholds_dir: Some(site.cn("size_thresholds/dominant_by_day")),
                fundamentals_state: Some(site.cn("fundamentals_runtime/state.json")),
            },
            lseg: LsegConfig {
                catalog: delivery.join("meta/catalog.sqlite"),
                problems_dir: delivery.join("meta/problems"),
                lseg_daily_state: site.lseg("runtime/lseg_daily/state.json"),
            },
            ib: IbConfig {
                state: site.lseg("runtime/ib_kline_export/state.json"),
                contracts_json: site.lseg("runtime/ib_kline_export/ib_contracts.json"),
                log_dir: site.lseg("logs/ib_kline_daily"),
                problems_csv: delivery.join("meta/problems/ib_kline/problems.csv"),
                delivery_state: Some(site.lseg("runtime/ibkr_delivery/state.json")),
            },
            services: ServicesConfig {
                mdl_replay: MdlReplay {
                    cache_root: site.cn("mdl_replay_cache"),
                    cache_max_gb: d_cache_gb(),
                },
                reference_api: site.reference_api(),
            },
            names: NamesConfig {
                exchange_summary_csv: artifacts
                    .join(&site.dashboard.lseg_groups)
                    .join("exchange_summary.csv"),
                ric_catalog_csv: artifacts
                    .join(&site.dashboard.lseg_groups)
                    .join("ric_catalog.csv"),
                ib_matches_csv: artifacts
                    .join(&site.dashboard.ib_tas)
                    .join("all_ib_futures_tas_matches.csv"),
                ib_snapshot_json: artifacts
                    .join(&site.dashboard.ib_tas)
                    .join("ib_futures_snapshot.json"),
                product_names_toml: Some(site.data("product_names.toml")),
            },
            missing: crate::missing::MissingConfig {
                source: site.sources.lseg.clone(),
                calendar: site.lseg(&site.usstock.calendar),
                stock_root: site.roots.usstock_hdd.clone(),
                stock_start: site.usstock.start_date.to_string().parse()?,
            },
        })
    }
}

/// The cn-daily paths the dashboard reads.
#[derive(Debug, Clone, Deserialize)]
pub struct CnDaily {
    pub msg_root: PathBuf,
    pub baseline_root: PathBuf,
    pub log_dir: PathBuf,
    pub state_file: PathBuf,
    #[serde(default = "d_ready")]
    pub ready_after: String,
    pub roll_root: Option<PathBuf>,
    pub session_as_of: Option<String>,
}

fn d_ready() -> String {
    "16:00".into()
}

/// The mdl-replay cache the dashboard reads.
#[derive(Debug, Clone, Deserialize)]
pub struct MdlReplay {
    pub cache_root: PathBuf,
    #[serde(default = "d_cache_gb")]
    pub cache_max_gb: u64,
}

fn d_cache_gb() -> u64 {
    48
}
