//! The single market_replay configuration file, `config/market_replay.toml`.
//!
//! The file holds only host-specific values: a few roots, ports, upstream
//! sources, pinned artifacts and the service/job table. Every other path is a
//! fixed subdirectory of a root (the methods below), and every tunable is a
//! code default. `market-replay-server` exports [`ENV_CONFIG`] to its children,
//! so a job finds the same file without a `--config` argument.
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Environment variable naming the config file (set for every child).
pub const ENV_CONFIG: &str = "MARKET_REPLAY_CONFIG";
/// Used when neither `--config` nor [`ENV_CONFIG`] is given (jobs run from
/// the repository root).
pub const DEFAULT_PATH: &str = "config/market_replay.toml";

/// DingTalk robot credentials, loaded from `env_file` by the server.
pub const DINGTALK_WEBHOOK_ENV: &str = "CN_FUTURES_DB_DINGTALK_WEBHOOK_URL";
pub const DINGTALK_SECRET_ENV: &str = "CN_FUTURES_DB_DINGTALK_SECRET";

/// Local PostgreSQL `market_metadata` (read through psql or a URL). `[postgres]`
/// in the config overrides the first two on hosts with another layout.
pub const PSQL: &str = "/mnt/nvme-raid0-28t/apps/pgsql16/bin/psql";
pub const PG_SOCKET: &str = "/mnt/nvme-raid0-28t/fanghaizhou/postgresql/domestic_futures/16/run";
pub const PG_PORT: u16 = 5433;
pub const PG_DB: &str = "market_metadata";
pub const PG_USER: &str = "u171";

/// Python reference UI behind the Rust reference API.
pub const REFERENCE_FALLBACK_PORT: u16 = 18766;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Site {
    /// This host's LAN address: DingTalk host tag, dashboard links, MCP allow-list.
    pub host: String,
    /// Host that runs the domestic futures services, when it is not this one.
    /// This host then serves none of them (gRPC, dominant and reference APIs,
    /// their dashboard panels); its MCP forwards domestic queries there.
    #[serde(default)]
    pub cn_host: Option<String>,
    /// Run history and per-process logs of market-replay-server.
    pub state_dir: PathBuf,
    /// Private KEY=VALUE file (mode 600) loaded into the server environment.
    #[serde(default)]
    pub env_file: Option<PathBuf>,
    pub ports: Ports,
    pub roots: Roots,
    pub sources: Sources,
    #[serde(default)]
    pub postgres: Postgres,
    pub cn_options: CnOptions,
    pub lseg_daily: LsegDaily,
    pub usstock: Usstock,
    pub dashboard: Dashboard,
    /// Optional backtest workbench (`cn_futures_backtest` config file).
    #[serde(default)]
    pub backtest: Option<Backtest>,
    #[serde(default, rename = "service")]
    pub services: Vec<Service>,
    #[serde(default, rename = "job")]
    pub jobs: Vec<Job>,
    #[serde(skip)]
    path: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ports {
    pub http: u16,
    pub grpc: u16,
    pub reference: u16,
    pub usstock: u16,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Roots {
    /// Release directory; binaries run from `current/bin`.
    pub deploy: PathBuf,
    /// CN futures working data (NVMe).
    pub cn_data: PathBuf,
    /// Production `baseline_data_1min`; its `_provenance` fixes the session snapshot.
    pub cn_archive: PathBuf,
    pub cn_option_archive: PathBuf,
    /// LSEG / CME / IB / US stock working data (NVMe).
    pub lseg_data: PathBuf,
    /// LSEG raw packages and exported parquet (HDD).
    pub lseg_hdd: PathBuf,
    /// Shared LSEG delivery (NFS).
    pub lseg_delivery: PathBuf,
    pub usstock_hdd: PathBuf,
    pub usstock_deploy: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sources {
    /// Tonglian MDL message files over HTTP (`<YYYYMMDD>/mdl_*.csv`).
    pub tonglian_msg: String,
    /// Closed baseline minutes over ZMQ.
    pub tonglian_zmq: String,
    /// Historical option minutes (`future_opt_pricemin/`, `idx_opt_pricemin/`).
    pub tonglian_options: String,
    pub tonglian_options_daily: String,
    /// LSEG packages (`future_daily/normalised/`, `stock_daily/{normalised,raw}/`).
    pub lseg: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Postgres {
    pub psql: PathBuf,
    /// Unix socket directory.
    pub socket: PathBuf,
}

impl Default for Postgres {
    fn default() -> Self {
        Self {
            psql: PSQL.into(),
            socket: PG_SOCKET.into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CnOptions {
    pub cutoff_day: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LsegDaily {
    /// Pinned artifacts, relative to `roots.lseg_data`.
    pub approved_exchanges: PathBuf,
    pub hrd: Vec<PathBuf>,
    pub kline_base_plan: PathBuf,
    pub kline_cache: PathBuf,
    pub kline_witnesses: PathBuf,
    pub workers: LsegWorkers,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LsegWorkers {
    pub download: usize,
    pub stage: usize,
    pub replay: usize,
    pub parse: usize,
    pub export: usize,
    pub status: usize,
    pub kline: usize,
    pub kline_groups: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usstock {
    pub start_date: toml::value::Datetime,
    pub daily_source_start: String,
    pub daily_first_month: String,
    /// Relative to `roots.lseg_data`.
    pub calendar: PathBuf,
    /// Relative to the raw RocksDB root.
    pub first_size_reference: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dashboard {
    /// Directory names under `roots.lseg_data/artifacts`.
    pub lseg_groups: PathBuf,
    pub ib_tas: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backtest {
    pub config: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    /// Relative to the repository root; default the repository root.
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    /// `bin/<name>` = current release binary; other relative paths are
    /// relative to the repository root.
    pub command: PathBuf,
    /// `bin/<name>` arguments are resolved like `command`.
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Long-running child, restarted with backoff when it exits.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
    pub name: String,
    #[serde(default = "yes")]
    pub enabled: bool,
    pub description: String,
    #[serde(flatten)]
    pub run: Command,
    /// SIGTERM -> SIGKILL grace period on stop.
    #[serde(default = "d_service_stop")]
    pub stop_timeout_s: u64,
}

/// One-shot task started on a daily schedule (or from the page).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub name: String,
    #[serde(default = "yes")]
    pub enabled: bool,
    pub description: String,
    #[serde(flatten)]
    pub run: Command,
    /// Local start times "HH:MM" in `tz`.
    pub at: Vec<String>,
    #[serde(default = "d_tz")]
    pub tz: String,
    /// Optional weekday filter ("Mon".."Sun"); empty = every day.
    #[serde(default)]
    pub weekdays: Vec<String>,
    /// Optional day-of-month filter (1..=28); empty = every day.
    #[serde(default)]
    pub month_days: Vec<u32>,
    #[serde(default = "d_timeout")]
    pub timeout_minutes: u64,
    /// A failed run is repeated this many minutes after it ended, until one
    /// succeeds; every failure and the recovery are sent to DingTalk.
    #[serde(default)]
    pub retry_minutes: Option<u64>,
    /// Jobs to run again once this one succeeds after a failure: they read
    /// its output and found nothing new in the meantime.
    #[serde(default)]
    pub rerun_on_recovery: Vec<String>,
    #[serde(default = "d_job_stop")]
    pub stop_timeout_s: u64,
}

fn yes() -> bool {
    true
}
fn d_service_stop() -> u64 {
    10
}
fn d_job_stop() -> u64 {
    30
}
fn d_timeout() -> u64 {
    12 * 60
}
fn d_tz() -> String {
    "Asia/Shanghai".into()
}

/// `--config`, else [`ENV_CONFIG`], else [`DEFAULT_PATH`].
pub fn locate(arg: Option<&Path>) -> PathBuf {
    arg.map(Path::to_path_buf)
        .or_else(|| std::env::var_os(ENV_CONFIG).map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from(DEFAULT_PATH))
}

impl Site {
    /// Loads [`locate`]`(arg)`.
    pub fn load(arg: Option<&Path>) -> Result<Self> {
        Self::from_path(&locate(arg))
    }

    pub fn from_path(path: &Path) -> Result<Self> {
        let path = std::fs::canonicalize(path)
            .with_context(|| format!("market_replay config {path:?}"))?;
        let text = std::fs::read_to_string(&path).with_context(|| format!("read {path:?}"))?;
        let mut site: Site = toml::from_str(&text).with_context(|| format!("parse {path:?}"))?;
        site.path = path;
        site.validate()?;
        Ok(site)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.host.parse::<std::net::Ipv4Addr>().is_ok(),
            "host must be this machine's IPv4 address"
        );
        for root in [
            &self.roots.deploy,
            &self.roots.cn_data,
            &self.roots.cn_archive,
            &self.roots.cn_option_archive,
            &self.roots.lseg_data,
            &self.roots.lseg_hdd,
            &self.roots.lseg_delivery,
            &self.roots.usstock_hdd,
            &self.roots.usstock_deploy,
        ] {
            ensure!(root.is_absolute(), "root {root:?} must be absolute");
        }
        Ok(())
    }

    /// The config file (absolute).
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Repository root: the parent of the config directory.
    pub fn repo(&self) -> PathBuf {
        self.path
            .parent()
            .and_then(Path::parent)
            .expect("config file lives in <repo>/config")
            .to_path_buf()
    }

    /// Versioned data files kept in the repository (`<repo>/data`).
    pub fn data(&self, name: &str) -> PathBuf {
        self.repo().join("data").join(name)
    }

    /// Current release binaries.
    pub fn bin(&self) -> PathBuf {
        self.roots.deploy.join("current/bin")
    }

    /// `market_replay@<last two octets>`, e.g. `market_replay@30.38`.
    pub fn host_tag(&self) -> String {
        let octets: Vec<&str> = self.host.split('.').collect();
        format!("market_replay@{}", octets[octets.len() - 2..].join("."))
    }

    /// Whether this host runs the domestic futures services.
    pub fn serves_cn(&self) -> bool {
        self.cn_host.is_none()
    }

    fn cn_api_host(&self) -> &str {
        self.cn_host.as_deref().unwrap_or("127.0.0.1")
    }

    /// Dashboard of the host in `cn_host`.
    pub fn cn_dashboard_url(&self) -> Option<String> {
        let host = self.cn_host.as_ref()?;
        Some(format!("http://{host}:{}/", self.ports.http))
    }

    pub fn reference_api(&self) -> String {
        format!("http://{}:{}", self.cn_api_host(), self.ports.reference)
    }

    pub fn session_api(&self) -> String {
        format!("{}/api/v1/trading-sessions", self.reference_api())
    }

    pub fn dominant_api(&self) -> String {
        format!("http://{}:{}", self.cn_api_host(), self.ports.http)
    }

    pub fn dashboard_url(&self) -> String {
        format!("http://{}:{}/", self.host, self.ports.http)
    }

    pub fn cn(&self, name: &str) -> PathBuf {
        self.roots.cn_data.join(name)
    }

    pub fn lseg(&self, name: impl AsRef<Path>) -> PathBuf {
        self.roots.lseg_data.join(name)
    }

    /// `postgresql://` URL of [`PG_DB`] over the local socket.
    pub fn database_url(&self) -> String {
        let socket: String = self
            .postgres
            .socket
            .display()
            .to_string()
            .bytes()
            .map(|b| match b {
                b'/' => "%2F".to_string(),
                b => (b as char).to_string(),
            })
            .collect();
        format!("postgresql:///{PG_DB}?host={socket}&port={PG_PORT}&user={PG_USER}")
    }

    /// The session snapshot the CN archive was trimmed with
    /// (`<cn_archive>/_provenance/continuous_sessions.json`). Live bars and the
    /// daily trim must use the same one.
    pub fn cn_session_as_of(&self) -> Result<String> {
        session_as_of(&self.roots.cn_archive)
    }

    /// Resolves a service/job command or argument (`bin/<name>`, repo-relative).
    pub fn resolve(&self, value: &Path) -> PathBuf {
        if let Ok(rest) = value.strip_prefix("bin") {
            self.bin().join(rest)
        } else if value.is_relative() {
            self.repo().join(value)
        } else {
            value.to_path_buf()
        }
    }

    /// Working directory of a service/job.
    pub fn cwd(&self, run: &Command) -> PathBuf {
        match &run.cwd {
            Some(dir) => self.resolve(dir),
            None => self.repo(),
        }
    }

    /// Arguments with `bin/<name>` resolved; other arguments unchanged.
    pub fn args(&self, run: &Command) -> Vec<String> {
        run.args
            .iter()
            .map(|a| {
                if a.starts_with("bin/") {
                    self.resolve(Path::new(a)).display().to_string()
                } else {
                    a.clone()
                }
            })
            .collect()
    }

    /// Environment for every child: the config file plus the roots that
    /// shell and Python jobs use, so none of them repeats a path.
    pub fn child_env(&self) -> Vec<(String, String)> {
        let p = |p: &Path| p.display().to_string();
        vec![
            (ENV_CONFIG.into(), p(&self.path)),
            ("MR_HOST".into(), self.host.clone()),
            ("MR_REPO".into(), p(&self.repo())),
            ("MR_BIN".into(), p(&self.bin())),
            ("MR_CN_DATA".into(), p(&self.roots.cn_data)),
            ("MR_CN_ARCHIVE".into(), p(&self.roots.cn_archive)),
            ("MR_LSEG_DATA".into(), p(&self.roots.lseg_data)),
            ("MR_LSEG_DELIVERY".into(), p(&self.roots.lseg_delivery)),
            ("MR_PSQL".into(), p(&self.postgres.psql)),
            ("MR_PG_SOCKET".into(), p(&self.postgres.socket)),
            ("EXCHANGE_MCP_CN_URL".into(), self.reference_api()),
            ("EXCHANGE_MCP_CN_MARKET_URL".into(), self.dominant_api()),
        ]
    }
}

/// `requested_session_as_of` of `<archive>/_provenance/continuous_sessions.json`.
pub fn session_as_of(archive: &Path) -> Result<String> {
    let path = archive.join("_provenance/continuous_sessions.json");
    let value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).with_context(|| format!("read {path:?}"))?)
            .with_context(|| format!("parse {path:?}"))?;
    match value
        .get("requested_session_as_of")
        .and_then(|v| v.as_str())
    {
        Some(day) if !day.is_empty() => Ok(day.to_string()),
        _ => bail!("{path:?} has no requested_session_as_of"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn site() -> Site {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../config/market_replay.toml");
        Site::from_path(&path).unwrap()
    }

    #[test]
    fn repository_config_parses_and_derives_paths() {
        let s = site();
        assert_eq!(s.host_tag(), "market_replay@30.38");
        assert_eq!(s.repo().join("config/market_replay.toml"), s.path());
        assert_eq!(
            s.resolve(Path::new("bin/cn-daily")),
            s.bin().join("cn-daily")
        );
        assert_eq!(s.resolve(Path::new("/bin/sh")), PathBuf::from("/bin/sh"));
        assert_eq!(
            s.resolve(Path::new("scripts/x.sh")),
            s.repo().join("scripts/x.sh")
        );
        assert_eq!(
            s.database_url(),
            "postgresql:///market_metadata?host=%2Fmnt%2Fnvme-raid0-28t%2Ffanghaizhou%2Fpostgresql%2Fdomestic_futures%2F16%2Frun&port=5433&user=u171"
        );
        assert!(s
            .jobs
            .iter()
            .all(|j| j.tz == "Asia/Shanghai" && !j.at.is_empty()));
    }

    #[test]
    fn domestic_endpoints_follow_cn_host() {
        let mut s = site();
        let mcp = |s: &Site| {
            let env: BTreeMap<_, _> = s.child_env().into_iter().collect();
            env["EXCHANGE_MCP_CN_URL"].clone()
        };
        s.cn_host = None;
        assert!(s.serves_cn());
        assert_eq!(s.reference_api(), "http://127.0.0.1:8765");
        assert_eq!(s.dominant_api(), "http://127.0.0.1:18313");
        assert_eq!(s.cn_dashboard_url(), None);
        assert_eq!(mcp(&s), "http://127.0.0.1:8765");
        s.cn_host = Some("10.0.0.9".into());
        assert!(!s.serves_cn());
        assert_eq!(s.dominant_api(), "http://10.0.0.9:18313");
        assert_eq!(
            s.cn_dashboard_url().as_deref(),
            Some("http://10.0.0.9:18313/")
        );
        assert_eq!(mcp(&s), "http://10.0.0.9:8765");
    }

    #[test]
    fn unknown_keys_are_rejected_at_every_level() {
        let text = std::fs::read_to_string(site().path()).unwrap();
        for (from, to) in [
            ("host = ", "hots = "),
            ("[ports]\n", "[ports]\nextra = 1\n"),
            ("[cn_options]\n", "[cn_options]\nextra = 1\n"),
        ] {
            let bad = text.replacen(from, to, 1);
            assert!(toml::from_str::<Site>(&bad).is_err(), "{to}");
        }
    }
}
