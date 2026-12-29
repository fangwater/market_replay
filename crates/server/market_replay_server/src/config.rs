use anyhow::{bail, ensure, Context, Result};
use chrono::{NaiveTime, Weekday};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// The server's view of `config/market_replay.toml`: listeners, the
/// reference APIs, and the service/job table with every path resolved.
#[derive(Debug, Clone)]
pub struct Config {
    /// Run history and per-process logs.
    pub state_dir: PathBuf,
    /// Private KEY=VALUE file (mode 600) loaded into the server environment
    /// and therefore inherited by every child (DingTalk, admin token).
    pub env_file: Option<PathBuf>,
    pub http: Http,
    /// Reference data (OpenCTP fees, ticks, sessions) API, served in-process.
    pub reference: Option<Reference>,
    /// CME historical definitions and status on the shared HTTP listener.
    pub cme_reference: Option<CmeReference>,
    pub backtest: Option<Dashboard>,
    pub services: Vec<Service>,
    pub jobs: Vec<Job>,
    pub site: mr_config::Site,
}

#[derive(Debug, Clone)]
pub struct Http {
    pub listen: String,
}

/// `cn_reference` API: Rust owns the listen port; paths it does not handle
/// (web UI, announcements, message fees, fee estimates, imports) are proxied
/// to the Python process at `fallback`.
#[derive(Debug, Clone)]
pub struct Reference {
    pub listen: String,
    pub fallback: String,
    /// KEY=VALUE file with CN_FUTURES_REF_DATABASE_URL (the Python `.env`),
    /// used when the variable is not in the environment.
    pub env_file: Option<PathBuf>,
    pub schema: String,
}

#[derive(Debug, Clone)]
pub struct CmeReference {
    pub parsed_dir: PathBuf,
}

fn d_ref_schema() -> String {
    "cn_futures_reference".to_string()
}

#[derive(Debug, Clone)]
pub struct Dashboard {
    pub config: PathBuf,
}

#[derive(Debug, Clone)]
pub struct Command {
    pub cwd: PathBuf,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
}

/// Long-running child, restarted with backoff when it exits.
#[derive(Debug, Clone)]
pub struct Service {
    pub name: String,
    pub enabled: bool,
    pub description: String,
    pub run: Command,
    /// SIGTERM -> SIGKILL grace period on stop.
    pub stop_timeout_s: u64,
}

/// One-shot task started on a daily schedule (or from the page). Jobs run
/// one at a time through a single queue.
#[derive(Debug, Clone)]
pub struct Job {
    pub name: String,
    pub enabled: bool,
    pub description: String,
    pub run: Command,
    pub schedule: Schedule,
    pub timeout_minutes: u64,
    pub retry_minutes: Option<u64>,
    pub rerun_on_recovery: Vec<String>,
    pub stop_timeout_s: u64,
}

#[derive(Debug, Clone)]
pub struct Schedule {
    /// IANA zone, e.g. "Asia/Shanghai" or "UTC".
    pub tz: String,
    /// Local start times "HH:MM".
    pub at: Vec<String>,
    /// Optional weekday filter ("Mon".."Sun"); empty = every day.
    pub weekdays: Vec<String>,
    /// Optional day-of-month filter (1..=28); empty = every day.
    pub month_days: Vec<u32>,
}

impl Schedule {
    pub fn zone(&self) -> Result<chrono_tz::Tz> {
        self.tz
            .parse()
            .map_err(|_| anyhow::anyhow!("unknown time zone {:?}", self.tz))
    }
    pub fn times(&self) -> Result<Vec<NaiveTime>> {
        self.at
            .iter()
            .map(|t| {
                NaiveTime::parse_from_str(t, "%H:%M").with_context(|| format!("bad time {t:?}"))
            })
            .collect()
    }
    pub fn days(&self) -> Result<Vec<Weekday>> {
        self.weekdays
            .iter()
            .map(|d| {
                d.parse::<Weekday>()
                    .map_err(|_| anyhow::anyhow!("bad weekday {d:?}"))
            })
            .collect()
    }
}

impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        Self::from_site(mr_config::Site::load(path)?)
    }

    pub fn from_site(site: mr_config::Site) -> Result<Self> {
        let repo = site.repo();
        let env: Vec<(String, String)> = site.child_env();
        let command = |run: &mr_config::Command| Command {
            cwd: site.cwd(run),
            command: site.resolve(&run.command),
            args: site.args(run),
            env: env.iter().cloned().chain(run.env.clone()).collect(),
        };
        let services = site
            .services
            .iter()
            .map(|s| Service {
                name: s.name.clone(),
                enabled: s.enabled,
                description: s.description.clone(),
                run: command(&s.run),
                stop_timeout_s: s.stop_timeout_s,
            })
            .collect();
        let jobs = site
            .jobs
            .iter()
            .map(|j| Job {
                name: j.name.clone(),
                enabled: j.enabled,
                description: j.description.clone(),
                run: command(&j.run),
                schedule: Schedule {
                    tz: j.tz.clone(),
                    at: j.at.clone(),
                    weekdays: j.weekdays.clone(),
                    month_days: j.month_days.clone(),
                },
                timeout_minutes: j.timeout_minutes,
                retry_minutes: j.retry_minutes,
                rerun_on_recovery: j.rerun_on_recovery.clone(),
                stop_timeout_s: j.stop_timeout_s,
            })
            .collect();
        let cfg = Config {
            state_dir: site.state_dir.clone(),
            env_file: site.env_file.clone(),
            http: Http {
                listen: format!("0.0.0.0:{}", site.ports.http),
            },
            reference: site.serves_cn().then(|| Reference {
                listen: format!("0.0.0.0:{}", site.ports.reference),
                fallback: format!("http://127.0.0.1:{}", mr_config::REFERENCE_FALLBACK_PORT),
                env_file: Some(repo.join("reference/.env")),
                schema: d_ref_schema(),
            }),
            cme_reference: Some(CmeReference {
                parsed_dir: repo.join("reference_cme/parsed"),
            }),
            backtest: site.backtest.as_ref().map(|b| Dashboard {
                config: site.resolve(&b.config),
            }),
            services,
            jobs,
            site,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        let mut names = BTreeSet::new();
        for n in self
            .services
            .iter()
            .map(|s| &s.name)
            .chain(self.jobs.iter().map(|j| &j.name))
        {
            ensure!(
                !n.is_empty()
                    && n.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "bad name {n:?}"
            );
            if !names.insert(n.clone()) {
                bail!("duplicate service/job name {n}");
            }
        }
        for j in &self.jobs {
            j.schedule.zone()?;
            ensure!(
                !j.schedule.times()?.is_empty(),
                "job {} has no start time",
                j.name
            );
            j.schedule.days()?;
            ensure!(
                j.retry_minutes.is_none_or(|m| (1..=1440).contains(&m)),
                "job {}: retry_minutes must be 1..1440",
                j.name
            );
            for next in &j.rerun_on_recovery {
                ensure!(
                    *next != j.name && self.jobs.iter().any(|other| other.name == *next),
                    "job {}: rerun_on_recovery names no other job: {next:?}",
                    j.name
                );
            }
            ensure!(
                j.schedule.month_days.iter().all(|d| (1..=28).contains(d)),
                "job {}: month_days must be 1..28",
                j.name
            );
        }
        Ok(())
    }
}

/// Loads KEY=VALUE lines (no shell expansion) from a private file into the
/// process environment. Refuses group/world-readable files.
pub fn load_env_file(path: &Path) -> Result<usize> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path)
        .with_context(|| format!("stat {path:?}"))?
        .permissions()
        .mode();
    ensure!(
        mode & 0o077 == 0,
        "{path:?} must not be group/world accessible (chmod 600)"
    );
    let mut n = 0;
    for line in std::fs::read_to_string(path)?.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let v = v.trim().trim_matches('"').trim_matches('\'');
        // SAFETY: called once at startup before any thread is spawned.
        unsafe { std::env::set_var(k.trim(), v) };
        n += 1;
    }
    Ok(n)
}
