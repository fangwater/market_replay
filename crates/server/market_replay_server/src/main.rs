//! `market-replay-server`: the one long-running process of market_replay.
//!
//! - CN futures market service: gRPC `cn_market.v1` on the cn_market config's
//!   `listen` (18312) and the dominant-contract HTTP API on the shared HTTP
//!   port (18313). Not started when `cn_host` names another host.
//! - Supervises the long-running children in `[[service]]` (restart with
//!   backoff) and runs the daily `[[job]]`s on their schedules through one
//!   queue. Status, history, logs and manual runs: `/admin` + `/api/admin/*`.
//!
//! PM2 manages only this process (and PostgreSQL); see AGENTS.md.

mod api;
mod config;
mod manager;
mod process;

use anyhow::{Context, Result};
use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::sync::watch;

#[derive(Parser)]
#[command(name = "market-replay-server")]
struct Cli {
    /// Default: $MARKET_REPLAY_CONFIG, else config/market_replay.toml.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Validate the config and print the schedule, then exit.
    #[arg(long)]
    check: bool,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = config::Config::load(cli.config.as_deref())?;
    if let Some(env) = &cfg.env_file {
        if env.exists() {
            let n = config::load_env_file(env)?;
            eprintln!("market-replay-server: loaded {n} variables from {env:?}");
        } else {
            eprintln!("market-replay-server: {env:?} not found; DingTalk disabled");
        }
    }
    // The in-process multiplier reader takes psql and its socket from here.
    // SAFETY: the runtime, and with it any other thread, starts below.
    for (key, value) in [
        ("MR_PSQL", &cfg.site.postgres.psql),
        ("MR_PG_SOCKET", &cfg.site.postgres.socket),
    ] {
        unsafe { std::env::set_var(key, value) };
    }
    if cli.check {
        match &cfg.site.cn_host {
            Some(host) => println!("domestic futures: served by {host}, not by this process"),
            None => println!("domestic futures: served by this process"),
        }
        for s in &cfg.services {
            println!(
                "service {:<28} enabled={} {:?} {:?}",
                s.name, s.enabled, s.run.command, s.run.args
            );
        }
        for j in &cfg.jobs {
            println!(
                "job     {:<28} enabled={} {} {:?} {:?}",
                j.name,
                j.enabled,
                j.schedule.at.join(",") + " " + &j.schedule.tz,
                j.run.command,
                j.run.args
            );
        }
        return Ok(());
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(run(cfg))
}

/// Connects the reference store (retrying while PostgreSQL comes up) and
/// serves `/api/v1` on its own listener until the stop signal.
async fn start_reference(
    r: &config::Reference,
    stop: watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>> {
    let url = cn_reference::database_url(r.env_file.as_deref())?;
    let mut tries = 0;
    let db = loop {
        match cn_reference::storage::Db::connect(&url, &r.schema).await {
            Ok(db) => break db,
            Err(e) if tries < 60 => {
                tries += 1;
                eprintln!("market-replay-server: reference store not ready ({e:#}); retry {tries}/60 in 5 s");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
            Err(e) => return Err(e.context("reference store never became available")),
        }
    };
    let state = cn_reference::api::AppState::new(db, r.fallback.clone())?;
    let listen = r.listen.clone();
    eprintln!(
        "market-replay-server: reference API on {listen} (fallback {})",
        r.fallback
    );
    // Bind before returning so a port conflict fails startup loudly.
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .with_context(|| format!("bind reference {listen}"))?;
    Ok(tokio::spawn(async move {
        let mut stop = stop;
        if let Err(e) = axum::serve(listener, cn_reference::api::router(state))
            .with_graceful_shutdown(async move {
                let _ = stop.wait_for(|v| *v).await;
            })
            .await
        {
            eprintln!("market-replay-server: reference API stopped: {e}");
        }
    }))
}

async fn run(cfg: config::Config) -> Result<()> {
    let (stop_tx, stop_rx) = watch::channel(false);
    let market_cfg = if cfg.site.serves_cn() {
        Some(cn_kline_server::Config::from_site(&cfg.site)?)
    } else {
        None
    };
    // The reference API lives in this process; start it before anything that
    // reads it (cn_market metadata, the dashboard) so there is no ordering
    // race with the Python fallback child.
    let reference_task = match &cfg.reference {
        Some(r) => Some(start_reference(r, stop_rx.clone()).await?),
        None => None,
    };
    // Children next: the Python reference fallback is one of them.
    let manager = manager::Manager::new(cfg.clone(), stop_rx.clone())?;
    let tasks = manager.start();
    let mut tries = 0;
    let market = loop {
        let Some(market_cfg) = &market_cfg else {
            break None;
        };
        match cn_kline_server::components(market_cfg.clone()).await {
            Ok(m) => break Some(m),
            Err(e) if tries < 60 => {
                tries += 1;
                eprintln!(
                    "market-replay-server: cn_market not ready ({e:#}); retry {tries}/60 in 5 s"
                );
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
            Err(e) => {
                let _ = stop_tx.send(true);
                for t in tasks {
                    let _ = t.await;
                }
                return Err(e.context("cn_market metadata never became available"));
            }
        }
    };

    let mut http = api::router(manager.clone(), true);
    let mut grpc = None;
    let mut metadata_refresh = None;
    if let (Some(market), Some(market_cfg)) = (market, &market_cfg) {
        if let Some(dominant) = market.http {
            http = http.merge(dominant);
        }
        let addr: SocketAddr = market_cfg.listen.parse().context("cn_market listen")?;
        grpc = Some((addr, market.grpc));
        metadata_refresh = Some(market.refresh);
    }
    {
        // Same port: UI at `/`, `/api/dashboard/*`; the page reads
        // `/api/admin/*` for services and jobs. Its refresher is one task on
        // this runtime, its IO bounded by the dashboard's `io_permits`.
        let dcfg = data_dashboard::Config::from_site(&cfg.site)?;
        let state = data_dashboard::AppState::new(dcfg)?;
        data_dashboard::spawn_background(state.clone());
        http = http.merge(data_dashboard::router(state));
    }
    if let Some(reference) = &cfg.cme_reference {
        http = http.merge(cme_reference::router(&reference.parsed_dir));
    }
    if let Some(b) = &cfg.backtest {
        let state = backtest_workbench::AppState::new(&b.config)?;
        http = http.merge(backtest_workbench::router(state));
    }
    let listener = tokio::net::TcpListener::bind(&cfg.http.listen)
        .await
        .with_context(|| format!("bind {}", cfg.http.listen))?;
    eprintln!(
        "market-replay-server: HTTP on {}, gRPC {}",
        cfg.http.listen,
        match (&grpc, &cfg.site.cn_host) {
            (Some((addr, _)), _) => format!("on {addr}"),
            (None, host) => format!(
                "not served (domestic futures run on {})",
                host.as_deref().unwrap_or("-")
            ),
        }
    );

    let mut s1 = stop_rx.clone();
    let http_task = tokio::spawn(async move {
        let app = http.into_make_service_with_connect_info::<SocketAddr>();
        if let Err(e) = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = s1.wait_for(|v| *v).await;
            })
            .await
        {
            eprintln!("market-replay-server: HTTP stopped: {e}");
        }
    });
    let grpc_task = grpc.map(|(addr, service)| {
        let mut s2 = stop_rx.clone();
        tokio::spawn(async move {
            if let Err(e) = tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_shutdown(addr, async move {
                    let _ = s2.wait_for(|v| *v).await;
                })
                .await
            {
                eprintln!("market-replay-server: gRPC stopped: {e}");
            }
        })
    });

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    eprintln!("market-replay-server: stopping (children get SIGTERM)");
    let _ = stop_tx.send(true);
    for t in tasks {
        let _ = t.await;
    }
    if let Some(t) = metadata_refresh {
        t.abort();
    }
    let _ = http_task.await;
    if let Some(t) = grpc_task {
        let _ = t.await;
    }
    if let Some(t) = reference_task {
        let _ = t.await;
    }
    eprintln!("market-replay-server: stopped");
    Ok(())
}
