//! Source adapters and shared HTTP fetching utilities.
pub mod eastmoney;
pub mod eia;
pub mod fred;
pub mod usda;
pub mod westmetall;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct FetchedPayload {
    pub bytes: Vec<u8>,
    pub last_modified_utc: Option<DateTime<Utc>>,
}

#[derive(Clone)]
pub struct HttpClients {
    /// Respects environment proxy (`HTTPS_PROXY` / `HTTP_PROXY`) for overseas endpoints.
    pub proxy: reqwest::Client,
    /// Direct connection bypassing proxy (`no_proxy()`) for domestic endpoints and direct fallback.
    pub direct: reqwest::Client,
    pub retries: u32,
}

impl HttpClients {
    pub fn build(timeout_seconds: u64, retries: u32) -> Result<Self> {
        let proxy = reqwest::Client::builder()
            .timeout(Duration::from_secs(timeout_seconds))
            .connect_timeout(Duration::from_secs(20))
            .user_agent("market-replay/commodity-fundamentals-sync")
            .build()
            .context("build proxy-aware HTTP client")?;
        let direct = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(timeout_seconds))
            .connect_timeout(Duration::from_secs(20))
            .user_agent("market-replay/commodity-fundamentals-sync")
            .build()
            .context("build direct no-proxy HTTP client")?;
        Ok(Self {
            proxy,
            direct,
            retries,
        })
    }

    pub async fn get_bytes(&self, use_direct: bool, url: &str) -> Result<FetchedPayload> {
        let client = if use_direct {
            &self.direct
        } else {
            &self.proxy
        };
        fetch_with_retry(client, url, self.retries).await
    }

    /// Tries direct connection first (with full retries), falling back to proxy only if direct fails.
    pub async fn get_bytes_direct_then_proxy(&self, url: &str) -> Result<FetchedPayload> {
        match fetch_with_retry(&self.direct, url, self.retries).await {
            Ok(p) => Ok(p),
            Err(direct_err) => fetch_with_retry(&self.proxy, url, 1)
                .await
                .with_context(|| {
                    format!("direct failed ({direct_err:#}); proxy fallback also failed")
                }),
        }
    }

    /// Fetches a URL with the system `curl` binary (direct connection, with retries).
    /// Used for FRED's public `fredgraph.csv` endpoint when `$FRED_API_KEY` is unset, and for
    /// EIA workbooks: since 2026-12-19 eia.gov answers 403 to this program's own User-Agent.
    pub async fn get_bytes_via_curl(
        &self,
        url: &str,
        timeout_seconds: u64,
    ) -> Result<FetchedPayload> {
        let url_owned = url.to_string();
        let retries = self.retries;
        tokio::task::spawn_blocking(move || {
            let mut last_err = None;
            for attempt in 0..=retries {
                if attempt > 0 {
                    std::thread::sleep(Duration::from_secs(2u64.pow(attempt.min(3))));
                }
                let out = std::process::Command::new("curl")
                    .args([
                        "-fsSL",
                        "--write-out",
                        "%{stderr}%header{last-modified}",
                        "--noproxy",
                        "*",
                        "--connect-timeout",
                        "15",
                        "--max-time",
                        &timeout_seconds.to_string(),
                        &url_owned,
                    ])
                    .output()
                    .context("spawn curl")?;
                if out.status.success() && !out.stdout.is_empty() {
                    return Ok(FetchedPayload {
                        bytes: out.stdout,
                        last_modified_utc: parse_http_date(&String::from_utf8_lossy(&out.stderr)),
                    });
                }
                let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
                last_err = Some(anyhow::anyhow!(
                    "curl exited with {}: {}",
                    out.status,
                    stderr
                ));
            }
            Err(last_err.unwrap_or_else(|| anyhow::anyhow!("curl failed for {url_owned}")))
        })
        .await
        .context("join curl task")?
    }
}

fn parse_http_date(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc2822(value.trim())
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

async fn fetch_with_retry(
    client: &reqwest::Client,
    url: &str,
    retries: u32,
) -> Result<FetchedPayload> {
    let mut last_err = None;
    for attempt in 0..=retries {
        if attempt > 0 {
            let backoff = Duration::from_secs(2u64.pow(attempt.min(4)));
            tokio::time::sleep(backoff).await;
        }
        match client.get(url).send().await {
            Ok(resp) => {
                let status = resp.status();
                let last_modified_utc = resp
                    .headers()
                    .get(reqwest::header::LAST_MODIFIED)
                    .and_then(|v| v.to_str().ok())
                    .and_then(parse_http_date);
                if status.is_success() {
                    let bytes = resp
                        .bytes()
                        .await
                        .with_context(|| format!("read response body from {url}"))?;
                    return Ok(FetchedPayload {
                        bytes: bytes.to_vec(),
                        last_modified_utc,
                    });
                }
                let retryable = status.as_u16() == 429 || status.is_server_error();
                let err = anyhow::anyhow!("HTTP {} from {}", status, url);
                if !retryable {
                    return Err(err);
                }
                last_err = Some(err);
            }
            Err(e) => {
                last_err = Some(anyhow::Error::new(e).context(format!("GET {url}")));
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to fetch {url}")))
}
