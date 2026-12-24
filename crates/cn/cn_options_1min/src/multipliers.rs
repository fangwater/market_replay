use crate::parse::Exchange;
use anyhow::{ensure, Context, Result};
use std::collections::HashMap;
use std::process::Command;

pub type Multipliers = HashMap<(Exchange, String), f64>;

pub fn load_multipliers(only_exchange: Option<Exchange>) -> Result<Multipliers> {
    // The CFFEX contract specifications quote each point at CNY 100.
    let mut result = Multipliers::from([
        ((Exchange::Ccfx, "IO".to_string()), 100.0),
        ((Exchange::Ccfx, "HO".to_string()), 100.0),
        ((Exchange::Ccfx, "MO".to_string()), 100.0),
    ]);
    if only_exchange == Some(Exchange::Ccfx) {
        return Ok(result);
    }

    let env_or = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
    let socket = env_or("MR_PG_SOCKET", mr_config::PG_SOCKET);
    let output = Command::new(env_or("MR_PSQL", mr_config::PSQL))
        .env("PGOPTIONS", "-c default_transaction_read_only=on")
        .args([
            "-X", "-h", socket.as_str(),
            "-p", "5433", "-U", "u171", "-d", "market_metadata", "-At", "-F", "\t",
            "-v", "ON_ERROR_STOP=1", "-c",
            "SELECT exchange, product, volume_multiple FROM public.domestic_future_product_multipliers WHERE verified",
        ])
        .output()
        .context("query verified commodity multipliers")?;
    ensure!(
        output.status.success(),
        "query verified commodity multipliers: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );

    let records = String::from_utf8(output.stdout)?;
    ensure!(
        !records.trim().is_empty(),
        "verified multiplier catalog is empty"
    );
    for line in records.lines() {
        let mut fields = line.splitn(3, '\t');
        let exchange = fields.next().and_then(Exchange::from_hist_market);
        let (Some(exchange), Some(product), Some(value)) = (exchange, fields.next(), fields.next())
        else {
            anyhow::bail!("invalid verified multiplier record {line:?}");
        };
        if exchange == Exchange::Ccfx || product == "ZC" {
            continue;
        }
        let value: f64 = value
            .parse()
            .with_context(|| format!("invalid multiplier in {line:?}"))?;
        ensure!(
            value.is_finite() && value > 0.0,
            "invalid multiplier in {line:?}"
        );
        result.insert((exchange, product.to_ascii_uppercase()), value);
    }
    Ok(result)
}
