//! Session snapshot of the production archive, upgraded automatically when
//! the reference service only adds the sessions of new products.
//!
//! The archive is trimmed with the snapshot recorded in
//! `<baseline_root>/_provenance/continuous_sessions.json`. When the latest
//! snapshot adds products and leaves every existing row unchanged, files
//! already trimmed are exactly what the new snapshot produces, so the record
//! is upgraded in place (the previous one is kept, plus an upgrade note).
//! Any change to an existing product is left for a person to review.
use anyhow::{Context, Result};
use cn_futures_trim::sessions::{provenance_record, ContinuousSessions};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

pub enum Decision {
    Unchanged,
    /// Only new products: upgrade to `as_of`.
    Upgrade {
        as_of: String,
        added: Vec<Value>,
        products: BTreeSet<String>,
        sessions: Box<ContinuousSessions>,
    },
    /// Existing products changed: keep the current snapshot.
    Review {
        as_of: String,
        detail: String,
    },
}

fn rows(identity: &Value) -> BTreeSet<String> {
    identity["sessions"]
        .as_array()
        .map(|a| a.iter().map(Value::to_string).collect())
        .unwrap_or_default()
}

fn product(row: &Value) -> String {
    format!(
        "{}.{}",
        row["venue"].as_str().unwrap_or(""),
        row["product_id"].as_str().unwrap_or("")
    )
}

fn provenance_path(archive: &Path) -> PathBuf {
    archive.join("_provenance/continuous_sessions.json")
}

/// Compares the archive's snapshot with the latest one of the reference service.
pub fn check(archive: &Path, session_api: &str, today: &str) -> Result<Decision> {
    let path = provenance_path(archive);
    let current: Value =
        serde_json::from_slice(&fs::read(&path).with_context(|| format!("read {path:?}"))?)?;
    let latest = ContinuousSessions::fetch(session_api, Some(today))?;
    let (old, new) = (rows(&current["session_identity"]), rows(latest.identity()));
    let as_of = latest.state().as_of.clone();
    if old == new {
        return Ok(Decision::Unchanged);
    }
    let parse = |s: &String| serde_json::from_str::<Value>(s).expect("serialized row");
    let removed: Vec<Value> = old.difference(&new).map(parse).collect();
    let added: Vec<Value> = new.difference(&old).map(parse).collect();
    let known: BTreeSet<String> = old.iter().map(|r| product(&parse(r))).collect();
    let touched: BTreeSet<String> = added
        .iter()
        .map(product)
        .filter(|p| known.contains(p))
        .chain(removed.iter().map(product))
        .collect();
    if !touched.is_empty() {
        return Ok(Decision::Review {
            as_of,
            detail: format!(
                "已有品种的交易时段变化：{}（新增 {} 行，删除 {} 行）",
                touched.into_iter().collect::<Vec<_>>().join(" "),
                added.len(),
                removed.len()
            ),
        });
    }
    let products = added.iter().map(product).collect();
    Ok(Decision::Upgrade {
        as_of,
        added,
        products,
        sessions: Box::new(latest),
    })
}

fn write_json(path: &Path, value: &Value) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(value)?).with_context(|| format!("write {tmp:?}"))?;
    fs::rename(&tmp, path).with_context(|| format!("rename {tmp:?} -> {path:?}"))
}

/// Keeps the current record as `continuous_sessions.<YYYYMMDD>.json`, writes
/// the new one and `snapshot_upgrade_<YYYYMMDD>.json`.
pub fn apply(
    archive: &Path,
    session_api: &str,
    as_of: &str,
    added: &[Value],
    products: &BTreeSet<String>,
    sessions: &ContinuousSessions,
) -> Result<()> {
    let path = provenance_path(archive);
    let dir = path.parent().expect("provenance dir");
    let current: Value = serde_json::from_slice(&fs::read(&path)?)?;
    let previous_as_of = current["requested_session_as_of"]
        .as_str()
        .context("current provenance has no requested_session_as_of")?;
    let previous = format!(
        "continuous_sessions.{}.json",
        previous_as_of.replace('-', "")
    );
    if !dir.join(&previous).exists() {
        fs::copy(&path, dir.join(&previous))?;
    }
    let names = products.iter().cloned().collect::<Vec<_>>().join(" ");
    let note = json!({
        "upgraded_utc": chrono::Utc::now().date_naive().to_string(),
        "from_snapshot_as_of": previous_as_of,
        "to_snapshot_as_of": as_of,
        "added_sessions": added.iter().map(|r| json!([
            r["venue"], r["product_id"], r["segment_no"], r["time_begin"], r["time_end"],
            r["crosses_midnight"], r["is_active"],
        ])).collect::<Vec<_>>(),
        "removed_sessions": [],
        "reason": format!("New products {names}: the snapshot only adds their sessions, so files already trimmed with the {previous_as_of} snapshot are exactly what the new snapshot produces."),
        "evidence": format!("Set difference of the active session rows: {} added, 0 removed; every added row belongs to a product absent from the {previous_as_of} snapshot.", added.len()),
        "previous_provenance": previous,
        "tool": "cn-daily (automatic upgrade, additions only)",
    });
    write_json(
        &dir.join(format!("snapshot_upgrade_{}.json", as_of.replace('-', ""))),
        &note,
    )?;
    write_json(
        &path,
        &provenance_record(session_api, Some(as_of), sessions),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(venue: &str, product: &str, seg: u32, begin: &str, end: &str) -> Value {
        json!({"venue": venue, "product_id": product, "segment_no": seg, "time_begin": begin,
               "time_end": end, "crosses_midnight": false, "is_active": true})
    }

    fn identity(rows: &[Value]) -> Value {
        json!({"as_of": "x", "timezone": "Asia/Shanghai", "sessions": rows})
    }

    #[test]
    fn additions_of_new_products_and_changes_of_existing_ones_are_told_apart() {
        let cu = row("SHFE", "cu", 1, "09:00:00", "10:15:00");
        let cm = row("SHFE", "cm", 1, "09:00:00", "10:15:00");
        let old = rows(&identity(&[cu.clone()]));
        let new = rows(&identity(&[cu.clone(), cm.clone()]));
        let known: BTreeSet<String> = old
            .iter()
            .map(|r| product(&serde_json::from_str(r).unwrap()))
            .collect();
        let added: Vec<String> = new.difference(&old).cloned().collect();
        assert_eq!(added.len(), 1);
        assert!(!known.contains(&product(&serde_json::from_str(&added[0]).unwrap())));
        // An existing product's window change is not an addition.
        let cu_late = row("SHFE", "cu", 1, "09:00:00", "10:30:00");
        let changed = rows(&identity(&[cu_late]));
        let added: Vec<String> = changed.difference(&old).cloned().collect();
        assert!(known.contains(&product(&serde_json::from_str(&added[0]).unwrap())));
    }
}
