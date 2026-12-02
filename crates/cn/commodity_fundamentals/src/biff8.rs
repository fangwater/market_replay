//! Minimal, zero-dependency OLE2 Compound Document + BIFF8 `.xls` parser
//! tailored for EIA Weekly Petroleum Status Report workbooks (`Data 1` sheet).
//!
//! Supports standard OLE2 FAT/DIFAT/Mini-Stream extraction and BIFF8 records:
//! `BOF`, `EOF`, `DATEMODE`, `BOUNDSHEET`, `NUMBER`, `RK`, `MULRK`, and `FORMULA` (numeric cache).
use anyhow::{anyhow, bail, ensure, Result};
use chrono::{Duration, NaiveDate};
use std::collections::BTreeMap;

const OLE2_MAGIC: [u8; 8] = [0xD0, 0xCF, 0x11, 0xE0, 0xA1, 0xB1, 0x1A, 0xE1];
const ENDOFCHAIN: u32 = 0xFFFFFFFE;
const FREESECT: u32 = 0xFFFFFFFF;

const REC_BOF: u16 = 0x0809;
const REC_EOF: u16 = 0x000A;
const REC_DATEMODE: u16 = 0x0022;
const REC_BOUNDSHEET: u16 = 0x0085;
const REC_NUMBER: u16 = 0x0203;
const REC_RK: u16 = 0x027E;
const REC_MULRK: u16 = 0x00BD;
const REC_FORMULA: u16 = 0x0006;

#[derive(Debug, Clone, PartialEq)]
pub struct EiaXlsPoint {
    pub obs_date: NaiveDate,
    pub value: f64,
}

fn u16_le(buf: &[u8], off: usize) -> Result<u16> {
    let b: [u8; 2] = buf
        .get(off..off + 2)
        .ok_or_else(|| anyhow!("unexpected EOF reading u16 at {off}"))?
        .try_into()?;
    Ok(u16::from_le_bytes(b))
}

fn u32_le(buf: &[u8], off: usize) -> Result<u32> {
    let b: [u8; 4] = buf
        .get(off..off + 4)
        .ok_or_else(|| anyhow!("unexpected EOF reading u32 at {off}"))?
        .try_into()?;
    Ok(u32::from_le_bytes(b))
}

fn f64_le(buf: &[u8], off: usize) -> Result<f64> {
    let b: [u8; 8] = buf
        .get(off..off + 8)
        .ok_or_else(|| anyhow!("unexpected EOF reading f64 at {off}"))?
        .try_into()?;
    Ok(f64::from_le_bytes(b))
}

/// Extract the `Workbook` (or `Book`) binary stream from an OLE2 `.xls` container.
pub fn extract_workbook_stream(data: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        data.len() >= 512 && data[0..8] == OLE2_MAGIC,
        "invalid OLE2 compound file header"
    );
    let sector_shift = u16_le(data, 30)? as u32;
    ensure!(
        sector_shift == 9 || sector_shift == 12,
        "unsupported OLE2 sector shift {sector_shift}"
    );
    let sector_size = 1usize << sector_shift;
    let mini_shift = u16_le(data, 32)? as u32;
    let mini_sector_size = 1usize << mini_shift;
    let first_dir_sector = u32_le(data, 48)?;
    let mini_cutoff = u32_le(data, 56)? as usize;
    let first_minifat_sector = u32_le(data, 60)?;
    let first_difat_sector = u32_le(data, 68)?;
    let num_difat_sectors = u32_le(data, 72)?;

    let sector_slice = |sec: u32| -> Result<&[u8]> {
        let off = 512usize
            .checked_add(
                (sec as usize)
                    .checked_mul(sector_size)
                    .ok_or_else(|| anyhow!("sector overflow"))?,
            )
            .ok_or_else(|| anyhow!("sector offset overflow"))?;
        data.get(off..off + sector_size)
            .ok_or_else(|| anyhow!("OLE2 sector {sec} out of bounds"))
    };

    // 1. Collect FAT sector numbers from header DIFAT (109 entries) + chained DIFAT sectors.
    let mut fat_sectors = Vec::new();
    for i in 0..109 {
        let s = u32_le(data, 76 + i * 4)?;
        if s != FREESECT && s != ENDOFCHAIN {
            fat_sectors.push(s);
        }
    }
    let mut difat_sec = first_difat_sector;
    let mut difat_seen = 0u32;
    while difat_sec != ENDOFCHAIN && difat_sec != FREESECT && difat_seen < num_difat_sectors {
        let buf = sector_slice(difat_sec)?;
        let entries = (sector_size / 4) - 1;
        for i in 0..entries {
            let s = u32_le(buf, i * 4)?;
            if s != FREESECT && s != ENDOFCHAIN {
                fat_sectors.push(s);
            }
        }
        difat_sec = u32_le(buf, entries * 4)?;
        difat_seen += 1;
    }

    // 2. Build FAT table.
    let mut fat = Vec::with_capacity(fat_sectors.len() * (sector_size / 4));
    for s in fat_sectors {
        let buf = sector_slice(s)?;
        for &chunk in buf.as_chunks::<4>().0 {
            fat.push(u32::from_le_bytes(chunk));
        }
    }

    let read_chain = |start: u32, max_len: Option<usize>| -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut cur = start;
        let mut steps = 0usize;
        let max_steps = fat.len().saturating_add(1);
        while cur != ENDOFCHAIN && cur != FREESECT {
            ensure!(steps < max_steps, "OLE2 FAT cycle detected");
            out.extend_from_slice(sector_slice(cur)?);
            if let Some(limit) = max_len {
                if out.len() >= limit {
                    out.truncate(limit);
                    break;
                }
            }
            cur = *fat
                .get(cur as usize)
                .ok_or_else(|| anyhow!("FAT index {cur} out of range"))?;
            steps += 1;
        }
        if let Some(limit) = max_len {
            out.truncate(limit);
        }
        Ok(out)
    };

    // 3. Read Directory stream and find Root Entry + Workbook/Book entry.
    let dir_bytes = read_chain(first_dir_sector, None)?;
    let mut root_start: Option<u32> = None;
    let mut root_size: usize = 0;
    let mut wb_entry: Option<(u32, usize)> = None;

    for entry in dir_bytes.as_chunks::<128>().0 {
        let name_len = u16_le(entry, 64)? as usize;
        let obj_type = entry[66];
        if obj_type == 0 || !(2..=64).contains(&name_len) {
            continue;
        }
        let utf16_units = (name_len - 2) / 2;
        let mut u16s = Vec::with_capacity(utf16_units);
        for i in 0..utf16_units {
            u16s.push(u16_le(entry, i * 2)?);
        }
        let name = String::from_utf16_lossy(&u16s);
        let start_sec = u32_le(entry, 116)?;
        let size = u32_le(entry, 120)? as usize;
        if obj_type == 5 {
            root_start = Some(start_sec);
            root_size = size;
        } else if obj_type == 2
            && (name.eq_ignore_ascii_case("Workbook") || name.eq_ignore_ascii_case("Book"))
        {
            wb_entry = Some((start_sec, size));
        }
    }

    let (wb_start, wb_size) =
        wb_entry.ok_or_else(|| anyhow!("OLE2 file does not contain a Workbook stream"))?;
    if wb_size >= mini_cutoff
        || first_minifat_sector == ENDOFCHAIN
        || first_minifat_sector == FREESECT
    {
        return read_chain(wb_start, Some(wb_size));
    }

    // Mini-stream fallback for small workbooks (< 4096 bytes).
    let root_start = root_start.ok_or_else(|| anyhow!("missing OLE2 Root Entry"))?;
    let mini_stream = read_chain(root_start, Some(root_size))?;
    let minifat_bytes = read_chain(first_minifat_sector, None)?;
    let mut minifat = Vec::with_capacity(minifat_bytes.len() / 4);
    for &chunk in minifat_bytes.as_chunks::<4>().0 {
        minifat.push(u32::from_le_bytes(chunk));
    }
    let mut out = Vec::with_capacity(wb_size);
    let mut cur = wb_start;
    let mut steps = 0usize;
    while cur != ENDOFCHAIN && cur != FREESECT && out.len() < wb_size {
        ensure!(steps <= minifat.len(), "OLE2 MiniFAT cycle detected");
        let off = (cur as usize) * mini_sector_size;
        let slice = mini_stream
            .get(off..off + mini_sector_size)
            .ok_or_else(|| anyhow!("mini sector {cur} out of bounds"))?;
        out.extend_from_slice(slice);
        cur = *minifat
            .get(cur as usize)
            .ok_or_else(|| anyhow!("MiniFAT index {cur} out of range"))?;
        steps += 1;
    }
    out.truncate(wb_size);
    Ok(out)
}

fn decode_rk(rk: u32) -> f64 {
    let div100 = (rk & 0x01) != 0;
    let is_int = (rk & 0x02) != 0;
    let val = if is_int {
        ((rk as i32) >> 2) as f64
    } else {
        let bits = ((rk & 0xFFFF_FFFC) as u64) << 32;
        f64::from_bits(bits)
    };
    if div100 {
        val / 100.0
    } else {
        val
    }
}

fn decode_biff8_short_string(payload: &[u8], off: usize) -> Result<String> {
    ensure!(payload.len() >= off + 2, "truncated BIFF8 short string");
    let char_count = payload[off] as usize;
    let flags = payload[off + 1];
    let is_utf16 = (flags & 0x01) != 0;
    let start = off + 2;
    if is_utf16 {
        let byte_len = char_count * 2;
        let bytes = payload
            .get(start..start + byte_len)
            .ok_or_else(|| anyhow!("truncated UTF-16 BIFF8 sheet name"))?;
        let u16s: Vec<u16> = bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&c| u16::from_le_bytes(c))
            .collect();
        Ok(String::from_utf16_lossy(&u16s))
    } else {
        let bytes = payload
            .get(start..start + char_count)
            .ok_or_else(|| anyhow!("truncated Latin-1 BIFF8 sheet name"))?;
        Ok(bytes.iter().map(|&b| b as char).collect())
    }
}

/// Convert an Excel numeric date serial to a `NaiveDate`.
/// Matches `xlrd.xldate_as_datetime` for both 1900 (`is_1904 = false`) and 1904 date systems.
pub fn excel_serial_to_date(serial: f64, is_1904: bool) -> Result<NaiveDate> {
    ensure!(
        serial.is_finite() && (1.0..2958466.0).contains(&serial),
        "Excel date serial out of range: {serial}"
    );
    let days = serial.floor() as i64;
    let base = if is_1904 {
        NaiveDate::from_ymd_opt(1904, 1, 1).unwrap()
    } else {
        // Excel 1900 system counts 1900-02-29 as day 60; for serial >= 60, origin is 1899-12-30.
        if days < 60 {
            NaiveDate::from_ymd_opt(1899, 12, 31).unwrap()
        } else {
            NaiveDate::from_ymd_opt(1899, 12, 30).unwrap()
        }
    };
    base.checked_add_signed(Duration::days(days))
        .ok_or_else(|| anyhow!("date overflow for serial {serial}"))
}

/// Parse an EIA Weekly Petroleum `.xls` workbook, extracting all `(obs_date, value)` pairs
/// from the `"Data 1"` worksheet (rows >= 3, col 0 = Excel date, col 1 = numeric value).
pub fn parse_eia_xls(data: &[u8]) -> Result<Vec<EiaXlsPoint>> {
    let wb = extract_workbook_stream(data)?;
    let mut pos = 0usize;
    let mut is_1904 = false;
    let mut sheets: Vec<(String, usize)> = Vec::new();

    // 1. Scan Workbook Globals substream (first BOF .. EOF).
    let mut in_globals = false;
    while pos + 4 <= wb.len() {
        let rec_id = u16_le(&wb, pos)?;
        let rec_len = u16_le(&wb, pos + 2)? as usize;
        let payload_start = pos + 4;
        let payload_end = payload_start + rec_len;
        ensure!(payload_end <= wb.len(), "truncated BIFF8 record at {pos}");
        let payload = &wb[payload_start..payload_end];

        match rec_id {
            REC_BOF => {
                in_globals = true;
            }
            REC_DATEMODE if in_globals && payload.len() >= 2 => {
                is_1904 = u16_le(payload, 0)? == 1;
            }
            REC_BOUNDSHEET if in_globals && payload.len() >= 8 => {
                let sheet_off = u32_le(payload, 0)? as usize;
                let name = decode_biff8_short_string(payload, 6)?;
                sheets.push((name, sheet_off));
            }
            REC_EOF if in_globals => {
                break;
            }
            _ => {}
        }
        pos = payload_end;
    }

    let (_, sheet_off) = sheets
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("Data 1"))
        .or_else(|| sheets.get(1))
        .ok_or_else(|| anyhow!("EIA XLS missing 'Data 1' worksheet (found: {:?})", sheets))?;

    // 2. Parse the target worksheet substream starting at `sheet_off`.
    let mut rows: BTreeMap<u16, (Option<f64>, Option<f64>)> = BTreeMap::new();
    let mut cur = *sheet_off;
    let mut started = false;
    while cur + 4 <= wb.len() {
        let rec_id = u16_le(&wb, cur)?;
        let rec_len = u16_le(&wb, cur + 2)? as usize;
        let p_start = cur + 4;
        let p_end = p_start + rec_len;
        ensure!(
            p_end <= wb.len(),
            "truncated worksheet BIFF8 record at {cur}"
        );
        let payload = &wb[p_start..p_end];

        match rec_id {
            REC_BOF => {
                started = true;
            }
            REC_EOF if started => {
                break;
            }
            REC_NUMBER if started && payload.len() >= 14 => {
                let r = u16_le(payload, 0)?;
                let c = u16_le(payload, 2)?;
                let v = f64_le(payload, 6)?;
                if r >= 3 && (c == 0 || c == 1) {
                    let entry = rows.entry(r).or_insert((None, None));
                    if c == 0 {
                        entry.0 = Some(v);
                    } else {
                        entry.1 = Some(v);
                    }
                }
            }
            REC_RK if started && payload.len() >= 10 => {
                let r = u16_le(payload, 0)?;
                let c = u16_le(payload, 2)?;
                let v = decode_rk(u32_le(payload, 6)?);
                if r >= 3 && (c == 0 || c == 1) {
                    let entry = rows.entry(r).or_insert((None, None));
                    if c == 0 {
                        entry.0 = Some(v);
                    } else {
                        entry.1 = Some(v);
                    }
                }
            }
            REC_MULRK if started && payload.len() >= 10 => {
                let r = u16_le(payload, 0)?;
                let first_col = u16_le(payload, 2)?;
                let last_col = u16_le(payload, payload.len() - 2)?;
                if r >= 3 && last_col >= first_col {
                    let count = (last_col - first_col + 1) as usize;
                    for i in 0..count {
                        let c = first_col + i as u16;
                        if c == 0 || c == 1 {
                            let rk_off = 4 + i * 6 + 2;
                            if rk_off + 4 <= payload.len() - 2 {
                                let v = decode_rk(u32_le(payload, rk_off)?);
                                let entry = rows.entry(r).or_insert((None, None));
                                if c == 0 {
                                    entry.0 = Some(v);
                                } else {
                                    entry.1 = Some(v);
                                }
                            }
                        }
                    }
                }
            }
            REC_FORMULA if started && payload.len() >= 14 => {
                let r = u16_le(payload, 0)?;
                let c = u16_le(payload, 2)?;
                // Bytes 6..14 are cached IEEE-754 float unless bytes 12..14 == 0xFFFF (string/bool/err).
                if r >= 3 && (c == 0 || c == 1) && u16_le(payload, 12)? != 0xFFFF {
                    let v = f64_le(payload, 6)?;
                    let entry = rows.entry(r).or_insert((None, None));
                    if c == 0 {
                        entry.0 = Some(v);
                    } else {
                        entry.1 = Some(v);
                    }
                }
            }
            _ => {}
        }
        cur = p_end;
    }

    if !started {
        bail!("EIA XLS worksheet did not begin with a BOF record");
    }

    let mut out = Vec::with_capacity(rows.len());
    for (_r, (date_opt, val_opt)) in rows {
        if let (Some(serial), Some(val)) = (date_opt, val_opt) {
            if serial > 0.0 && val.is_finite() {
                let obs_date = excel_serial_to_date(serial, is_1904)?;
                out.push(EiaXlsPoint {
                    obs_date,
                    value: val,
                });
            }
        }
    }
    Ok(out)
}
