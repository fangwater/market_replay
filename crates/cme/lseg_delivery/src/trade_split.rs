//! Normal / special trade classification of the delivered TAS `trade.parquet`
//! (standard: `docs/lseg/trade_normal_special.md`, user decision 2026-12-21).
//!
//! Only the verified venues are split: CME Group (`cme`, `cbot`, `nymex`,
//! `comex`), ICE (`ice_europe`, `ice_us`, `ice_endex`) and Eurex (`eurex`); every
//! other directory keeps all of `trade.parquet` normal. A row of `trade.parquet`
//! is a **special trade** when any of these holds (S1 is every row of
//! `special.parquet`):
//! - S2a (CME Group): `bid` and `ask` both missing and `aggressor = 0` (blocks;
//!   thin books also print on-book trades without a quote, those keep an aggressor);
//! - S2b (ICE, Eurex): `bid` and `ask` both missing (legs, off-book, opening match);
//! - S3 (CME Group): `aggressor = 0`, a present exchange time on a whole
//!   millisecond, and the RIC-day has nanosecond exchange times (auction prints;
//!   on millisecond-only days every print is on a whole millisecond and auctions
//!   cannot be told apart, so S3 does not apply there);
//! - S4 (Eurex): `aggressor = 0` (off-book prints, which carry a quote).
//!
//! Everything else is a normal trade. The split moves special rows from
//! `trade.parquet` into `special.parquet` (merged by `ts_utc_ns`, existing
//! special rows first on ties); every column value is kept unchanged. A RIC-day
//! without any normal trade has no `trade.parquet` (as the exporter writes it).
//! Footer keys are the same on every file of a class (the export check requires
//! one footer identity per kind).
use anyhow::{bail, ensure, Context, Result};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use cme_tas_replay::{MISSING_EXCH_HMS_NS, MISSING_PRICE};
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter},
    basic::{Compression, ZstdLevel},
    file::{metadata::KeyValue, properties::WriterProperties},
};
use std::{collections::HashMap, fs::File, path::Path, sync::Arc};

/// Delivery directories of CME Group venues (rule S3).
pub const CME_GROUP: [&str; 4] = ["cme", "cbot", "nymex", "comex"];
/// Delivery directory of Eurex (rule S4).
pub const EUREX: &str = "eurex";
/// Delivery directories of ICE venues (rule S2b).
pub const ICE: [&str; 3] = ["ice_europe", "ice_us", "ice_endex"];
/// Footer value naming the standard the split follows.
pub const STANDARD: &str = "docs/lseg/trade_normal_special.md (2026-12-22): S1-S4";
/// Corrected meaning of the quote columns on trade-like files. The exporter's old
/// text described `quote.parquet`, not the per-trade quote of the source row.
pub const QUOTE_SEMANTICS: &str =
    "bid/ask/bid_size/ask_size are the Bid/Ask Price and Size on the \
TAS source row of this trade (the book just before it); missing sentinels when absent";
/// Row group size of the TAS exporter (`lseg_tas_parquet --batch-rows` default).
pub const ROW_GROUP_ROWS: usize = 131_072;

const ARROW_SCHEMA_KEY: &str = "ARROW:schema";
const ADDED_KEYS: [&str; 3] = [
    "trade_class_standard",
    "trade_class",
    "moved_from_trade_rows",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SpecialRule {
    /// S2: no quote on the source row.
    NoQuote,
    /// S3: CME Group auction (no aggressor, whole-millisecond exchange time).
    CmeAuction,
    /// S4: Eurex print without aggressor (off-book).
    EurexNoAggressor,
}

impl SpecialRule {
    pub const ALL: [SpecialRule; 3] = [Self::NoQuote, Self::CmeAuction, Self::EurexNoAggressor];
    pub fn code(self) -> &'static str {
        match self {
            Self::NoQuote => "S2",
            Self::CmeAuction => "S3",
            Self::EurexNoAggressor => "S4",
        }
    }
    fn index(self) -> usize {
        self as usize
    }
}

/// Whether trades of this delivery directory are split at all.
pub fn in_scope(exchange: &str) -> bool {
    CME_GROUP.contains(&exchange) || ICE.contains(&exchange) || exchange == EUREX
}

/// Whether a RIC-day's exchange times are nanosecond precise: at least one
/// present time is not on a whole millisecond.
pub fn nanosecond_day(exch_hms_ns: impl IntoIterator<Item = u64>) -> bool {
    exch_hms_ns
        .into_iter()
        .any(|h| h != MISSING_EXCH_HMS_NS && !h.is_multiple_of(1_000_000))
}

/// The rule that makes a `trade.parquet` row special, if any. `nanosecond_day`
/// is [`nanosecond_day`] over all trade rows of the row's RIC-day.
pub fn special_rule(
    exchange: &str,
    aggressor: u8,
    bid: i64,
    ask: i64,
    exch_hms_ns: u64,
    nanosecond_day: bool,
) -> Option<SpecialRule> {
    let no_quote = bid == MISSING_PRICE && ask == MISSING_PRICE;
    if CME_GROUP.contains(&exchange) {
        if aggressor != 0 {
            return None;
        }
        if no_quote {
            return Some(SpecialRule::NoQuote);
        }
        if nanosecond_day
            && exch_hms_ns != MISSING_EXCH_HMS_NS
            && exch_hms_ns.is_multiple_of(1_000_000)
        {
            return Some(SpecialRule::CmeAuction);
        }
        return None;
    }
    if ICE.contains(&exchange) {
        return no_quote.then_some(SpecialRule::NoQuote);
    }
    if exchange == EUREX {
        if no_quote {
            return Some(SpecialRule::NoQuote);
        }
        return (aggressor == 0).then_some(SpecialRule::EurexNoAggressor);
    }
    None
}

/// Column layout of the exporter's trade / special files.
pub fn expected_fields() -> Vec<Field> {
    vec![
        Field::new("ric", DataType::Utf8, false),
        Field::new("ts_utc_ns", DataType::UInt64, false),
        Field::new("exch_hms_ns", DataType::UInt64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("volume", DataType::UInt32, false),
        Field::new("bid", DataType::Int64, false),
        Field::new("bid_size", DataType::UInt32, false),
        Field::new("ask", DataType::Int64, false),
        Field::new("ask_size", DataType::UInt32, false),
        Field::new("aggressor", DataType::UInt8, false),
    ]
}

/// One parquet file read whole (a RIC-day is small).
pub struct Loaded {
    pub batch: RecordBatch,
    /// Footer key-values without the embedded Arrow schema.
    pub kv: Vec<(String, String)>,
}

pub fn read(path: &Path) -> Result<Loaded> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path).with_context(|| format!("open {}", path.display()))?,
    )?;
    let kv: Vec<(String, String)> = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .map(|v| {
            v.iter()
                .filter(|k| k.key != ARROW_SCHEMA_KEY)
                .map(|k| (k.key.clone(), k.value.clone().unwrap_or_default()))
                .collect()
        })
        .unwrap_or_default();
    let schema = builder.schema().clone();
    let fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    ensure!(
        fields == expected_fields(),
        "unexpected schema in {}: {:?}",
        path.display(),
        schema.fields()
    );
    let batches = builder
        .build()?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("read {}", path.display()))?;
    let batch = arrow_select::concat::concat_batches(&schema, &batches)?;
    // The reader merges the footer key-values into the schema metadata; keep the
    // Arrow schema metadata alone so it is written back unchanged.
    let kv_keys: Vec<&str> = kv
        .iter()
        .map(|(k, _): &(String, String)| k.as_str())
        .collect();
    let meta: HashMap<String, String> = schema
        .metadata()
        .iter()
        .filter(|(k, _)| !kv_keys.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(expected_fields(), meta)),
        batch.columns().to_vec(),
    )?;
    Ok(Loaded { batch, kv })
}

/// Footer key-values of a file (without the embedded Arrow schema); reads the footer only.
pub fn footer_kv(path: &Path) -> Result<Vec<(String, String)>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let r = SerializedFileReader::new(
        File::open(path).with_context(|| format!("open {}", path.display()))?,
    )?;
    Ok(r.metadata()
        .file_metadata()
        .key_value_metadata()
        .map(|v| {
            v.iter()
                .filter(|k| k.key != ARROW_SCHEMA_KEY)
                .map(|k| (k.key.clone(), k.value.clone().unwrap_or_default()))
                .collect()
        })
        .unwrap_or_default())
}

fn col<'a, T: 'static>(b: &'a RecordBatch, name: &str) -> Result<&'a T> {
    b.column_by_name(name)
        .with_context(|| format!("missing column {name}"))?
        .as_any()
        .downcast_ref::<T>()
        .with_context(|| format!("column {name} has an unexpected type"))
}

fn ts(b: &RecordBatch) -> Result<&UInt64Array> {
    col::<UInt64Array>(b, "ts_utc_ns")
}

/// Rule of every row of one RIC-day's trades (None = normal).
pub fn classify(exchange: &str, b: &RecordBatch) -> Result<Vec<Option<SpecialRule>>> {
    let ns = nanosecond_day(
        col::<UInt64Array>(b, "exch_hms_ns")?
            .values()
            .iter()
            .copied(),
    );
    classify_with(exchange, b, ns)
}

/// Rule of every row, with the RIC-day's precision given.
fn classify_with(
    exchange: &str,
    b: &RecordBatch,
    nanosecond_day: bool,
) -> Result<Vec<Option<SpecialRule>>> {
    let agg = col::<UInt8Array>(b, "aggressor")?;
    let bid = col::<Int64Array>(b, "bid")?;
    let ask = col::<Int64Array>(b, "ask")?;
    let hms = col::<UInt64Array>(b, "exch_hms_ns")?;
    Ok((0..b.num_rows())
        .map(|i| {
            special_rule(
                exchange,
                agg.value(i),
                bid.value(i),
                ask.value(i),
                hms.value(i),
                nanosecond_day,
            )
        })
        .collect())
}

/// Result of splitting one RIC-day.
pub struct Split {
    pub trade: RecordBatch,
    pub special: RecordBatch,
    pub trade_kv: Vec<(String, String)>,
    pub special_kv: Vec<(String, String)>,
    pub moved: u64,
    pub by_rule: [u64; 3],
    pub moved_volume: u64,
}

fn sorted_by_ts(b: &RecordBatch) -> Result<bool> {
    let t = ts(b)?;
    Ok((1..t.len()).all(|i| t.value(i - 1) <= t.value(i)))
}

fn with_keys(mut kv: Vec<(String, String)>, added: &[(&str, String)]) -> Vec<(String, String)> {
    kv.retain(|(k, _)| !ADDED_KEYS.contains(&k.as_str()));
    kv.extend(added.iter().map(|(k, v)| (k.to_string(), v.clone())));
    kv
}

/// Split one RIC-day; None when `trade.parquet` holds no special row.
pub fn split(exchange: &str, trade: &Loaded, special: Option<&Loaded>) -> Result<Option<Split>> {
    let rules = classify(exchange, &trade.batch)?;
    let moved = rules.iter().filter(|r| r.is_some()).count();
    if moved == 0 {
        return Ok(None);
    }
    ensure!(
        sorted_by_ts(&trade.batch)?,
        "trade.parquet is not sorted by ts_utc_ns"
    );
    if let Some(s) = special {
        ensure!(
            sorted_by_ts(&s.batch)?,
            "special.parquet is not sorted by ts_utc_ns"
        );
    }
    let mut by_rule = [0u64; 3];
    let vol = col::<UInt32Array>(&trade.batch, "volume")?;
    let mut moved_volume = 0u64;
    for (i, r) in rules.iter().enumerate() {
        if let Some(r) = r {
            by_rule[r.index()] += 1;
            moved_volume += u64::from(vol.value(i));
        }
    }
    let keep = BooleanArray::from(rules.iter().map(|r| r.is_none()).collect::<Vec<_>>());
    let take = BooleanArray::from(rules.iter().map(|r| r.is_some()).collect::<Vec<_>>());
    let schema = Arc::new(fixed_schema(trade.batch.schema().metadata()));
    let normal = relabel(
        &arrow_select::filter::filter_record_batch(&trade.batch, &keep)?,
        &schema,
    )?;
    let moved_rows = relabel(
        &arrow_select::filter::filter_record_batch(&trade.batch, &take)?,
        &schema,
    )?;
    let (special_batch, special_kv) = match special {
        Some(s) => {
            let existing = relabel(&s.batch, &schema)?;
            (merge_by_ts(&existing, &moved_rows, &schema)?, s.kv.clone())
        }
        None => (
            moved_rows,
            vec![("source_kind".to_string(), "lseg_special".to_string())],
        ),
    };
    Ok(Some(Split {
        trade: normal,
        special: special_batch,
        trade_kv: with_keys(
            trade.kv.clone(),
            &[
                ("trade_class_standard", STANDARD.into()),
                ("trade_class", "normal".into()),
            ],
        ),
        special_kv: with_keys(
            special_kv,
            &[
                ("trade_class_standard", STANDARD.into()),
                ("trade_class", "special".into()),
            ],
        ),
        moved: moved as u64,
        by_rule,
        moved_volume,
    }))
}

/// Schema of the exporter with the corrected `quote_semantics`.
fn fixed_schema(meta: &HashMap<String, String>) -> Schema {
    let mut meta = meta.clone();
    meta.insert("quote_semantics".into(), QUOTE_SEMANTICS.into());
    Schema::new_with_metadata(expected_fields(), meta)
}

fn relabel(b: &RecordBatch, schema: &Arc<Schema>) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(schema.clone(), b.columns().to_vec())?)
}

/// Stable merge of two ts-sorted batches; `a` first on equal ts.
fn merge_by_ts(a: &RecordBatch, b: &RecordBatch, schema: &Arc<Schema>) -> Result<RecordBatch> {
    let (ta, tb) = (ts(a)?, ts(b)?);
    let (mut i, mut j) = (0usize, 0usize);
    let mut order: Vec<(bool, u32)> = Vec::with_capacity(a.num_rows() + b.num_rows());
    while i < ta.len() || j < tb.len() {
        if j == tb.len() || (i < ta.len() && ta.value(i) <= tb.value(j)) {
            order.push((false, i as u32));
            i += 1;
        } else {
            order.push((true, j as u32));
            j += 1;
        }
    }
    let both = arrow_select::concat::concat_batches(schema, [a, b])?;
    let offset = a.num_rows() as u32;
    let idx = UInt32Array::from(
        order
            .iter()
            .map(|&(from_b, k)| if from_b { offset + k } else { k })
            .collect::<Vec<_>>(),
    );
    let cols = both
        .columns()
        .iter()
        .map(|c| arrow_select::take::take(c.as_ref(), &idx, None))
        .collect::<std::result::Result<Vec<ArrayRef>, _>>()?;
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

/// Write with the exporter's settings (ZSTD 3, 131072-row groups).
pub fn write(path: &Path, batch: &RecordBatch, kv: &[(String, String)]) -> Result<()> {
    let file = File::options()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| format!("create {}", path.display()))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_max_row_group_size(ROW_GROUP_ROWS)
        .set_key_value_metadata(Some(
            kv.iter()
                .map(|(k, v)| KeyValue::new(k.clone(), Some(v.clone())))
                .collect(),
        ))
        .build();
    let mut w = ArrowWriter::try_new(file.try_clone()?, batch.schema(), Some(props))?;
    w.write(batch)?;
    w.close()?;
    file.sync_all()?;
    Ok(())
}

/// Read back a written file and require identical columns and footer keys.
pub fn verify(path: &Path, batch: &RecordBatch, kv: &[(String, String)]) -> Result<()> {
    let got = read(path)?;
    ensure!(
        got.batch.num_rows() == batch.num_rows(),
        "{}: {} rows read back, {} written",
        path.display(),
        got.batch.num_rows(),
        batch.num_rows()
    );
    for (i, f) in batch.schema().fields().iter().enumerate() {
        if got.batch.column(i).to_data() != batch.column(i).to_data() {
            bail!(
                "{}: column {} differs on read-back",
                path.display(),
                f.name()
            );
        }
    }
    ensure!(
        got.batch.schema().metadata() == batch.schema().metadata(),
        "{}: schema metadata differs on read-back",
        path.display()
    );
    ensure!(
        got.kv == kv,
        "{}: footer key-values differ on read-back",
        path.display()
    );
    Ok(())
}

/// Independent conservation check of a split against its inputs: every input row
/// appears exactly once in the outputs with all values unchanged, normal rows keep
/// their order, and each output row has the class of its file.
pub fn check_conservation(
    exchange: &str,
    trade_in: &RecordBatch,
    special_in: Option<&RecordBatch>,
    split: &Split,
) -> Result<()> {
    let rows_in = trade_in.num_rows() + special_in.map_or(0, |s| s.num_rows());
    let rows_out = split.trade.num_rows() + split.special.num_rows();
    ensure!(
        rows_in == rows_out,
        "row count {rows_in} in, {rows_out} out"
    );
    let ns = nanosecond_day(
        col::<UInt64Array>(trade_in, "exch_hms_ns")?
            .values()
            .iter()
            .copied(),
    );
    ensure!(
        classify_with(exchange, &split.trade, ns)?
            .iter()
            .all(|r| r.is_none()),
        "trade.parquet output still holds a special row"
    );
    let rules = classify_with(exchange, trade_in, ns)?;
    let key = |b: &RecordBatch, i: usize| -> Result<Vec<String>> {
        b.columns()
            .iter()
            .map(|c| arrow_value(c.as_ref(), i))
            .collect()
    };
    // Normal rows: same order, same values.
    let mut j = 0usize;
    for (i, r) in rules.iter().enumerate() {
        if r.is_none() {
            ensure!(
                key(trade_in, i)? == key(&split.trade, j)?,
                "normal row {i} changed"
            );
            j += 1;
        }
    }
    // Special rows: multiset equality of (existing special + moved) and output.
    let mut want: HashMap<Vec<String>, i64> = HashMap::new();
    for (i, r) in rules.iter().enumerate() {
        if r.is_some() {
            *want.entry(key(trade_in, i)?).or_default() += 1;
        }
    }
    if let Some(s) = special_in {
        for i in 0..s.num_rows() {
            *want.entry(key(s, i)?).or_default() += 1;
        }
    }
    for i in 0..split.special.num_rows() {
        *want.entry(key(&split.special, i)?).or_default() -= 1;
    }
    ensure!(
        want.values().all(|&n| n == 0),
        "special rows are not the moved rows plus the existing special rows"
    );
    ensure!(
        sorted_by_ts(&split.special)?,
        "special output not sorted by ts_utc_ns"
    );
    Ok(())
}

fn arrow_value(c: &dyn Array, i: usize) -> Result<String> {
    use arrow_array::StringArray;
    let any = c.as_any();
    if let Some(a) = any.downcast_ref::<StringArray>() {
        return Ok(a.value(i).to_string());
    }
    if let Some(a) = any.downcast_ref::<UInt64Array>() {
        return Ok(a.value(i).to_string());
    }
    if let Some(a) = any.downcast_ref::<Int64Array>() {
        return Ok(a.value(i).to_string());
    }
    if let Some(a) = any.downcast_ref::<UInt32Array>() {
        return Ok(a.value(i).to_string());
    }
    if let Some(a) = any.downcast_ref::<UInt8Array>() {
        return Ok(a.value(i).to_string());
    }
    bail!("unsupported column type {:?}", c.data_type())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;

    const M: i64 = MISSING_PRICE;

    #[test]
    fn rules_by_exchange() {
        let ns = true;
        // Out of scope: never special, whatever the row looks like.
        for ex in ["hkex_futures", "sgx", "ine", "indices", "review", "cfe"] {
            assert_eq!(special_rule(ex, 0, M, M, 3_000_000, ns), None, "{ex}");
        }
        // CME Group S2a: no quote and no aggressor; a quoteless on-book print
        // with an aggressor (thin book) stays normal.
        assert_eq!(
            special_rule("nymex", 0, M, M, 5, ns),
            Some(SpecialRule::NoQuote)
        );
        assert_eq!(special_rule("nymex", 1, M, M, 5, ns), None);
        // CME Group S3 only on nanosecond days, aggressor 0, whole milliseconds.
        assert_eq!(
            special_rule("cbot", 0, 1, 2, 3_000_000, ns),
            Some(SpecialRule::CmeAuction)
        );
        assert_eq!(special_rule("cbot", 0, 1, 2, 3_000_000, false), None);
        assert_eq!(special_rule("cbot", 1, 1, 2, 3_000_000, ns), None);
        assert_eq!(special_rule("cbot", 0, 1, 2, 3_000_001, ns), None);
        assert_eq!(special_rule("cbot", 0, 1, 2, MISSING_EXCH_HMS_NS, ns), None);
        // ICE S2b: any print without a quote, with or without aggressor; no S3.
        assert_eq!(
            special_rule("ice_us", 2, M, M, 1, ns),
            Some(SpecialRule::NoQuote)
        );
        assert_eq!(
            special_rule("ice_endex", 0, M, M, 1, ns),
            Some(SpecialRule::NoQuote)
        );
        assert_eq!(special_rule("ice_europe", 1, 5, M, 1, ns), None);
        assert_eq!(special_rule("ice_europe", 0, 1, 2, 3_000_000, ns), None);
        // Eurex: S2b, then S4.
        assert_eq!(
            special_rule("eurex", 1, M, M, 7, ns),
            Some(SpecialRule::NoQuote)
        );
        assert_eq!(
            special_rule("eurex", 0, 1, 2, 7, ns),
            Some(SpecialRule::EurexNoAggressor)
        );
        assert_eq!(special_rule("eurex", 2, 1, 2, 7, ns), None);
        // Precision of a RIC-day.
        assert!(nanosecond_day([3_000_000, 7, MISSING_EXCH_HMS_NS]));
        assert!(!nanosecond_day([3_000_000, 4_000_000, MISSING_EXCH_HMS_NS]));
        assert!(!nanosecond_day([]));
    }

    #[test]
    fn millisecond_day_keeps_no_aggressor_prints_normal() {
        // Every time on a whole millisecond: nothing is S3, the block is still S2a.
        let trade = Loaded {
            batch: batch(&[
                (10, 11_000_000, 100, 99, 100, 1),
                (20, 20_000_000, 100, 99, 101, 0),
                (30, 31_000_000, 100, M, M, 0),
            ]),
            kv: vec![],
        };
        let s = split("cbot", &trade, None).unwrap().unwrap();
        assert_eq!((s.trade.num_rows(), s.special.num_rows()), (2, 1));
        assert_eq!(s.by_rule, [1, 0, 0]);
        check_conservation("cbot", &trade.batch, None, &s).unwrap();
        // Out of scope: nothing to split.
        assert!(split("ine", &trade, None).unwrap().is_none());
    }

    fn batch(rows: &[(u64, u64, i64, i64, i64, u8)]) -> RecordBatch {
        // (ts, hms, price, bid, ask, aggressor)
        let n = rows.len();
        let schema = Arc::new(fixed_schema(&HashMap::new()));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["CLZ6"; n])),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(UInt32Array::from(vec![1u32; n])),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
                Arc::new(UInt32Array::from(vec![1u32; n])),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.4))),
                Arc::new(UInt32Array::from(vec![1u32; n])),
                Arc::new(UInt8Array::from_iter_values(rows.iter().map(|r| r.5))),
            ],
        )
        .unwrap()
    }

    #[test]
    fn split_moves_rows_and_merges() {
        let trade = Loaded {
            batch: batch(&[
                (10, 11, 100, 99, 100, 1),         // normal
                (20, 20_000_000, 100, 99, 101, 0), // S3 auction
                (30, 31, 100, M, M, 0),            // S2 block
                (40, 41, 100, 99, 100, 0),         // normal, no direction
            ]),
            kv: vec![("source_kind".into(), "lseg_trade".into())],
        };
        let special = Loaded {
            batch: batch(&[(20, 21, M, M, M, 0), (35, 36, M, M, M, 0)]),
            kv: vec![("source_kind".into(), "lseg_special".into())],
        };
        let s = split("nymex", &trade, Some(&special)).unwrap().unwrap();
        assert_eq!(s.trade.num_rows(), 2);
        assert_eq!(s.special.num_rows(), 4);
        assert_eq!(s.by_rule, [1, 1, 0]);
        // Existing special row first on the equal ts 20.
        let t = ts(&s.special).unwrap();
        assert_eq!(t.values().to_vec(), vec![20, 20, 30, 35]);
        assert_eq!(
            col::<UInt64Array>(&s.special, "exch_hms_ns")
                .unwrap()
                .value(0),
            21
        );
        check_conservation("nymex", &trade.batch, Some(&special.batch), &s).unwrap();
        assert!(s
            .trade_kv
            .contains(&("trade_class".into(), "normal".into())));
        assert!(s
            .special_kv
            .contains(&("trade_class".into(), "special".into())));
        assert_eq!(
            s.trade.schema().metadata().get("quote_semantics").unwrap(),
            QUOTE_SEMANTICS
        );
        // No special row: nothing to do.
        let plain = Loaded {
            batch: batch(&[(10, 11, 100, 99, 100, 1)]),
            kv: vec![],
        };
        assert!(split("nymex", &plain, None).unwrap().is_none());
        // Same rows on ICE: the ms-aligned print stays normal.
        let s = split("ice_europe", &trade, None).unwrap().unwrap();
        assert_eq!((s.trade.num_rows(), s.special.num_rows()), (3, 1));
        assert!(s
            .special_kv
            .contains(&("source_kind".into(), "lseg_special".into())));
    }

    #[test]
    fn write_and_verify_round_trip() {
        let dir = std::env::temp_dir().join(format!("trade_split_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let b = batch(&[(10, 11, 100, 99, 100, 1)]);
        let kv = vec![("a".to_string(), "b".to_string())];
        let p = dir.join("t.parquet");
        write(&p, &b, &kv).unwrap();
        verify(&p, &b, &kv).unwrap();
        assert!(write(&p, &b, &kv).is_err(), "never overwrites");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
