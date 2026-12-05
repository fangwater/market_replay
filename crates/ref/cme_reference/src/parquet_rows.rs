use anyhow::{bail, Context, Result};
use arrow_array::{
    Array, Float64Array, Int16Array, Int32Array, LargeStringArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, SecondsFormat};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::statistics::Statistics;
use serde_json::{Map, Value};
use std::fs::File;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

pub(crate) type Record = Map<String, Value>;

#[derive(Clone)]
pub(crate) struct Row {
    batch: Arc<RecordBatch>,
    index: usize,
}

impl Row {
    fn cell(&self, name: &str) -> Option<&dyn Array> {
        let array = self.batch.column_by_name(name)?;
        (!array.is_null(self.index)).then_some(array.as_ref())
    }

    pub(crate) fn text(&self, name: &str) -> Option<&str> {
        let array = self.cell(name)?.as_any();
        if let Some(strings) = array.downcast_ref::<LargeStringArray>() {
            Some(strings.value(self.index))
        } else {
            Some(array.downcast_ref::<StringArray>()?.value(self.index))
        }
    }

    pub(crate) fn time(&self, name: &str) -> Option<i64> {
        let array = self.cell(name)?.as_any();
        if let Some(timestamps) = array.downcast_ref::<TimestampNanosecondArray>() {
            Some(timestamps.value(self.index).div_euclid(1000))
        } else if let Some(timestamps) = array.downcast_ref::<TimestampMicrosecondArray>() {
            Some(timestamps.value(self.index))
        } else if let Some(timestamps) = array.downcast_ref::<TimestampMillisecondArray>() {
            timestamps.value(self.index).checked_mul(1000)
        } else {
            array
                .downcast_ref::<TimestampSecondArray>()?
                .value(self.index)
                .checked_mul(1_000_000)
        }
    }

    pub(crate) fn instrument_id(&self) -> Option<u32> {
        let array = self
            .cell("instrument_id")?
            .as_any()
            .downcast_ref::<UInt32Array>()?;
        Some(array.value(self.index))
    }

    pub(crate) fn number(&self, name: &str) -> Option<f64> {
        let array = self.cell(name)?.as_any().downcast_ref::<Float64Array>()?;
        Some(array.value(self.index))
    }

    pub(crate) fn fields(&self, names: &[&str]) -> Record {
        names
            .iter()
            .map(|&name| (name.to_owned(), self.json(name)))
            .collect()
    }

    pub(crate) fn json(&self, name: &str) -> Value {
        let Some(cell) = self.cell(name) else {
            return Value::Null;
        };
        macro_rules! number {
            ($ty:ty) => {
                self.cell(name)
                    .and_then(|cell| cell.as_any().downcast_ref::<$ty>())
                    .map(|a| Value::from(a.value(self.index)))
                    .unwrap_or(Value::Null)
            };
        }
        match cell.data_type() {
            DataType::Timestamp(..) => timestamp(self.time(name)),
            DataType::Utf8 | DataType::LargeUtf8 => Value::from(self.text(name)),
            DataType::Float64 => number!(Float64Array),
            DataType::UInt8 => number!(UInt8Array),
            DataType::UInt16 => number!(UInt16Array),
            DataType::UInt32 => number!(UInt32Array),
            DataType::UInt64 => number!(UInt64Array),
            DataType::Int16 => number!(Int16Array),
            DataType::Int32 => number!(Int32Array),
            _ => Value::Null,
        }
    }
}

pub(crate) fn timestamp(micros: Option<i64>) -> Value {
    let Some(dt) = micros.and_then(DateTime::from_timestamp_micros) else {
        return Value::Null;
    };
    let precision = if dt.timestamp_subsec_micros() == 0 {
        SecondsFormat::Secs
    } else {
        SecondsFormat::Micros
    };
    Value::String(dt.to_rfc3339_opts(precision, true))
}

pub(crate) fn visit_rows(
    path: &Path,
    time_range: Range<i64>,
    columns: &[&str],
    mut visit: impl FnMut(Row),
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.parquet_schema();
    let column_index = |name: &str| {
        schema
            .columns()
            .iter()
            .position(|col| col.name() == name)
            .with_context(|| format!("missing {name} column in {}", path.display()))
    };
    let time_column = column_index("ts_recv")?;
    let DataType::Timestamp(unit, _) = builder.schema().field_with_name("ts_recv")?.data_type()
    else {
        bail!("ts_recv is not a timestamp in {}", path.display());
    };
    let row_groups = builder
        .metadata()
        .row_groups()
        .iter()
        .enumerate()
        .filter_map(|(group, metadata)| {
            let Some(Statistics::Int64(stats)) = metadata.column(time_column).statistics() else {
                return Some(group);
            };
            let to_micros = |raw: i64| match unit {
                TimeUnit::Nanosecond => raw.div_euclid(1000),
                TimeUnit::Microsecond => raw,
                TimeUnit::Millisecond => raw.saturating_mul(1000),
                TimeUnit::Second => raw.saturating_mul(1_000_000),
            };
            let intersects = stats
                .max_opt()
                .is_none_or(|&max| to_micros(max) >= time_range.start)
                && stats
                    .min_opt()
                    .is_none_or(|&min| to_micros(min) < time_range.end);
            intersects.then_some(group)
        })
        .collect();
    let indices = columns
        .iter()
        .map(|column| column_index(column))
        .collect::<Result<Vec<_>>>()?;
    let projection = parquet::arrow::ProjectionMask::leaves(schema, indices);
    let reader = builder
        .with_row_groups(row_groups)
        .with_projection(projection)
        .build()?;
    for batch in reader {
        let batch = Arc::new(batch?);
        for index in 0..batch.num_rows() {
            let row = Row {
                batch: batch.clone(),
                index,
            };
            if row.time("ts_recv").is_some_and(|t| time_range.contains(&t)) {
                visit(row);
            }
        }
    }
    Ok(())
}
