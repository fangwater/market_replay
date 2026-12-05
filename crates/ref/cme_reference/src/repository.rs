use crate::parquet_rows::{timestamp, visit_rows, Record, Row};
use anyhow::{Context, Result};
use chrono::NaiveDate;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};

const DEFINITION_COLUMNS: &[&str] = &[
    "ts_recv",
    "ts_event",
    "raw_symbol",
    "asset",
    "instrument_id",
    "security_update_action",
    "min_price_increment",
    "display_factor",
    "expiration",
    "activation",
    "high_limit_price",
    "low_limit_price",
    "max_price_variation",
    "unit_of_measure_qty",
    "min_price_increment_amount",
    "price_ratio",
    "raw_instrument_id",
    "market_depth_implied",
    "market_depth",
    "market_segment_id",
    "max_trade_vol",
    "min_lot_size",
    "min_lot_size_block",
    "min_lot_size_round_lot",
    "min_trade_vol",
    "contract_multiplier",
    "original_contract_size",
    "appl_id",
    "maturity_year",
    "channel_id",
    "currency",
    "settl_currency",
    "group",
    "exchange",
    "cfi",
    "security_type",
    "unit_of_measure",
    "match_algorithm",
    "main_fraction",
    "price_display_format",
    "sub_fraction",
    "maturity_month",
    "maturity_day",
    "maturity_week",
    "user_defined_instrument",
];
const STATUS_COLUMNS: &[&str] = &[
    "ts_recv",
    "ts_event",
    "product",
    "symbol",
    "instrument_id",
    "action",
    "action_name",
    "reason",
    "reason_name",
    "trading_event",
    "trading_event_name",
    "is_trading",
    "is_quoting",
    "is_short_sell_restricted",
    "source",
];
const DEFINITION_KEY_COLUMNS: &[&str] = &[
    "ts_recv",
    "ts_event",
    "raw_symbol",
    "asset",
    "instrument_id",
    "security_update_action",
    "activation",
    "expiration",
    "min_price_increment",
];
const HISTORY_FIELDS: &[&str] = &[
    "instrument_id",
    "security_update_action",
    "min_price_increment",
    "unit_of_measure_qty",
    "min_price_increment_amount",
    "activation",
    "expiration",
    "market_depth",
    "max_trade_vol",
    "min_trade_vol",
    "match_algorithm",
];
const PRODUCTS: &[(&str, &str, &str, &str)] = &[
    ("ES", "E-mini S&P 500", "CME", "股指"),
    ("NQ", "E-mini Nasdaq-100", "CME", "股指"),
    ("RTY", "E-mini Russell 2000", "CME", "股指"),
    ("YM", "E-mini Dow", "CBOT", "股指"),
    ("GC", "Gold", "COMEX", "商品"),
    ("CL", "WTI Crude Oil", "NYMEX", "商品"),
];

#[derive(Debug)]
pub(crate) struct InvalidQuery(String);

impl fmt::Display for InvalidQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for InvalidQuery {}

fn invalid(message: impl Into<String>) -> anyhow::Error {
    InvalidQuery(message.into()).into()
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Params {
    as_of: Option<String>,
    product: Option<String>,
    search: Option<String>,
    active_only: Option<String>,
    page: Option<String>,
    page_size: Option<String>,
    date: Option<String>,
    symbol: Option<String>,
}

#[derive(Clone)]
pub(crate) struct Repository {
    definitions: PathBuf,
    status: PathBuf,
}

struct Day {
    date: NaiveDate,
    window: Range<i64>,
}

impl Day {
    fn new(date: NaiveDate) -> Result<Self> {
        let start = date
            .and_hms_opt(0, 0, 0)
            .context("invalid UTC day")?
            .and_utc()
            .timestamp_micros();
        Ok(Self {
            date,
            window: start..start + 86_400_000_000,
        })
    }

    fn active(&self, row: &Row) -> bool {
        row.time("activation")
            .is_some_and(|time| time < self.window.end)
            && row
                .time("expiration")
                .is_some_and(|time| time >= self.window.start)
    }
}

struct Page {
    number: usize,
    size: usize,
}

impl Page {
    fn new(params: &Params, size: usize, max_size: usize) -> Result<Self> {
        fn integer(value: Option<&str>, default: usize, limit: usize) -> Result<usize> {
            let Some(value) = value.filter(|value| !value.is_empty()) else {
                return Ok(default);
            };
            let number = value
                .trim()
                .parse::<i64>()
                .map_err(|_| invalid("分页参数必须是整数"))?;
            if !(1..=limit as i64).contains(&number) {
                return Err(invalid(format!("分页参数必须在 1 到 {limit} 之间")));
            }
            Ok(number as usize)
        }
        Ok(Self {
            number: integer(params.page.as_deref(), 1, 100_000)?,
            size: integer(params.page_size.as_deref(), size, max_size)?,
        })
    }

    fn records(&self, rows: Vec<Row>) -> impl Iterator<Item = Row> {
        rows.into_iter()
            .skip((self.number - 1) * self.size)
            .take(self.size)
    }

    fn pages(&self, total: usize) -> usize {
        total.div_ceil(self.size).max(1)
    }
}

fn normalized(value: Option<&str>) -> String {
    value.unwrap_or_default().trim().to_uppercase()
}

fn product(value: Option<&str>, required: bool) -> Result<Option<String>> {
    let code = normalized(value);
    if code.is_empty() && !required {
        return Ok(None);
    }
    if PRODUCTS.iter().any(|item| item.0 == code) {
        Ok(Some(code))
    } else {
        Err(invalid("品种仅支持 ES、NQ、RTY、YM、GC、CL"))
    }
}

fn product_info(code: Option<&str>) -> Value {
    PRODUCTS.iter().find(|item| Some(item.0) == code).map_or(
        Value::Null,
        |&(_, name, exchange, kind)| json!({"name": name, "exchange": exchange, "kind": kind}),
    )
}

fn date_param(value: Option<&str>, default: impl FnOnce() -> Result<NaiveDate>) -> Result<Day> {
    let date = match value.filter(|value| !value.is_empty()) {
        Some(value) if value.len() == 10 => NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .map_err(|_| invalid("日期必须使用 YYYY-MM-DD 格式"))?,
        Some(_) => return Err(invalid("日期必须使用 YYYY-MM-DD 格式")),
        None => default()?,
    };
    Day::new(date)
}

fn summary(path: &Path) -> Result<Value> {
    let path = path.with_file_name("summary.json");
    let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
    serde_json::from_reader(std::io::BufReader::new(file))
        .with_context(|| format!("parse {}", path.display()))
}

fn summary_date(end: &Value) -> Result<NaiveDate> {
    let day = end
        .as_str()
        .and_then(|value| value.get(..10))
        .context("missing ts_recv_max in summary")?;
    NaiveDate::parse_from_str(day, "%Y-%m-%d").context("invalid ts_recv_max in summary")
}

fn status_date(summary: &Value, product: &str) -> Result<NaiveDate> {
    let source = if matches!(product, "GC" | "CL") {
        "commodity"
    } else {
        "equity"
    };
    summary_date(&summary["coverage"][source]["ts_recv_max"])?
        .pred_opt()
        .context("no preceding UTC day")
}

fn definition_key(row: &Row) -> (Option<i64>, Option<i64>, Option<u32>) {
    (
        row.time("ts_recv"),
        row.time("ts_event"),
        row.instrument_id(),
    )
}

fn expiration_key(row: &Row) -> i64 {
    row.time("expiration").unwrap_or(i64::MAX)
}

fn definition_record(row: &Row) -> Record {
    let mut record = row.fields(DEFINITION_COLUMNS);
    let tick_value = row
        .number("min_price_increment")
        .zip(row.number("unit_of_measure_qty"))
        .map(|(tick, size)| tick * size);
    record.insert("tick_value".into(), json!(tick_value));
    record.insert("product_info".into(), product_info(row.text("asset")));
    let match_algorithm = match row.text("match_algorithm") {
        Some("F") => Some("FIFO"),
        other => other,
    };
    record.insert("match_algorithm_label".into(), json!(match_algorithm));
    record
}

fn status_record(row: &Row) -> Record {
    let mut record = row.fields(STATUS_COLUMNS);
    for (name, label, lookup) in [
        (
            "action_name",
            "action_label",
            action_label as fn(&str) -> &str,
        ),
        ("reason_name", "reason_label", reason_label),
        (
            "trading_event_name",
            "trading_event_label",
            trading_event_label,
        ),
    ] {
        record.insert(label.into(), json!(row.text(name).map(lookup)));
    }
    let midnight = row
        .time("ts_recv")
        .is_some_and(|time| time.rem_euclid(86_400_000_000) == 0);
    record.insert("is_midnight_snapshot".into(), json!(midnight));
    record
}

impl Repository {
    pub(crate) fn new(parsed: &Path) -> Self {
        Self {
            definitions: parsed
                .join("core_six_definition_2020_present/definition_outrights.parquet"),
            status: parsed.join("core_six_status_2020_present/status_outrights.parquet"),
        }
    }

    pub(crate) fn health(&self) -> Result<Value> {
        for path in [&self.definitions, &self.status] {
            File::open(path).with_context(|| format!("open {}", path.display()))?;
            let summary = path.with_file_name("summary.json");
            File::open(&summary).with_context(|| format!("open {}", summary.display()))?;
        }
        Ok(json!({"status": "ok"}))
    }

    pub(crate) fn summary(&self) -> Result<Value> {
        self.health()?;
        let definition = summary(&self.definitions)?;
        let status = summary(&self.status)?;
        let products = PRODUCTS.iter().map(|&(code, name, exchange, kind)| {
            json!({"code": code, "name": name, "exchange": exchange, "kind": kind})
        }).collect::<Vec<_>>();
        Ok(json!({
            "dataset": "GLBX.MDP3",
            "products": products,
            "definition": {
                "rows": definition["outrights"]["rows"],
                "uniqueSymbols": definition["outrights"]["unique_raw_symbols"],
                "start": definition["ts_recv_min"], "end": definition["ts_recv_max"],
                "latestDate": summary_date(&definition["ts_recv_max"])?.to_string(),
            },
            "status": {
                "rows": status["rows"], "rowsByProduct": status["rows_by_product"],
                "coverage": status["coverage"], "latestCompleteDates": {
                    "equity": status_date(&status, "ES")?.to_string(),
                    "commodity": status_date(&status, "GC")?.to_string(),
                },
            },
        }))
    }

    fn definition_day(&self, params: &Params) -> Result<Day> {
        date_param(params.as_of.as_deref(), || {
            summary_date(&summary(&self.definitions)?["ts_recv_max"])
        })
    }

    fn effective(&self, day: &Day, columns: &[&str]) -> Result<HashMap<String, Row>> {
        let mut rows: HashMap<String, Row> = HashMap::new();
        visit_rows(
            &self.definitions,
            i64::MIN..day.window.end,
            columns,
            |row| {
                let Some(symbol) = row.text("raw_symbol") else {
                    return;
                };
                if rows
                    .get(symbol)
                    .is_none_or(|previous| definition_key(previous) < definition_key(&row))
                {
                    rows.insert(symbol.to_owned(), row);
                }
            },
        )?;
        rows.retain(|_, row| {
            row.text("security_update_action")
                .is_some_and(|action| action != "D")
        });
        Ok(rows)
    }

    pub(crate) fn definitions(&self, params: &Params) -> Result<Value> {
        let day = self.definition_day(params)?;
        let product = product(params.product.as_deref(), false)?;
        let search = normalized(params.search.as_deref());
        let active = params.active_only.as_deref().is_none_or(|flag| {
            matches!(
                flag.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        });
        let page = Page::new(params, 50, 200)?;
        let mut rows: Vec<_> = self
            .effective(&day, DEFINITION_COLUMNS)?
            .into_values()
            .filter(|row| {
                product
                    .as_deref()
                    .is_none_or(|code| row.text("asset") == Some(code))
                    && (!active || day.active(row))
                    && (search.is_empty()
                        || row
                            .text("raw_symbol")
                            .is_some_and(|symbol| symbol.to_uppercase().contains(&search)))
            })
            .collect();
        rows.sort_by(|a, b| {
            expiration_key(a)
                .cmp(&expiration_key(b))
                .then_with(|| a.text("raw_symbol").cmp(&b.text("raw_symbol")))
        });
        let total = rows.len();
        let records: Vec<_> = page
            .records(rows)
            .map(|row| definition_record(&row))
            .collect();
        Ok(
            json!({"asOf": day.date.to_string(), "product": product, "activeOnly": active,
            "page": page.number, "pageSize": page.size, "total": total, "pages": page.pages(total), "records": records}),
        )
    }

    pub(crate) fn overview(&self, params: &Params) -> Result<Value> {
        let day = self.definition_day(params)?;
        let rows = self.effective(&day, DEFINITION_KEY_COLUMNS)?;
        let mut products = Vec::new();
        let mut total = 0;
        for &(code, ..) in PRODUCTS {
            let active: Vec<_> = rows
                .values()
                .filter(|row| row.text("asset") == Some(code) && day.active(row))
                .collect();
            if active.is_empty() {
                continue;
            }
            total += active.len();
            let expiration = active.iter().filter_map(|r| r.time("expiration")).min();
            let latest = active.iter().filter_map(|r| r.time("ts_recv")).max();
            let ticks: HashSet<_> = active
                .iter()
                .filter_map(|r| r.number("min_price_increment").map(f64::to_bits))
                .collect();
            products.push(json!({"asset": code, "active_contracts": active.len(),
                "nearest_expiration": timestamp(expiration), "last_definition": timestamp(latest),
                "tick_variants": ticks.len(), "product_info": product_info(Some(code))}));
        }
        Ok(json!({"asOf": day.date.to_string(), "activeContracts": total, "products": products}))
    }

    pub(crate) fn history(&self, symbol: &str, params: &Params) -> Result<Value> {
        let symbol = normalized(Some(symbol));
        if symbol.is_empty() || symbol.chars().count() > 32 {
            return Err(invalid("合约代码无效"));
        }
        let day = self.definition_day(params)?;
        let mut rows = Vec::new();
        visit_rows(
            &self.definitions,
            i64::MIN..day.window.end,
            DEFINITION_COLUMNS,
            |row| {
                if row.text("raw_symbol") == Some(symbol.as_str()) {
                    rows.push(row);
                }
            },
        )?;
        rows.sort_by_key(definition_key);
        let last = rows
            .last()
            .context(InvalidQuery("未找到该合约的定义记录".into()))?;
        let mut previous = None;
        let mut changes: Vec<Record> = Vec::new();
        for row in &rows {
            let fields = row.fields(HISTORY_FIELDS);
            if previous.as_ref() == Some(&fields) {
                if let Some(record) = changes.last_mut() {
                    record.insert("last_observed".into(), row.json("ts_recv"));
                }
            } else {
                changes.push(definition_record(row));
                previous = Some(fields);
            }
        }
        let start = changes.len().saturating_sub(50);
        Ok(
            json!({"symbol": symbol, "asOf": day.date.to_string(), "observations": rows.len(),
            "changes": &changes[start..], "record": definition_record(last)}),
        )
    }

    fn status_day(&self, params: &Params) -> Result<(String, Day)> {
        let code = product(params.product.as_deref(), true)?.context("required product missing")?;
        let day = date_param(params.date.as_deref(), || {
            status_date(&summary(&self.status)?, &code)
        })?;
        Ok((code, day))
    }

    pub(crate) fn status_symbols(&self, params: &Params) -> Result<Value> {
        let (product, day) = self.status_day(params)?;
        let mut events: HashMap<String, (usize, Option<i64>, Option<i64>)> = HashMap::new();
        visit_rows(
            &self.status,
            day.window.clone(),
            &["ts_recv", "product", "symbol"],
            |row| {
                if row.text("product") != Some(&product) {
                    return;
                }
                let Some(symbol) = row.text("symbol") else {
                    return;
                };
                let time = row.time("ts_recv");
                let counts = events.entry(symbol.into()).or_insert((0, time, time));
                counts.0 += 1;
                counts.1 = counts.1.min(time);
                counts.2 = counts.2.max(time);
            },
        )?;
        let definitions = self.effective(&day, DEFINITION_KEY_COLUMNS)?;
        let mut records: Vec<_> = events.into_iter().filter_map(|(symbol, (count, first, last))| {
            let row = definitions.get(&symbol).filter(|row| day.active(row))?;
            let record = json!({"symbol": symbol, "events": count, "first_event": timestamp(first),
                "last_event": timestamp(last), "expiration": row.json("expiration"), "activation": row.json("activation")});
            Some((expiration_key(row), symbol, record))
        }).collect();
        records.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let records: Vec<_> = records.into_iter().map(|(_, _, record)| record).collect();
        Ok(
            json!({"date": day.date.to_string(), "product": product, "total": records.len(), "records": records}),
        )
    }

    pub(crate) fn status(&self, params: &Params) -> Result<Value> {
        let (product, day) = self.status_day(params)?;
        let symbol = normalized(params.symbol.as_deref());
        if symbol.chars().count() > 32 {
            return Err(invalid("合约代码无效"));
        }
        let page = Page::new(params, 250, 1000)?;
        let mut rows = Vec::new();
        visit_rows(&self.status, day.window.clone(), STATUS_COLUMNS, |row| {
            if row.text("product") == Some(&product)
                && (symbol.is_empty() || row.text("symbol") == Some(&symbol))
            {
                rows.push(row);
            }
        })?;
        rows.sort_by_key(|row| {
            (
                row.time("ts_recv"),
                row.time("ts_event").unwrap_or(i64::MAX),
                row.instrument_id().unwrap_or(u32::MAX),
            )
        });
        let total = rows.len();
        let symbols: HashSet<_> = rows.iter().filter_map(|row| row.text("symbol")).collect();
        let trading = rows
            .iter()
            .filter(|row| row.text("is_trading") == Some("Y"))
            .count();
        let exceptional = rows
            .iter()
            .filter(|row| match row.text("action_name") {
                Some("HALT" | "PAUSE" | "SUSPEND") => true,
                Some("NOT_AVAILABLE_FOR_TRADING") => row
                    .text("reason_name")
                    .is_some_and(|name| name != "SCHEDULED"),
                _ => false,
            })
            .count();
        let summary = json!({"events": total, "symbols": symbols.len(),
            "first_event": timestamp(rows.first().and_then(|r| r.time("ts_recv"))),
            "last_event": timestamp(rows.last().and_then(|r| r.time("ts_recv"))),
            "trading_events": trading, "exceptional_events": exceptional});
        let records: Vec<_> = page.records(rows).map(|row| status_record(&row)).collect();
        Ok(json!({"date": day.date.to_string(), "product": product,
            "symbol": (!symbol.is_empty()).then_some(symbol), "page": page.number, "pageSize": page.size,
            "total": total, "pages": page.pages(total), "summary": summary, "records": records}))
    }
}

fn action_label(value: &str) -> &str {
    match value {
        "NONE" => "状态继承",
        "PRE_OPEN" => "开盘前",
        "PRE_CROSS" => "集合竞价前",
        "QUOTING" => "仅报价",
        "CROSS" => "集合竞价",
        "ROTATION" => "轮转开盘",
        "NEW_PRICE_INDICATION" => "新价格指示",
        "TRADING" => "交易中",
        "HALT" => "停止交易",
        "PAUSE" => "交易暂停",
        "SUSPEND" => "停牌",
        "PRE_CLOSE" => "收盘前",
        "CLOSE" => "已收盘",
        "POST_CLOSE" => "收盘后",
        "SSR_CHANGE" => "卖空限制变更",
        "NOT_AVAILABLE_FOR_TRADING" => "不可交易",
        "UNKNOWN" => "未知状态",
        _ => value,
    }
}

fn reason_label(value: &str) -> &str {
    match value {
        "NONE" => "未说明",
        "SCHEDULED" => "计划内",
        "SURVEILLANCE_INTERVENTION" => "市场监控干预",
        "MARKET_EVENT" => "市场事件",
        "INSTRUMENT_ACTIVATION" => "合约激活",
        "INSTRUMENT_EXPIRATION" => "合约到期",
        "RECOVERY_IN_PROCESS" => "恢复处理中",
        "REGULATORY" => "监管原因",
        "ADMINISTRATIVE" => "管理原因",
        "OPERATIONAL" => "运营故障",
        "ORDER_IMBALANCE" => "订单失衡",
        "LULD_PAUSE" => "价格限制暂停",
        "MARKET_WIDE_HALT_LEVEL1" => "全市场一级熔断",
        "MARKET_WIDE_HALT_LEVEL2" => "全市场二级熔断",
        "MARKET_WIDE_HALT_LEVEL3" => "全市场三级熔断",
        "MARKET_WIDE_HALT_CARRYOVER" => "全市场熔断延续",
        "MARKET_WIDE_HALT_RESUMPTION" => "全市场熔断恢复",
        "QUOTATION_NOT_AVAILABLE" => "报价不可用",
        "UNKNOWN" => "未知原因",
        _ => value,
    }
}

fn trading_event_label(value: &str) -> &str {
    match value {
        "NONE" => "无附加事件",
        "NO_CANCEL" => "禁止撤改单",
        "CHANGE_TRADING_SESSION" => "交易时段切换",
        "IMPLIED_MATCHING_ON" => "隐含撮合开启",
        "IMPLIED_MATCHING_OFF" => "隐含撮合关闭",
        "UNKNOWN" => "未知事件",
        _ => value,
    }
}
