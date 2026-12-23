# 商品基本面客观数据每日同步（`commodity-fundamentals-sync`）

从 5 类公开、官方/免反爬数据源拉取商品客观基本面指标，归档不可变原始快照到 NVMe，并以**双时态（Bi-Temporal / Point-in-Time）版本化**结构写入 PostgreSQL `market_metadata.commodity_fundamentals`，供 `market_replay` 回测、`data-dashboard` 监控以及上游因子研究统一只读消费。

## 1. 组件与文件

- 核心库与解析器：[`crates/cn/commodity_fundamentals/src/`](../crates/cn/commodity_fundamentals/src/)
  - 零外部 Excel 依赖的纯 Rust OLE2 + BIFF8 `.xls` 解析器：[`biff8.rs`](../crates/cn/commodity_fundamentals/src/biff8.rs)
  - 5 个数据源适配器：[`sources/{eastmoney,westmetall,fred,eia,usda}.rs`](../crates/cn/commodity_fundamentals/src/sources/)
- 同步二进制：`commodity-fundamentals-sync`（[`src/bin/commodity_fundamentals_sync.rs`](../crates/cn/commodity_fundamentals/src/bin/commodity_fundamentals_sync.rs)）
- 建表 SQL：[`crates/cn/commodity_fundamentals/sql/commodity_fundamentals.sql`](../crates/cn/commodity_fundamentals/sql/commodity_fundamentals.sql)
- 定时调度：[`config/market_replay.toml`](../config/market_replay.toml)
  - `cn-warrants-daily`（上海时间 `17:30`）：拉取国内五大商品交易所日度注册仓单（`--sources eastmoney`）
  - `global-fundamentals-daily`（上海时间 `07:30`）：拉取海外宏观、LME 六金属库存/升贴水、EIA 能源周报与 USDA 农产品供需（`--sources westmetall,fred,eia,usda`）
  - EIA 用系统 `curl` 直连下载（2026-12-19 起 eia.gov 对本程序自带的 User-Agent 返回 403）。两个任务共用 `state.json`，但只对自己本次拉取的数据源报错和告警
- 运行目录（NVMe）：`/mnt/nvme-raid0-28t/fanghaizhou/cn_futures_data/fundamentals_runtime/`
  - `snapshots/<source>/<YYYYMMDD>/<dataset>_<sha12>.<ext>`：不可变原始响应快照
  - `state.json`：最近一次同步摘要（按数据源合并保留，`data-dashboard` 只读消费）

## 2. PostgreSQL 表结构（`market_metadata.commodity_fundamentals`）

绝不触碰 `public`、`cn_futures_reference`、`cme_roll` 与 `lseg_open_interest`：

1. `commodity_fundamentals.sync_runs`：每次拉取的审计日志（原始 SHA-256、快照路径、行数、新增/修订/不变数、状态）。
2. `commodity_fundamentals.series_catalog`：全量指标字典（`metric_kind`、单位、频率、映射国内商品品种数组、`pit_grade` 与 `pit_rule`）。
3. `commodity_fundamentals.observations`：双时态版本表，主键 `(source, series_id, obs_date, period_key, vintage_hash)`：
   - 保留 `value_text` 原始字面量、`release_utc`、`effective_cn_day`（严格对齐国内期货 `< T-1 20:55 Asia/Shanghai` 可交易日）、`first_seen_utc`、`last_seen_utc`、`is_latest`；
   - 上游修订历史值时不覆盖旧行，自动写入新 `vintage_hash` 并将旧版本置为 `is_latest = false`。
4. `commodity_fundamentals.cn_warrant_daily`：国内五大商品交易所（`XSGE`/`XSIE`/`XDCE`/`XZCE`/`XGFE`）日度注册仓单，主键 `(exchange, product, trade_date, source, record_hash)`。保留多 `source` 隔离（如后续导入终端 2020–2025 历史仓单可用 `source = 'terminal_backfill'` 无缝拼接）。

## 3. 五类数据源与 PIT 口径

| 数据源 (`source`) | 内容与覆盖 | PIT 等级 (`pit_grade`) | `effective_cn_day` 规则 |
| --- | --- | --- | --- |
| `eastmoney_warrant` | 国内 5 所 73 品种日度注册仓单与日增减（直连 `no_proxy`） | `strict_pit` | `trade_date + 1` 自然日（盘后 15:00–17:00 发布） |
| `westmetall_lme` | LME 铜/铝/锌/镍/铅/锡日度 Cash、3M、库存、Cash-3M 价差 | `strict_pit` | `obs_date + 1` 自然日（伦敦 09:00 库存、~12:30 官方价） |
| `fred` | 9 个日频宏观/利率/油价/汇率/VIX 系列 | `strict_pit` | `obs_date + 2` 自然日（美东收盘 + FRED 发布延迟） |
| `eia_petroleum` | 7 个官方周报 `.xls`（商储原油/库欣/SPR/汽油/馏分油/炼厂开工/产量） | `strict_pit` | `obs_date + 6` 自然日（周五统计周于次周三美东 10:30 发布，周四生效） |
| `usda_psd` | 5 套 FAS PSD 农产品供需 ZIP（大豆/棕榈油/菜系/玉米/小麦/棉花/白糖/生猪） | `revised_bulk` | 历史 Bulk 为最新修订口径；今后每日/月抓取自动沉淀 `first_seen_utc` 真 PIT 版本 |

## 4. 手动回补与常用查询

全量历史回补（例如 LME 从 2018 年起）：

```bash
/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin/commodity-fundamentals-sync \
  --sources eastmoney,westmetall,fred,eia,usda \
  --lme-from-year 2018 \
  --min-date 2018-01-01 \
  --usda-min-market-year 2015 \
  --no-dingtalk
```

按交易日做零前视（PIT）回放查询示例：

```sql
-- 查询某交易日 T 盘前可见的 LME / EIA / FRED 最新观测
SELECT DISTINCT ON (source, series_id)
       source, series_id, obs_date, effective_cn_day, value, unit, pit_grade
FROM commodity_fundamentals.observations
WHERE is_latest
  AND pit_grade = 'strict_pit'
  AND effective_cn_day <= DATE '2026-12-02'
ORDER BY source, series_id, obs_date DESC;

-- 查询国内仓单
SELECT exchange, product, trade_date, effective_cn_day, warrant_qty, daily_change, unit
FROM commodity_fundamentals.cn_warrant_daily
WHERE is_latest AND effective_cn_day <= DATE '2026-12-02'
ORDER BY trade_date DESC, exchange, product
LIMIT 30;
```
