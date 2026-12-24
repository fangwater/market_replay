# 国内期货与股指期权 1 分钟底表（`cn-options-1min`）

> **国内期货自 2026-12-24 起在 10.61.10.32 运行。** 接口地址、路径对照、L2 保留范围和发布方法以 [生产机说明](cn_production_host.md) 为准；本文中 172.16.30.38 的路径是迁移前的位置。

将国内六家交易所——五家商品交易所（`XDCE`、`XGFE`、`XSGE`、`XSIE`、`XZCE`）与中金所股指期权（`CCFX`：`IO`/`MO`/`HO`）——的通联期权 1 分钟线清洗为与期货 `baseline_data_1min` 一致的日分区 Parquet。

## 产物与口径

- **输出根目录：** `/mnt/hdd-raid5-72t/liang_torch/cn_futures_option_data/baseline_data_1min`
- **目录布局：** `{exchange}/{PRODUCT}/{TradDay:%Y%m%d}.parquet`（`exchange` 为小写 `ccfx`/`xdce`/`xgfe`/`xsge`/`xsie`/`xzce`，`PRODUCT` 为大写品种码）
- **物理格式：** ZSTD 压缩、单 Row Group、按 `(contract_id, ts)` 严格升序去重（同键保留文件内最后一条 / 最大 `SeqNo`），先写同目录 `.tmp` 并校验 footer 行数后再原子 rename
- **9 列源字段与可空 `vwap`：**

| 列名 | 类型 | 历史日包来源（商品 / 股指） | 每日 MDL 来源 | 说明 |
| --- | --- | --- | --- | --- |
| `contract_id` | `string` | `CONTRACTID` / `instrumentid` | `SecurityID` | 原始期权合约代码（仅将 `XSIE` 历史日包开头品种字母统一小写，对齐每日 MDL 与期货 `baseline_data_1min`） |
| `ts` | `int64` | `TDATE` + `bartime` | `ActionDay` + `BarTime` | UTC 分钟左端 Unix 秒（通联右端点 `- 60s`，与期货 `baseline_data_1min` 的 `ts` 完全同口径） |
| `open` | `double` | `openprice` | `OpenPrice` | 开盘价 |
| `high` | `double` | `highprice` | `HighPrice` | 最高价 |
| `low` | `double` | `lowprice` | `LowPrice` | 最低价 |
| `close` | `double` | `closeprice` | `ClosePrice` | 收盘价 |
| `volume` | `double` | `volume` / `totalvolume` | `TotalVolume` | 本分钟成交手数 |
| `amount` | `double` | `value` / `totalvalue` | `TotalValue` | 本分钟成交额（元，已含乘数） |
| `open_interest` | `double` | `OPENINTS` / `openinterest` | `OpenInterest` | 分钟末持仓量 |
| `vwap` | `double`，可空 | `value / (volume × 乘数)` | `TotalValue / (TotalVolume × 乘数)` | 零成交或成交额无效时为空。商品乘数取 PostgreSQL 已验证值，股指期权每点 100 元。`ZC` 保留 9 列源字段 |

## 切层与清洗规则

- **硬切层（`cutoff_day = 2026-07-31`）：**
  - `TradDay <= 2026-07-31`：仅读历史日包（商品 `future_opt_pricemin/`，中金所股指 `idx_opt_pricemin/`）；
  - `TradDay >= 2026-08-01`：仅读每日 MDL 落盘（`http://10.61.20.11/users/el01/public/tonglian/data/`）；
  - 同一个 `TradDay` 严禁混用两层。
- **连续竞价过滤：**
  - 五家商品所：仅保留有效连续交易分钟右端点（`09:01..=10:15`、`10:31..=11:30`、`13:31..=15:00`、`21:01..=23:59`、`00:00..=02:30`），自动剔除 `09:00` / `21:00` 集合竞价 bar；
  - 中金所股指期权（`ccfx`）：仅保留 `09:31..=11:30`、`13:01..=15:00`（对应左端点 `09:30..=11:29`、`13:00..=14:59`，与期货 `baseline_data_1min/ccfx/IF` 240 根 bar 完全对齐），自动剔除 `09:30` 集合竞价 bar；
  - 保留连续段内 `volume == 0` 行。
- **每日 MDL 多周期与跨日归属：**
  - `mdl_13_78_0.csv`（`CCFX`）、`mdl_13_94_0.csv`（`XSIE`）和 `mdl_13_100_0.csv`（`XGFE`）强制过滤 `Unit == 1`；
  - 有夜盘的五家商品所扫描目标交易日 `D` 之前最近 2 个自然日目录（覆盖前一交易日夜盘与周六凌晨）及 `D` 目录，严格按行内 `TradDay == D` 归属；无夜盘的 `CCFX` 仅扫描 `D` 目录。

## 命令行用法

配置文件：[config/market_replay.toml](../config/market_replay.toml) 的 `[cn_options]`（推导规则见 [config.md](config.md)），状态文件：`/mnt/nvme-raid0-28t/fanghaizhou/cn_futures_data/cn_options_1min_state.json`。

```bash
# 历史日包回补 (TradDay <= cutoff_day；可加 --exchange ccfx 仅补单交易所，不改写 state_file)
cn-options-1min backfill-hist --workers 6

# 每日 MDL 回补 (TradDay > cutoff_day；可加 --exchange ccfx 仅补单交易所)
cn-options-1min backfill-daily --workers 4

# 盘后增量日更（含钉钉通知，供 market-replay-server 定时调度）
cn-options-1min run

# 重叠日两层逐行对账（含商品五所与中金所股指）
cn-options-1min verify-overlap --day 2026-08-03
```

## 主力月期权比值底表

`scripts/cn_option_ratio_baseline.py` 写入 `/mnt/hdd-raid5-72t/liang_torch/cn_option_factor_1min/futures_guide/{PRODUCT}.parquet`，当前覆盖 72 个期货品种。股指期权 `IO`、`HO`、`MO` 分别按 `IF`、`IH`、`IM` 的主力合约匹配。`ZC` 仅保有期权合约底表。

- 每个交易日读取 `cn-daily` 已发布的主力表中的 `instrument_id`。价格取该合约原始 1 分钟底表的 `close`，按相同 `ts` 在同月份中分别选看涨、看跌各一张。距离相同时取更低执行价，同执行价优先常规系列。零成交但有有效收盘价的期权可以参与匹配。
- `dominant_near_atm_premium_ratio` 和 `close` 同为 `(看涨收盘价 + 看跌收盘价) / 期货收盘价`。`open`、`high`、`low` 采用两腿对应分钟价格之和除以同一个期货收盘价。`high`、`low` 是分钟汇总的上下界。成交量、成交额、持仓均取两腿之和。
- 底表保留主力期货的每个已有分钟及左端点 `ts`。缺任一腿时，期权合约、执行价和数值字段一并为空。整根分钟在 `ts + 60` 秒可用。底表保留原始时点和价格口径。
- `market-replay-server` 在上海 18:30 运行 `cn-options-1min-daily`，18:45 运行 `cn-option-ratio-daily`，共用每日任务队列。比值日更以上游已完成的交易日为上限。历史输入分区有补写或改写时重建受影响品种，其余品种保留已算结果并追加新交易日。

可从仓库根目录运行 `python3 scripts/cn_option_ratio_baseline.py`。需 NumPy 与 PyArrow。回补或核对指定区间时，使用 `--end`，并可用 `--start`、`--product` 和独立 `--output` 生成样本。

## 全量回补与验收记录（2026-11-27 首轮商品 + 2026-12-01 接入中金所股指）

- **两层重叠对账（`2026-08-03`）：**
  - 商品五所：`xdce`（2,682,510 行）、`xgfe`（996,300 行）、`xsge`（2,630,610 行）、`xsie`（400,890 行）四所键 100% 一致且 OHLCVA 0 差异；`xzce` 历史日包在 `15:00` 存在负成交额异常而每日 MDL 正常；
  - 中金所股指 `ccfx`：共同键 171,844 行，`09:31..=14:57` 全部 0 差异；`HO`/`MO` 尾盘集合竞价 `14:58`/`14:59` 历史日包填 0 量占位行而每日 MDL 省略（956 行），`15:00` 存在 53 行 O/H/L 折叠差异（历史日包将 O/H/L 置为收盘价，量额与 MDL 末条一致）及 423 行收盘持仓差异。
- **全量回补结果（截至 `2026-11-30`）：** 覆盖 `2017-03-31` 至 `2026-11-30` 共 **2,347 个交易日**、**6 家交易所 73 个品种**（含 `ccfx` `HO`/`IO`/`MO` 1,681 个交易日 `2019-12-23`–`2026-11-30`、3,693 文件、2.10 亿行）、**65,293 个 Parquet 文件**、**8,143,962,856 行**，磁盘占用 **7.8 GB**，残留临时文件 0 个。
- **抽样读回验证：** 抽验 `ccfx` 首日/切换日/最新日（`IO/20191223`、`MO/20220722`、`HO/20221219`、`IO/20260731`、`IO/20260803`、`MO/20261130`、`HO/20261130`）及商品五所样本，9 列 schema、ZSTD、单 Row Group、零空值、严格升序唯一 `(contract_id, ts)` 全部通过；`ccfx/IO/20260803` 的 240 个 `ts` 与期货 `baseline_data_1min/ccfx/IF/20260803` 完全一致。
