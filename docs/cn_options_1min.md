# 国内期货与股指期权 1 分钟底表（`cn-options-1min`）

将国内六家交易所——五家商品交易所（`XDCE`、`XGFE`、`XSGE`、`XSIE`、`XZCE`）与中金所股指期权（`CCFX`：`IO`/`MO`/`HO`）——的通联期权 1 分钟线清洗为与期货 `baseline_data_1min` 一致的日分区 Parquet。

## 产物与口径

- **输出根目录：** `/mnt/hdd-raid5-72t/liang_torch/cn_futures_option_data/baseline_data_1min`
- **目录布局：** `{exchange}/{PRODUCT}/{TradDay:%Y%m%d}.parquet`（`exchange` 为小写 `ccfx`/`xdce`/`xgfe`/`xsge`/`xsie`/`xzce`，`PRODUCT` 为大写品种码）
- **物理格式：** ZSTD 压缩、单 Row Group、按 `(contract_id, ts)` 严格升序去重（同键保留文件内最后一条 / 最大 `SeqNo`），先写同目录 `.tmp` 并校验 footer 行数后再原子 rename
- **严格 9 列 Schema（零衍生列）：**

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

配置文件：[config/cn_options_1min.toml](../config/cn_options_1min.toml)，状态文件：`/mnt/nvme-raid0-28t/fanghaizhou/cn_futures_data/cn_options_1min_state.json`。

```bash
# 历史日包回补 (TradDay <= cutoff_day；可加 --exchange ccfx 仅补单交易所，不改写 state_file)
cn-options-1min backfill-hist --config config/cn_options_1min.toml --workers 6

# 每日 MDL 回补 (TradDay > cutoff_day；可加 --exchange ccfx 仅补单交易所)
cn-options-1min backfill-daily --config config/cn_options_1min.toml --workers 4

# 盘后增量日更（含钉钉通知，供 market-replay-server 定时调度）
cn-options-1min run --config config/cn_options_1min.toml

# 重叠日两层逐行对账（含商品五所与中金所股指）
cn-options-1min verify-overlap --config config/cn_options_1min.toml --day 2026-08-03
```

## 接入 `market-replay-server` 每日任务

提交并通过 `scripts/deploy-release.sh <commit>` 部署后，可在 `config/market_replay_server.toml` 中追加如下 `[[job]]`：

```toml
[[job]]
name = "cn-options-1min-daily"
description = "国内商品与股指期权 1 分钟底表：每日通联 MDL 增量清洗为 baseline_data_1min Parquet（钉钉）"
cwd = "/home/fanghaizhou/market_replay"
command = "/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin/cn-options-1min"
args = ["run", "--config", "/home/fanghaizhou/market_replay/config/cn_options_1min.toml"]
schedule = { tz = "Asia/Shanghai", at = ["18:30"] }
timeout_minutes = 90
```

## 全量回补与验收记录（2026-11-27 首轮商品 + 2026-12-01 接入中金所股指）

- **两层重叠对账（`2026-08-03`）：**
  - 商品五所：`xdce`（2,682,510 行）、`xgfe`（996,300 行）、`xsge`（2,630,610 行）、`xsie`（400,890 行）四所键 100% 一致且 OHLCVA 0 差异；`xzce` 历史日包在 `15:00` 存在负成交额异常而每日 MDL 正常；
  - 中金所股指 `ccfx`：共同键 171,844 行，`09:31..=14:57` 全部 0 差异；`HO`/`MO` 尾盘集合竞价 `14:58`/`14:59` 历史日包填 0 量占位行而每日 MDL 省略（956 行），`15:00` 存在 53 行 O/H/L 折叠差异（历史日包将 O/H/L 置为收盘价，量额与 MDL 末条一致）及 423 行收盘持仓差异。
- **全量回补结果（截至 `2026-11-30`）：** 覆盖 `2017-03-31` 至 `2026-11-30` 共 **2,347 个交易日**、**6 家交易所 73 个品种**（含 `ccfx` `HO`/`IO`/`MO` 1,681 个交易日 `2019-12-23`–`2026-11-30`、3,693 文件、2.10 亿行）、**65,293 个 Parquet 文件**、**8,143,962,856 行**，磁盘占用 **7.8 GB**，残留临时文件 0 个。
- **抽样读回验证：** 抽验 `ccfx` 首日/切换日/最新日（`IO/20191223`、`MO/20220722`、`HO/20221219`、`IO/20260731`、`IO/20260803`、`MO/20261130`、`HO/20261130`）及商品五所样本，9 列 schema、ZSTD、单 Row Group、零空值、严格升序唯一 `(contract_id, ts)` 全部通过；`ccfx/IO/20260803` 的 240 个 `ts` 与期货 `baseline_data_1min/ccfx/IF/20260803` 完全一致。
