# 成交分类标准：普通成交与特殊成交

用户 2026-12-21 决定：LSEG 交付数据只分两类成交，**普通成交**和**特殊成交**，不再细分，也不再使用“隐含成交”这个概念。没有主动方的普通成交，就记为“方向未知的普通成交”。

本页是唯一的规则依据，2026-12-22 按全历史数据重新核对后重写。调研过程见 [trade_types.md](trade_types.md)，那一页只作背景记录。

## 1. 定义

- **普通成交：** 在单腿合约的订单簿上连续撮合的成交，价格是真实撮合价。
- **特殊成交：** 其余全部：
  - 价差（套利）单的腿；
  - 大宗交易；
  - 期转现等场外成交；
  - 集合竞价。

  它们只计成交量和笔数，不进任何价格统计。

## 2. 规则

只用已交付的 `trade.parquet`、`special.parquet`，加上 RIC 所在的交易所目录名，不回读原始数据。

**只在下面三组交易所做拆分。** 其他交易所的 `trade.parquet` 全部算普通成交，原因见第 3 节：

| 组 | 交易所目录 |
| --- | --- |
| CME 集团 | `cme`、`cbot`、`nymex`、`comex` |
| ICE | `ice_europe`、`ice_us`、`ice_endex` |
| Eurex | `eurex` |

下面任何一条成立就是特殊成交：

| 编号 | 条件 | 适用 | 认出的是 |
| --- | --- | --- | --- |
| S1 | 这一行在 `special.parquet` 里（LSEG 标的 `Special Trades`，只有量没有价格） | 全部交易所 | CME 价差腿 |
| S2a | 行内 `bid`、`ask` 都缺失，且 `aggressor = 0` | CME 集团 | 大宗交易 |
| S2b | 行内 `bid`、`ask` 都缺失 | ICE、Eurex | ICE：价差腿、大宗 / 场外、开盘撮合。Eurex：开盘撮合 |
| S3 | `aggressor = 0`，`exch_hms_ns` 不缺失且是整毫秒，并且**这个 RIC-日的成交时间是纳秒精度**（当天至少有一笔成交的 `exch_hms_ns` 不是整毫秒） | CME 集团 | 集合竞价：常规开盘和熔断后盘中重开 |
| S4 | `aggressor = 0` | Eurex | 场外成交：大宗、EFP、EFS、EFI、VLT。它们带买卖价，S2 认不出来 |

其余都是普通成交。普通成交的方向：
- `aggressor = 1`：主动买；
- `aggressor = 2`：主动卖；
- `aggressor = 0`：方向未知。

两条附加约定：
- **改撤：** 被交易所撤销或更正的成交按[改撤规则](tas_trade_revisions.md)冲销，冲销和分类互不影响。
- **没有普通成交的 RIC-日：** 不生成 `trade.parquet`。

## 3. 各交易所的情况

数据特征按 2020、2023、2026 三年抽样实测（每年约 25 个 RIC-日），并结合 2026-11-10 对原始 `Qualifiers` 的逐笔核对（[trade_types.md](trade_types.md) 第 2–4 节）。

### 拆分的三组

**CME 集团（`cme`、`cbot`、`nymex`、`comex`）**
- **数据特征：** 有主动方的成交占 73–99%；成交行几乎都带买卖价。
- **特殊成交：**
  - **价差腿：** 单独在 `special.parquet`，没有价格。
  - **大宗交易：** 原始标记 `Block Trade[USER]`。买卖价为空、无主动方、交易所时间是整秒、发布晚 1–12 分钟。全历史“买卖价为空”的成交里有 100% 是晚发布的。
  - **集合竞价：** 无主动方，时间是整毫秒；常规开盘是整秒。
- **问题一：交易所时间早年只到毫秒。** 那时所有成交都是整毫秒，集合竞价认不出来，所以 S3 只用在纳秒精度的 RIC-日上。各交易所开始有纳秒精度的时间（按抽样）：

  | 交易所 | 开始时间 |
  | --- | --- |
  | CME | 2021 年 |
  | NYMEX | 2022 年 |
  | COMEX | 2024 年底 |
  | CBOT | 2025 年 |

  只到毫秒的那些年，集合竞价算普通成交。
- **问题二：冷门品种的盘口常常是空的。** 例如 NYMEX 的 HRC：盘内成交有主动方，但行内没有买卖价。所以 CME 的 S2 要求 `aggressor = 0`，不然会把这些盘内成交当成大宗。

**ICE（`ice_europe`、`ice_us`、`ice_endex`）**
- **数据特征：** 交易所时间只到微秒。
- **特殊成交：** 全部买卖价为空。
  - **价差腿（`SYS`、`CRA`）：** 带系统分配的价格，不晚发布。
  - **大宗 / 场外（`BLK`、`SBL`、`EFP`、`EFS`、`BAS`、`AAT`）：** 晚发布。Endex 的大宗发布很快，但同样没有买卖价。
  - **开盘撮合：** 有的带主动方。
- **主动方为空、带买卖价的成交：** 是隐含撮合吃到真实挂单的盘内成交，算普通成交。
- **价差腿占比：** 2020 年和 2026 年都在 36–45%，各年一致。
- **问题：** 价差腿的价格是系统分配的，可能超出当时的盘口。所以它不能进 OHLC，ICE 自己也不把它计入最高价、最低价和均价。

**Eurex（`eurex`）**
- **数据特征：** 有主动方的盘内成交占 99.6–99.9%；时间 2020 年是微秒，2023 年起是纳秒。
- **特殊成交：**
  - **场外成交：** 带买卖价，不晚发布，但无主动方，用 S4 认。各年占比 0.1–0.26%。
  - **开盘撮合：** 有主动方，但没有买卖价，用 S2b 认。

### 不拆分的交易所

这些交易所的 `trade.parquet` 全部算普通成交，`special.parquet` 只有 S1。

| 交易所 | 主动方 | 买卖价 | 时间精度 | 不拆的原因 |
| --- | --- | --- | --- | --- |
| `hkex_futures` | 没有这个字段 | 95–97% 带 | 毫秒 | 场外成交（`OFFBK_CD_N`）没有买卖价，但只核实过一天；开盘竞价成交（`Open Auction Trade`）带买卖价，认不出来 |
| `sgx` | 有 | 94–98% 带 | 毫秒，2026 年部分纳秒 | 策略 / 价差腿（`Strategy Trade\|Spread Trade`）没有买卖价，只核实过一天 |
| `asx24` | 没有 | 89–99% 带 | 毫秒 | 策略腿（`STRGY_CD_N`）没有买卖价，只核实过一天 |
| `montreal` | 没有 | 82–99% 带 | 秒 / 毫秒，2026 年微秒 | “没有买卖价”的占比从 2020 年的 17.8% 降到 2026 年的 1%，各年含义可能不同；另有不规则成交（`IRGSALCOND`）带买卖价 |
| `euronext_paris` | 没有 | 2020 年后基本 100% 带 | 微秒 | 场外成交很少；2021 年只有少数几行，全部没有买卖价 |
| `ine` | 没有 | **2020 年 0%**，2023 年起 100% | 秒，2026 年微秒 | 2020 年源数据的成交行根本不带买卖价，S2 会把全部成交误判为特殊 |
| `mexder` | 没有 | **2020 年 0%**，之后 86–100% | 秒 | 同 INE |
| `b3` | 没有 | 约一半带 | 毫秒 | 成交极少，看不出规律 |
| `ose`、`krx`、`nse_ifsc`、`cfe`、`bursa_malaysia` | Bursa 有，其他没有 | 100% 带 | 各不相同 | 没有可识别的特殊成交 |
| `indices` | — | 0% | — | 指数点位（成交量为 0），不是成交 |

要纳入一家交易所，必须先用原始 `Qualifiers` 按年份核实它的特殊成交标记，再在第 2 节加规则。

## 4. 在产物里怎么用

| 用途 | 普通成交 | 特殊成交 |
| --- | --- | --- |
| OHLC、VWAP、TWAP | 计入 | 不计 |
| 成交量、成交额、笔数 | 计入 | 不计；单列在 `special_volume`、`special_count` |
| 主动买量、主动卖量、大小单的买卖方向 | `aggressor` 为 1 / 2 的计入；为 0 的只计入合计 | 不计 |
| L2 归因 | 参与 | 不参与 |

- **交付文件：** `trade.parquet` 只放普通成交，`special.parquet` 放特殊成交，行的值都不改。
- **实现：** 规则只有一份，在 `crates/cme/lseg_delivery/src/trade_split.rs`（`in_scope`、`nanosecond_day`、`special_rule`）。
  - **每日导出：** `lseg_tas_parquet --split-special`，只用于 RIC-日布局，需要 `--exchange-map`，并且同时导出 trade 和 special。
    - **分流：** 先缓存一个 RIC-日的成交行，判断出当天精度后再分流。特殊成交按 RIC 暂存，导出 special 时按发布时间并入 `special.parquet`；时间相同时，原有的 S1 行在前。
    - **对账：** `lseg-daily` 调用时带这个选项，和数据库审计对账用“普通 + 特殊”行数守恒，数据库的 special 行数取自审计文件。
  - **历史：** `trade_special_split`。
    - **写到别处：** `--staging <目录>`。
    - **原地替换：** `--in-place --backup-root <目录>`。原文件先拷到交付盘以外的备份目录，逐字节核对后再改名覆盖；原来没有 `special.parquet` 的，在备份里放一个 `special.absent` 标记。
    - **重做：** `--in-place --redo`，遍历备份目录，也就是以前改过的每个 RIC-日，以备份的原文件为输入按现行规则重做。现行规则认不出特殊成交的，恢复成原文件，逐字节核对。
    - **完成标志：** 文件尾的 `trade_class_standard` 等于现行标准；恢复的目录则是“`trade.parquet` 没有类别键”。
    - **和每日任务互斥：** 只在交付目录（有 `meta/catalog.sqlite` 的目录）上做检查：`lseg-daily`、`lseg_tas_parquet`、`lseg_tas_publish` 运行时拒绝启动，运行中每 30 秒检查一次，发现就停止派发。
    - **并发：** 一次性改写最多 8 个线程（`limits::TRADE_SPLIT_WORKERS`）。
  - **文件尾：** 写 `trade_class_standard`（本页和日期）、`trade_class`（`normal` / `special`），并改正 `quote_semantics`。同一类文件的键值完全相同。
  - **字节可能不同：** 同样的内容写两次，字节可能不同，因为 Arrow schema 元数据的序列化顺序不固定。比较以数值和解析后的文件尾为准。
- **暂不改的：** K 线读的是 RocksDB，不受拆分影响。CME 1 分钟底表的历史日期也不重建（用户 2026-12-21 决定），新算的日期会自动按本标准处理。

## 5. 第一次改写的错误和修正（2026-12-21 / 22）

2026-12-21 第一次全量改写用的是更宽的规则：
- S2 用在全部交易所，CME 也不要求 `aggressor = 0`；
- S3 不看当天的时间精度。

结果是：2020-01-01 到 2026-12-21 共 1,423,098 个 RIC-日，拆分 931,447 个，挪出 10.36 亿行，其中 S3 有 9,684 万行。错在三处：
1. **只到毫秒的年份里，CME 集团无主动方的普通成交全被当成集合竞价挪走了。** 涉及 CBOT 2020–2024、COMEX 2020–2024、CME 和 NYMEX 2020–2021。
2. **未核实的交易所按 S2 拆分了**，其中 INE、MexDer 的 2020 年和 `indices` 是全部成交都被挪走。
3. **NYMEX 冷门品种的盘内成交，因为盘口空、没有买卖价，被当成了大宗。**

原文件都备份在 `/mnt/hdd-raid5-72t/fanghaizhou/lseg_data/trade_special_split_backup_20261221`，可以完全恢复。新规则认出的特殊成交是旧规则的子集，所以上次没改动过的目录这次也不用改。

修正步骤：
1. 改规则代码，导出程序里先缓存一个 RIC-日，判断出精度再分流。
2. 以备份为输入按新规则重做全部改动过的目录，不再需要拆分的恢复原样（`trade_special_split --in-place --redo`）。
3. 修正版部署前 `lseg-daily` 没有发布过新的成交文件：12-21、12-22 两天源数据没有新文件。所以不需要重新导出。
4. 按交易所 × 年份分层抽样，用独立实现核对结果。

上线前的核对（2026-12-22）：
- **重做演练：** 复制到本地的 182 个已改动目录，覆盖 CBOT 2022 / 2026、COMEX 2021、NYMEX 2020（含 HRC）、CME 2024、INE 2020、`indices`、ICE、Eurex、港交所、SGX、蒙特利尔。
  - 恢复原样的 92 个与原文件逐字节相同；按新规则拆分的 90 个与 Python 独立实现的结果完全一致。
  - 第二次运行什么都不改。
- **导出程序：** 用每日批次 `20261122T030002Z`（UTC 2026-11-18）导出 CL、ES、GC、LCO、FGBL 共 102 个 RIC-日，全部与按新规则从原文件算出的结果一致。

## 6. 依据

**交易所文档：**
- CME 价差的腿只发成交量，不发带价格的成交摘要；成交摘要只在至少有一张真实订单参与时才发布：[CME MDP 3.0 Trade Summary](https://cmegroupclientsite.atlassian.net/wiki/spaces/EPICSANDBOX/pages/457418925/MDP+3.0+-+Trade+Summary)。
- CME 没有主动方的成交出现在开盘、盘前之后、暂停之后：[CME MDP 3.0 AggressorSide](https://cmegroupclientsite.atlassian.net/wiki/spaces/EPICSANDBOX/pages/457227775)。
- ICE 系统定价的腿可能超出当时的买卖价，并且不计入合约的最高价、最低价和成交均价：[OnixS ICE iMpact Handler FAQ](https://ref.onixs.biz/cpp-ice-impact-handler-guide/group__faq.html)、[SystemPricedLegType](https://ref.onixs.biz/cpp-ice-impact-handler-guide/struct_onix_s_1_1_i_c_e_1_1i_mpact_1_1_market_data_1_1_system_priced_leg_type.html)。
- ICE 场外成交类型：[OffMarketTradeType](https://ref.onixs.biz/cpp-ice-impact-handler-guide/structOnixS_1_1ICE_1_1iMpact_1_1MarketData_1_1OffMarketTradeType.html)；ICE 大宗交易规则：[ICE Futures Europe Block Trades and Asset Allocations Policy](https://www.ice.com/publicdocs/futures/ICE_Futures_Block_Trade_Policy.pdf)；ICE 隐含撮合品种：[ICE Futures Implied Prices FAQ](https://www.ice.com/publicdocs/technology/Additional_Implieds_FAQ.pdf)。

**本仓库的实测：**
- 逐笔对照原始 `Qualifiers`：[trade_types.md](trade_types.md) 第 2–4 节，即 CME 58 个品种-日、ICE 32 个品种-日，以及其他交易所 2026-11-10 各一天。
- 全历史分层抽样（2026-12-22）：
  - 各交易所 2020 / 2023 / 2026 的主动方、买卖价、时间精度、晚发布比例；
  - CME 集团各年纳秒精度的 RIC-日占比，以及只到毫秒的 RIC-日里被误挪的无主动方成交；
  - ICE 2020 / 2023 / 2026 价差腿的成对结构；
  - Eurex 各年无主动方占比；
  - NYMEX 2020–2021 不带买卖价的盘内成交（HRC）。
- CME 大宗交易的实例和改撤：[sra_block_trade_20260622.md](sra_block_trade_20260622.md)、[tas_trade_revisions.md](tas_trade_revisions.md)。
