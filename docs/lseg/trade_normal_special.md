# 成交分类标准：普通成交与特殊成交

2026-12-21 用户确定。LSEG 交付数据的所有下游产物，统一把成交分成两类：**普通成交**和**特殊成交**，不再细分。“隐含成交”这个概念不再使用：没有主动方的普通成交，就是“方向未知的普通成交”。

本页是重新处理数据的依据。调研过程、各类成交的细节和实测数字见 [成交类型：CME 与 ICE](trade_types.md)，那一页只作为背景记录，不是标准。

## 1. 定义

- **普通成交：** 在单腿合约的订单簿上撮合的成交。价格是真实成交价，计入价格统计。
- **特殊成交：** 其余全部，包括价差（套利）单的腿、大宗交易、期转现等场外成交、集合竞价，以及规则认不出来的成交。只计成交量和笔数，不计入任何价格统计。

## 2. 判断规则

只用已交付的 `trade.parquet`、`special.parquet` 和 RIC 所在的交易所目录名，不回读原始数据。

满足下面任何一条就是**特殊成交**：

| 编号 | 条件 | 适用范围 | 主要认出的是 |
| --- | --- | --- | --- |
| S1 | 这一行在 `special.parquet` 里 | 全部 | CME 价差腿（只有量，没有价格） |
| S2 | `trade.parquet` 里 `bid` 和 `ask` 都是缺失哨兵值（`i64::MIN`） | 全部 | CME 大宗交易；ICE 价差腿、大宗、期转现等场外成交和开盘撮合；其他交易所的场外成交和组合成交 |
| S3 | `aggressor = 0`，`exch_hms_ns` 不缺失，且是整毫秒（`exch_hms_ns % 1_000_000 == 0`） | CME 集团：`cme`、`cbot`、`nymex`、`comex` | 集合竞价，包括常规开盘和熔断后的盘中重开 |
| S4 | `aggressor = 0` | Eurex：`eurex` | 场外成交：大宗、EFP、EFS、EFI、VLT。Eurex 的场外成交带买卖价，S2 认不出来 |

其余都是**普通成交**。普通成交的方向：
- `aggressor = 1` 是主动买；
- `aggressor = 2` 是主动卖；
- `aggressor = 0` 是方向未知。

被交易所撤销或更正的成交，按[改撤规则](tas_trade_revisions.md)冲销，冲销和分类互不影响。

## 3. 在产物里怎么用

| 用途 | 普通成交 | 特殊成交 |
| --- | --- | --- |
| OHLC、VWAP、TWAP | 计入 | 不计 |
| 成交量、成交额、笔数 | 计入 | 不计；单列在 `special_volume`、`special_count` |
| 主动买量、主动卖量、大小单的买卖方向 | `aggressor` 为 1 / 2 的计入；为 0 的只计入合计，不计入买卖任何一边 | 不计 |
| 大小单分桶 | 计入 | 不计 |
| L2 归因（挂单、撤单、隐藏成交） | 参与，细节见 [L2 归因](l2_trade_attribution.md) | 不参与 |

此外：
- **交付文件按类别分开（2026-12-21 用户定）：** 特殊成交从 `trade.parquet` 挪到 `special.parquet`，`trade.parquet` 里只剩普通成交，见第 7 节。行的值不改，`aggressor` 保持交易所原样。
- **只实现一份：** 规则放在 Rust 共用函数里，所有产物都调用它，不各写一套。
- **特殊成交不算成交额：** 特殊成交里有的没有价格（CME 价差腿），有的价格不是撮合价（ICE 价差腿是系统分配的价格，大宗是协议价），所以不算成交额，也不算均价。

## 4. 需要重新处理的产物

| 产物 | 现状 | 按本标准 |
| --- | --- | --- |
| 交付盘 `trade.parquet`、`special.parquet`（全部交易所） | `trade.parquet` 含全部带价格的成交 | **正在做**（第 7 节）：特殊成交挪到 `special.parquet` |
| CME `baseline_data_1min`，以及由它聚合出的 5min、15min、1h、1day 和各自的 HFQ | 所有带价格的成交都计入价格和成交量；`special_*` 只有价差腿；`implied_*` 含大宗、集合竞价和改撤补入；大小单计入了大宗 | 用户 2026-12-21 决定**暂不重建**。它读交付盘的 `trade.parquet` 和 `special.parquet`，所以拆分以后新算的日期会自动只用普通成交、特殊成交进 `special_*`；已有的历史日期保持旧口径 |
| `kline.parquet`（交付盘，全部交易所） | 所有带价格的成交都计入 OHLC 和成交量，包括大宗、集合竞价、ICE 价差腿 | 只用普通成交。K 线引擎读的是 TAS RocksDB，不读交付的 `trade.parquet`，所以拆分不会改变它；要改得另做，交付盘上已有的文件怎么重发，**待用户定** |
| L2 字段（设计中） | — | 只用普通成交 |

预计的变化：
- **ICE：** 成交量会少一半左右，因为价差腿占比高（Brent 52–61%）；最高价、最低价不再被价差腿拉偏。
- **CME：** 少的是大宗和集合竞价，约 0.6% 的量。

## 5. 已知局限

- **大宗和期转现等场外成交分不开：** 两者都只能算特殊成交。要区分，得给 `trade.parquet` 补原始 `Qualifiers`。用户已批准一次性重写，但目前暂缓，见 [trade_types.md](trade_types.md) 第 7 节。
- **ICE、Eurex 以外，集合竞价认不全。** 港交所的 `Open Auction Trade`（HSI 2026-11-10 共 59 笔）和蒙特利尔的少量不规则成交带着买卖价，会算成普通成交。
- **核对范围：** CME 集团 58 个品种-日、ICE 32 个品种-日逐笔核对过；Eurex、港交所、OSE、韩交所、ASX、蒙特利尔、SGX、Bursa、Euronext 只看过 2026-11-10 一天。
- **CME 有 7 笔 CL 成交性质不明：** 时间是整毫秒，附近没有开盘或重开，按 S3 算特殊成交。

## 6. 依据

**交易所文档：**
- CME 价差的腿只发成交量（Electronic Volume），不发带价格的成交摘要；成交摘要只在至少有一张真实订单参与时才发布：[CME MDP 3.0 Trade Summary](https://cmegroupclientsite.atlassian.net/wiki/spaces/EPICSANDBOX/pages/457418925/MDP+3.0+-+Trade+Summary)。
- CME 没有主动方的成交出现在开盘、盘前之后、暂停之后：[CME MDP 3.0 AggressorSide](https://cmegroupclientsite.atlassian.net/wiki/spaces/EPICSANDBOX/pages/457227775)。
- ICE 系统定价的腿（价差腿）可能超出当时的买卖价，并且不计入合约的最高价、最低价和成交均价：[OnixS ICE iMpact Handler FAQ](https://ref.onixs.biz/cpp-ice-impact-handler-guide/group__faq.html)、[SystemPricedLegType](https://ref.onixs.biz/cpp-ice-impact-handler-guide/struct_onix_s_1_1_i_c_e_1_1i_mpact_1_1_market_data_1_1_system_priced_leg_type.html)。
- ICE 场外成交类型（Block、EFP、EFS、Basis、Asset Allocation 等）：[OffMarketTradeType](https://ref.onixs.biz/cpp-ice-impact-handler-guide/structOnixS_1_1ICE_1_1iMpact_1_1MarketData_1_1OffMarketTradeType.html)；ICE 大宗交易规则：[ICE Futures Europe Block Trades and Asset Allocations Policy](https://www.ice.com/publicdocs/futures/ICE_Futures_Block_Trade_Policy.pdf)。

**本仓库的实测和核对：**
- 各条规则逐笔对照原始 `Qualifiers` 的核对：[trade_types.md](trade_types.md) 第 2–4 节。
  - S1：`special.parquet` 在不同月份上同一纳秒、等量成对出现，ES 换月日为 100%。
  - S2：CME 大宗交易，以及 ICE 的价差腿、大宗和场外成交，全部买卖价为空。
  - S3：集合竞价全部是整毫秒，而连续撮合的时间是纳秒精度。
  - S4：Eurex 的盘内成交都有主动方。
- CME 大宗交易的实例和改撤：[sra_block_trade_20260622.md](sra_block_trade_20260622.md)、[tas_trade_revisions.md](tas_trade_revisions.md)。

## 7. 已实现：交付文件拆分（2026-12-21）

- **规则只有一份：** `crates/cme/lseg_delivery/src/trade_split.rs`。

### 每日导出

- `lseg_tas_parquet --split-special`：只用于 RIC-日布局，需要 `--exchange-map`，并且要同时导出 trade 和 special 两种记录。
  - **分流：** 成交行在导出时按 S2–S4 分流。特殊成交按 RIC 暂存，导出 special 时按发布时间并入 `special.parquet`；时间相同时，原有的价差腿在前。
  - **没有普通成交的 RIC-日：** 不写 `trade.parquet`。
- `lseg-daily` 调用导出时带上这个选项。和数据库审计对账时，比的是普通加特殊行数守恒：数据库的 kind 1 加 kind 2，等于导出的 trade 加 special；special 不少于数据库的 kind 2。数据库的 special 行数取自审计文件。

### 一次性改写历史

- `trade_special_split`：
  - `--staging <目录>`：结果写到别处，交付盘只读。
  - `--in-place --backup-root <目录>`：原地替换。
    - **备份：** 原文件先拷贝到交付盘以外的备份目录，逐字节核对后，再用新文件改名覆盖（`safe_replace`）。原来没有 `special.parquet` 的，在备份里放一个 `special.absent` 标记。
    - **重跑：** 备份是每次重跑的输入，所以中断后直接重跑即可。已完成的目录会认出来跳过：备份已有，且交付的 `trade.parquet` 已标为 normal。
    - **和每日任务互斥：** `lseg-daily`、`lseg_tas_parquet`、`lseg_tas_publish` 运行时拒绝启动；运行中每 30 秒检查一次，发现它们启动就停止派发新目录。
    - **其他写入方：** 它也在 `venues-migrate` 的交付盘写入进程名单里。
- **并发：** 8 个线程（`limits::TRADE_SPLIT_WORKERS`），用户 2026-12-21 批准，仅限这次一次性改写。

### 文件尾

两种文件都写 `trade_class_standard`（本页）和 `trade_class`（`normal` / `special`），同时改正 `quote_semantics`。同一类文件的文件尾键值完全相同，满足导出检查“每类只有一种文件尾”的要求。

### 核对

- **试点：** 2026-11-10 全部交易所，451 个拆分目录。用 Python 独立实现规则，对照交付原件核对：普通成交行逐行不变；特殊成交正好等于原 special 加挪入的行；`trade.parquet` 里不再有特殊成交。
- **导出和一次性工具对照：** 每日批次 `20261122T030002Z`（UTC 2026-11-18），CL、ES、GC、LCO、FGBL 五个品种，共 124 对文件，数值和文件尾完全一致。
- **原地替换演练：** 2026-11-10 的 `ice_europe`、`cme`、`eurex` 复制到本地，共 407 个目录。
  - 结果和写到别处的结果，数值、文件尾都一致；备份和交付原件逐字节相同。
  - 第二次运行什么都不改。
  - 模拟三种“`special.parquet` 已换、`trade.parquet` 未换”的中断，重跑后都恢复正确。
- **一个已知差异：** 同样的内容写两次，字节可能不同，因为 Arrow 的 schema 元数据序列化顺序不固定（原导出程序也是这样）。所以比较以数值和解析后的文件尾为准。
