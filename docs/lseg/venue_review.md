# 交付盘 `review/` 目录：原因与处理（2026-11-26）

交付盘按 `<交易所>/<UTC 年>/<RIC>/<UTC 日>/…` 存放。交易所判不出来时，文件进 `review/`。2026-11-26 查明有两个原因，用户批准了下面三项处理。

## 原因

1. **一位数年份的 RIC 撞名。** 同一个裸 RIC 在 HRD 里对应两个相隔十年的产品。
   - 例：`TNH2^1` 是 NYMEX 的 TC1 航线（Ras Tanura–横滨）油轮运费合约，2012 年到期；`TNH2^2` 是 CBOT 的超长 10 年期美债，2022 年到期。
   - 交易所分组（`artifacts/lseg_exchange_groups_20261109/ric_catalog.csv`）按裸 RIC 合并所有版本，且"不展开一位年份"，所以判成 `conflicting_hrd_venues`，一直没有人工核实。
   - 结果：TN 在 2021–2023 年的 9 个合约（`TNZ1`、2022 和 2023 年各季月）都进了 `review/`，K 线和交易状态全是 UNKNOWN。
2. **新挂牌合约没有参考数据。** `lseg-daily` 定交易所的顺序是：以前分配过的 > 核定表 > HRD > `review`。
   - 它用的 HRD 是 2026-06-06 提取的静态文件，之后挂牌的合约查不到，一律判成 `review`，并且永不改目录。
   - `lseg-daily` 自己判过的 88 个 RIC 全部是 `review`。`review/2026` 下共 410 个 RIC，其中包括 TYH27 等本周换月要换进去的新主力。
   - 有 7 个合约（ESU31、GCQ28、GCU28、GCV28、NQZ31、RTYU27、YMM27）已经分散在两个目录：早期文件在正确目录（状态解码正确），后来的日包批次在 `review/`（状态为 UNKNOWN）。

## 处理

**1、2：判定规则**（`crates/cme/lseg_daily/src/venue_fix.rs`），按顺序取第一条命中的，每条结果都记下依据：

1. `hrd_by_date`：在该裸 RIC 的 HRD 版本里，找存续期（首个交易日 .. 最后交易日，前后各放宽 31 天）包含首个数据日的版本；只有一个交易所时采用。
2. `root_follow`：没有任何 HRD 版本覆盖时，如果同一前缀（品种代码 + 月份代码 + 年份数字）的单月合约在数据年份前后 3 年内全部位于同一个交易所目录，就跟随它；出现两个目录就不判。

其余情况一律保留 `review`，并记下原因，不做任何推断。

- `lseg-daily venues-plan --config … --out <目录>`：只读，对 `review/` 下每个 RIC-年给出判定，输出 `venue_plan.csv` 和汇总。
- `lseg-daily` 日常运行：从未交付过的新 RIC，如果 HRD 判不出来，就用规则 2；已经在 `review/` 下交付过、现在能判定的，不自动改目录，而是写进 `meta/problems/lseg_daily/venues_resolvable.json`，提示先跑 `venues-migrate`。

**3：迁移**（`lseg-daily venues-migrate --config … --plan venue_plan.csv --journal <本地目录> [--apply]`）

- **前置检查：** 持有 `lseg-daily` 的锁；有任何写交付盘的进程在跑时拒绝执行（`venue_fix::DELIVERY_WRITERS`）。不加 `--apply` 时只逐个文件检查。
- **搬文件：** 每个文件硬链接到新目录。NFS 上实测：两个路径是同一个 inode，目标已存在时报 `File exists`、不覆盖。核对 inode 一致后，才删除 `review/` 下的那份。
  - 目标已有同 inode 或字节相同的文件：跳过。
  - 目标已有内容不同的派生文件（`kline.parquet`、`session_status.parquet`）：保留目标那份，`review/` 那份先备份到 `<journal>/review_backup/` 再删除。
  - 其他文件内容不同：整个 RIC-年不动，记进 `meta/problems/lseg_daily/venue_migration.json`。
- **更新元数据：** 日志写在 `<journal>/migrate.jsonl`，state 改动前先备份。
  - 已交付过的 RIC（在 state 或核定表里），把新交易所写进 `state.venues`（state 优先于核定表），并置 `catalog_dirty`。
  - 已迁移的 RIC-年写进 `<project>/artifacts/venue_overrides/venue_overrides.csv`。K 线引擎（`lseg_delivery::native_kline::engine::VENUE_OVERRIDES`）在加载完其他所有来源后最后读这张表，所以重算时会按新交易所解码，并写到新目录。
- **迁移之后：**
  1. 对每个搬过的 RIC 跑 `lseg_kline run --year <来源年> --product <品种> --ric <RIC>`，带 `--backup-root` 和 `--replaced-log`，让交易状态按正确的交易所重新解码。
  2. `lseg_catalog build`。
  3. `lseg_catalog l2-sync`。
  4. `lseg_catalog ib-sync`。

## 2026-11-26 的结果

- `review/` 下共 1,599 个 RIC-年。
- 可判定的 876 个：按规则 1（`hrd_by_date`）判定 489 个，按规则 2（`root_follow`）判定 387 个。本研究的 16 个 CME 品种共 76 个，全部可判定：TN 2021–2023 年的 15 个由规则 1 判为 cbot，2026 年新挂牌的 61 个由规则 2 判定。
- 不能判定的 723 个，仍留在 `review/`：
  - 369 个：HRD 里同一时段就有两个交易所，比如 ICE Endex 和 ICE Europe 同时挂牌、COMEX 和 NYMEX；这需要按品种人工决定。
  - 327 个：不是标准的单月合约代码，比如 `NGLNDF0118`、`LSUSPOT`。
  - 27 个：前缀在别处从未出现过。
- 迁移演练：869 个 RIC-年、336,715 个文件可以直接链接；7 个 RIC-年只有派生文件冲突，已按上面的规则处理。
- 产物：`/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/artifacts/venue_review_20261126/`，包括 `venue_plan.csv`、迁移日志和 `review` 备份。

**执行结果（2026-11-26 UTC 07:18–10:55）：**

- **迁移：** 876 个 RIC-年全部搬完，共链接 338,483 个文件。
  - 7 个合约（ESU31 等）有 796 个派生文件与目标冲突，保留目标里的那份，`review` 里的已备份。
  - 第一轮迁移用的是不含派生冲突处理的旧编译，所以这 7 个是用部署版本补跑的。
  - `review/` 下剩下的 723 个 RIC-年，就是判不出来的那部分。
- **K 线重算**（部署版 `lseg_kline`，带备份和替换记录，产物在 `runtime/venue_kline_20261126/`）：
  - 875 个合约逐个用 `--ric` 重算，替换 13,920 个文件；
  - 184 个组各跑一次整组重算，另替换 11,546 个文件，其中：
    - 11,526 个是搬过的合约；
    - 12 个是组内其他合约补全被截短的尾日；
    - 8 个是 NQ 2026 年 4 个合约在 11-04、11-05 两天原来为空的 K 线（全天前向填充、状态 UNKNOWN），这次补上了真实成交。
  - 旧文件备份共 2.6 GB。
  - 抽查：TYH27、GCQ28、TNH2、TNZ3 的 K 线状态从全天 UNKNOWN 变为 TRADING / SCHEDULED_CLOSED，和同期正常目录里的合约一致。
- **索引：** `lseg_catalog build` 后，`directories` 里指向 `review/` 的只剩 724 行（判不出来的部分）。随后 `l2-sync --ric-years` 刷新了 479 个 L2 目录，没有一行指向不存在的目录。
- **迁移带来的后续修复：** 撞名的 RIC 现在会按年份落在不同交易所（共 76 个，例如 CFI2Z0：2020 年合约在 ice_europe，2030 年合约在 ice_endex）。两个以 RIC 为键的下游因此需要改：
  - `scripts/lseg/l2_exchange_map.py`：原来会因此报错退出。改为默认取最近一年的目录，`--year` 可以指定年份；同一年出现两个交易所仍然报错。映射行数和迁移前一样（42,620 行），变化只有 `review` 改到正确交易所，没有冲突。
  - `ib_kline_export`：原来会报 `ambiguous_exchange`，共 12 个有 IB 数据的 RIC。改为取最近一个来源年的交易所。

第二轮：迁移完成后，RS 前缀在 2023–2029 年有了 62 个 ice_us 合约作参照，于是 RS 2026 年又有 4 个 RIC-年（RSF9、RSU7、RSU8、RSX8）可以按规则 2 判定。同样处理：迁移 910 个文件，K 线重算没有产生替换（这个组里交易状态原本就按 ice_us 解码），然后重建 catalog、对这 4 个跑 `l2-sync`。现在 `review/` 下剩 719 个 RIC-年，全部判不出来。

复查后又补了三处（同日）：
- **IB 清单。** `runtime/ib_kline_export/ib_contracts.json` 每次运行只改写本次有新数据的合约，所以已经到期的 50 个合约，交易所一直停在 `review`，catalog 里有 72 条 `ib_directories` 指向已经不存在的目录。核实新目录下有 `kline_ib.parquet` 后改写了这 50 条，再跑 `lseg_catalog ib-sync`。现在 1,752 条里没有一条指向不存在的目录，指向 `review/` 的只剩 6 条（CFI2Z4/Z5/Z6，本身就判不出来）。
- **"已交付"的判定。** 核定表里有 721 个记成 `review` 的 RIC，在交付盘上一个文件都没有。原来的代码把"在核定表里"当成"已交付"，所以这些 RIC 以后有数据时不会套用规则 2。现在只在交付盘 `review/` 下真有这个 RIC 的目录时才算已交付。规则 2 判出的交易所和核定表不同时，写进 state 固定下来。
- **K 线引擎。** 读批次交易所映射时，原来会跳过核定表里已有的 RIC。现在核定表的值是 `review` 时不再跳过，否则 trade/quote 写到正确目录、K 线却仍写进 `review/`。

一次失误：在覆盖表写出之前试跑了 AULH27 的 K 线，结果在 `review/2026/AULH27` 下重新生成了 226 个文件。核实这些文件都是刚生成的、正确目录下都有对应文件之后，已经全部删除。重算脚本 `run_one.sh` 现在会在覆盖表不存在、或覆盖表里没有该 RIC 时拒绝运行。

## 2026-11-29 的修复：同代码旧合约把交易所钉进了 state

**现象：** 11-27 起 l2-daily 每天都失败。FFM29 那个问题修好之后，又在目录索引这一步报 `UNIQUE constraint failed: l2_directories.ric, utc_year`：同一个 RIC-年在 `review/` 和正确的交易所目录下都有 L2。

**两个原因：**

1. **11 月 L2 补交付用了迁移前的交易所映射。** 11-13..11-25 的 L2 由另一个会话手动补交付，用的 `runtime/l2_daily_nov/exchange_map.tsv` 是 11-26 07:18 生成的，比迁移（07:18–10:55）早，于是 139 个已经迁走的 RIC-年（TYH27、YMM27、GCQ28……）的 11 月 L2 又落进了 `review/2026/`。之后 l2-daily 用新映射把 11-21 以后的日子交付到了正确目录，同一个 RIC-年就分在了两处，其中 192 个日文件两边都有、字节相同。
2. **迁移按 RIC 钉 state，没看年份。** `venues-migrate` 把迁走的 RIC 写进 `state.venues`，而 state 是按 RIC（不分年份）决定新数据去哪的。CFI2Z6 的 2010/2011 合约迁到了 ice_europe，state 也随之变成 ice_europe；可是现在在交易的是同一代码的 2026 合约，它本身判不出来（HRD 同时列了 ice_europe 和 ice_endex）。于是 11-25 起 CFI2Z6、CFI2Z7 的 TAS、K 线和 L2 都写进了 `ice_europe/2026/`，之前的日子还在 `review/2026/`。同样被钉错的共 26 个 RIC（CFI2*、HRC*、RS*0），只有这两个还在交易，其余的后来的合约都已到期，没有产生错误数据。

**处理**（产物在 `artifacts/venue_repair_20261129/`，日志 `repair.jsonl`）：

- 代码：`venues-migrate` 只在迁移的年份就是该代码在交付盘上的最新年份时才钉 state（`venue_fix::latest_years`），否则在日志里记 `state_not_pinned`。已部署（`2044287`）。
- state：26 个错误的钉值去掉，回落到核定表的 `review`（清单 `state_unpinned.json`）。
- CFI2Z6/Z7 2026：
  - 搬文件：`ice_europe/2026/` 下的源文件（trade/quote/status 各 3 天、L2、kline_ib）用硬链接搬回 `review/2026/`，两边都有的 6 个 L2 字节相同，只删 ice_europe 那份。
  - 派生文件：派生的 K 线和交易状态共 1,228 个，备份后删除。
  - 防止再写错：覆盖表加 `(CFI2Z6|CFI2Z7, 2026, review, keep_review)`，并把 11-27/28/29 三个批次 `exchange_map.json` 里这两个合约改回 `review`，免得晚到补正时又写回 ice_europe。
  - K 线：用 `lseg_kline run --ric` 在 `review/2026/` 下重算（各 331 天，到 11-27）。
  - 线索：IB 合约清单里 CFI2Z6 的 `ib_exchange` 是 `ENDEX`，这是"它在 ice_endex"的一条线索；按规则没有据此改判，仍留在 `review`。
- 139 个只有 L2 的 RIC-年：按覆盖表里已有的交易所生成计划（`l2_plan.csv`），`venues-migrate --apply` 搬完：链接 911 个文件，192 个目标已有相同字节，没有冲突。
- 复查：现在每个年份都没有同一 RIC 同时在 `review/` 和其他目录下的情况。
- 之后：`lseg_catalog build`、`l2-sync`、IB 清单改回 `review` 并 `ib-sync`，再重跑 l2-daily（成功，交付到 11-28）。
- 修复前的 state、批次映射、覆盖表、IB 清单和派生文件的备份，核对无误后于 2026-11-29 删除；留下的是操作记录（`repair.jsonl`、`state_unpinned.json`、`l2_plan.csv`、`l2_journal/migrate.jsonl`）。

## 2026-11-30：迁移过交易所的合约、同一交易所的两个目录名（用户批准）

**查明：** 11-26 剩下的 719 个 RIC-年里，"HRD 同期两个交易所"的 369 个一个真正的双重挂牌都没有，HRD 的 `Change Date` 显示它们都是先后关系：

| 品种 | RIC-年 | 实际情况 |
| --- | ---: | --- |
| HRC（美国中西部热轧卷钢） | 243 | 2020-07-11 从 NYMEX（`NYM`）迁到 COMEX（`CMX`） |
| CFI2（ICE 欧盟碳排放配额 EUA） | 70 | 2021-06-05 从 ICE Futures Europe（`IEU`）迁到 ICE Endex（`EDX`），2021-06-07 起 ISIN 从 `GB…` 换成 `NLICE…` |
| RS（加拿大油菜籽） | 33 | 2018-07-28 从 ICE Canada（`ICA`）迁到 ICE US（`IUS`） |
| VX（VIX 期货） | 16 | 交易所代码一直是 `CBF`（Cboe Futures），部分 HRD 行的 MIC 是期权所的 `XCBO`，被分到了 `cboe` |
| IPC（墨西哥 IPC 指数） | 4 | Bolsa Mexico / MexDer 改名为 MexDer Futures，同一家交易所 |
| PA（钯金） | 3 | NYMEX；一条 LME 的错配记录（"CASH SEA-ALU"）用了同一个代码 |

**规则（`venue_fix.rs`，覆盖首个数据日的 HRD 版本有多个交易所时）：**

1. 交易所名先合并：`cboe` → `cfe`，`bmv` → `mexder`（`venue_fix::canonical`）。
2. 只保留当时在交易的那个合约的版本：到期日在"首个数据日之后最早的到期日"一年以内。同一代码相隔十年的另一个合约不算。剩一个交易所时记 `hrd_by_expiry`。
3. 仍有两个交易所：按各版本的 `Change Date` 排出时间线，得到每个数据日当时所在的交易所，整个 RIC-年归数据天数多的一边；平局归迁入的一边。记 `hrd_change_date`，依据里写迁移日期和两边的天数。时间线来回切换的不判，仍留 `review`。

**结果：** 369 个全部判定，迁移链接 211,956 个文件，没有冲突（产物在 `artifacts/venue_review_20261130/`）。

- 跨迁移日的 69 个 RIC-年按天数归属：HRC 2020 的 42 个归 nymex，CFI2 2021 的 13 个归 ice_endex、2 个归 ice_europe，RS 2018 的 8 个归 ice_canada、3 个归 ice_us。
- CFI2Z6/Z7 的 2026 合约归 ice_endex（11-29 的 `keep_review` 覆盖行被新判定取代），批次映射和 IB 清单同步改为 ice_endex。
- 只按最新年份钉 state 的保护生效：有 286 个 RIC-年记为 `state_not_pinned`。
- 迁移后对 369 个合约逐个重算 K 线，再跑 catalog、`l2-sync`、`ib-sync`。

**仍留在 `review/` 的 350 个：**

- NGLND（302 个 RIC、324 个 RIC-年，2017–2018）：ICE 英国 NBP 天然气日合约（ICE Futures Europe）。HRD 里这些 RIC 的行全是空的，品种的其他行都是 `IEU`。目录里只有交易状态文件，没有成交。
- RA（23 个，2026-06 起）：静态 HRD 在 06-06 提取，没有收录；IB 也没有。
- LSUSPOT（2 个）、GIFV4_TMP（1 个）：非期货代码，只有交易状态或 3 天 L2。
- `cboe/` 下另有 8 个已交付的 VX RIC-年（7 个 2017 年只有 K 线，1 个 `VXU2:VE` 只有交易状态），不在 `review/`，要搬到 `cfe/` 需另做。

## 2026-11-30：迁移过交易所的合约、同一交易所两个目录名、人工判定（用户批准）

还留在 `review/` 的 719 个 RIC-年，按原因分三类，处理如下。产物在 `artifacts/venue_review_20261130/`。

### 1. HRD 显示"同期两个交易所"的 369 个：其实是先后迁移

按 HRD 每个版本的 `Change Date` 逐个核对后，没有一个是真正的同期双重挂牌：

| 品种 | RIC-年 | 实际情况（HRD `Change Date`） |
| --- | ---: | --- |
| HRC（美国中西部热轧卷钢） | 243 | 2020-07-11 交易所代码 NYM → CMX，从 NYMEX 迁到 COMEX |
| CFI2（ICE 欧盟碳排放配额 EUA） | 70 | 2021-06-05 IEU → EDX、2021-06-07 ISIN 从 GB 换成 NL：从 ICE Futures Europe 迁到 ICE Endex |
| RS（加拿大油菜籽） | 33 | 2018-07-28 ICA → IUS，从 ICE Canada 迁到 ICE US |
| VX（VIX 期货） | 16 | 交易所代码一直是 CBF（Cboe 期货交易所），部分行的 MIC 填成了期权交易所 XCBO |
| IPC（墨西哥 IPC 指数） | 4 | 同一家交易所改名（Bolsa Mexico / MexDer → MexDer Futures） |
| PA（钯金） | 3 | NYMEX；同代码有一条 LME 的错配记录（"CASH SEA-ALU"，到期日是 2020 年） |

新增规则（`venue_fix::by_change_date`，`venue_fix::canonical`）：

- 同一交易所的两个目录名先合并：`cboe` → `cfe`，`bmv` → `mexder`。
- 覆盖首个数据日的版本有多个交易所时，只看当时在交易的那个合约（到期日在"首个数据日之后最早的到期日"一年以内；同代码十年后的合约不算），只剩一个交易所 → `hrd_by_expiry`。
- 仍有两个交易所：按 `Change Date` 排出时间线，得出每个数据日当时所在的交易所，RIC-年归数据天数多的那一边（`hrd_change_date`，平局归后一个交易所）。时间线来回切换的仍留 `review`。
- 跨迁移日的 RIC-年共 69 个。例如 CFI2Z6 2021：迁移前 133 天、之后 179 天，归 ice_endex；CFI2M1 2021：合约 6 月到期，迁移后只有 28 天，归 ice_europe；HRC 2020 的 42 个都归 nymex（7-11 之前的天数多）。

结果：369 个全部判定，`venues-migrate --apply` 链接 211,956 个文件，没有冲突（UTC 00:54–02:44）。state 只给每个代码最新的那一年钉交易所，更早年份的 286 个按 11-29 的修复记 `state_not_pinned`。CFI2Z6/Z7 2026 由此归到 ice_endex，11-29 临时加的 `keep_review` 覆盖行被新行替换；三个批次映射（11-27/28/29）和 IB 清单（CFI2Z4/Z5/Z6）也相应改成 ice_endex（IB 的记录本来就是 `ECF` / `ENDEX`）。

### 2. 人工判定的 347 个（`manual_plan.csv`，规则 `manual_evidence`）

- **RA（23 个，2026 年新品种）→ `cme`：** CME 南非兰特期货。HRD（2026-06-06 提取）和 IB 都没有，依据来自日包 TAS：
  - 价格 0.0565–0.0573 美元/兰特，报价全是 0.000025（CME 兰特期货最小变动）的整数倍；
  - GMT 偏移 −6（芝加哥），一天交易约 23 小时；
  - 2026-11-27（感恩节后周五）结算价在 12:12 CT 发布，和 CME 当天提前收盘一致；
  - 其余 CME 外汇（URO、JY、AD、BP、CD、SF）都在 `cme/`。

  state 已改成 `cme`，以后的新数据直接进 `cme/`。
- **NGLND（324 个，2017–2018）→ `ice_europe`：** ICE 英国 NBP 天然气日合约。这些 RIC 自己的 HRD 行是空的，但品种 NGLND 所有有交易所的 HRD 行都是 IEU（"NATGS DLY" / "ICE UK NBP NATURAL GAS"，GBp，每手 1,000）。目录里只有交易状态文件，没有成交。

迁移链接 27,939 个文件，没有冲突。

### 3. `cboe/` 并入 `cfe/`

`cboe/` 下的 8 个 RIC-年（VX02F7、VX04F7、VX05G7、VX06G7、VX08G7、VXF7、VXG7 的 2017 年，VXU2:VE 的 2011 年）都是 VIX 期货，只有 K 线或交易状态文件。用硬链接搬到 `cfe/`（201 个文件，日志 `vx_cboe_to_cfe.jsonl`），覆盖表加 `alias_cfe` 行，`cboe/` 目录已删除。核定表（`tas_status_20261109/plan.json`）里它们仍记为 `cboe`，由覆盖表最后生效。

### 4. 仍留在 `review/` 的 3 个（用户决定不处理，2026-11-30）

- `LSUSPOT` 2010、2011：只有交易状态文件，没有成交；不是期货合约代码，HRD 没有可用的交易所。
- `GIFV4_TMP` 2024：只有 3 天 L2，没有 TAS 成交；是临时代码（`_TMP`），HRD 没有记录。

### 之后

K 线逐个重算（724 个作业，带 `--backup-root` 和 `--replaced-log`，脚本 `runtime/venue_kline_20261130/run_all2.sh`，结果 `results2.txt`），然后 `lseg_catalog build`、`l2-sync`（`all_ric_years.tsv`，724 个 RIC-年）和 `ib-sync`。

**补救（2026-12-19）：** 上面 724 个逐个 `--ric` 重算，对"这批源里没有成交、只有交易状态"的 RIC 实际上什么也没做：这类 RIC 的状态文件只由整组运行写（`missing_status::group_status`），`--ric` 运行照样退出 0、报 OK。后果：
- 12-01 的 `lseg-daily` 在 RA 组抽样核对时失败（`sample status value mismatch: action`）；当天 04:58 已对 2026 RA 整组重算（`runtime/fix_ra_20261201/`，替换 2,232 个状态文件），之后 `lseg-daily` 一直停用。
- 同一轮的其他组没人补。2026-12-19 对 11-30 这一轮的 46 个组各跑一次整组重算（部署版，带备份和替换记录，`runtime/venue_group_20261219/`，46 组全部成功）：替换 20,164 个文件，其中 20,158 个 `session_status.parquet`（HRC 2010–2021 占绝大多数，其余是 IPC 2 个、VX 4 个），6 个 `kline.parquet`（IPCU1 2 个、VX 2017 年 4 个）。替换内容是迁移前按 `review` 解码留下的 `UNKNOWN` / `UNCLASSIFIED` 变成按正确交易所解码的 `TRADING` / `PRE_OPEN` / `CLOSE` 等；2026 RA 0 个（12-01 已修）。旧文件备份 159 MB。
- 工具已改（`edf945b`）：`--ric` 遇到这批源里没有成交分钟的 RIC 直接报错，提示改用整组运行。以后迁移交易所后，**一律跑整组重算**。
- 同一天另修了 `l2-daily`：11-30 它在 RA 迁走之前把 RAH27/RAZ26 的 L2 交付到了 `review/`，`l2-sync` 因同一 RIC-年在两个目录而失败；`l2_exchange_map.py` 现在也读 `venue_overrides.csv`（`1d254e5`）。

另：11-30 有两个会话同时在做这件事（同一段对话在两个终端里跑）。另一个会话在 02:45 改了 IB 清单和批次映射，并跑了 `l2-sync`/`ib-sync`，核对无误；它准备的 K 线重算在开始前就停掉了，没有写任何文件。
