# IBKR 实物交割期限与经纪商强平时间（`ibkr-delivery-daily`）

每日从盈透证券公开接口 `https://www.interactivebrokers.com/webrest/futures/physicaldelivery` 同步全球 19 家交易所的实物交割期货合约截止时刻与盈透多/空强制平仓时刻，归档原始快照，并写入 PostgreSQL `market_metadata.cme_roll`。

## 1. 组件与文件

- 核心实现：[`crates/cme/cme_roll/src/ibkr_delivery.rs`](../crates/cme/cme_roll/src/ibkr_delivery.rs)
- 同步二进制：`ibkr-delivery-sync`（[`crates/cme/cme_roll/src/bin/ibkr_delivery_sync.rs`](../crates/cme/cme_roll/src/bin/ibkr_delivery_sync.rs)）
- 建表 SQL：[`crates/cme/cme_roll/sql/ibkr_physical_delivery.sql`](../crates/cme/cme_roll/sql/ibkr_physical_delivery.sql)
- IBKR ↔ LSEG 品种映射表：[`data/cme_roll/ibkr_product_map.csv`](../data/cme_roll/ibkr_product_map.csv)（65 个已核实实物交割品种）
- 定时调度：[`config/market_replay.toml`](../config/market_replay.toml) 中的任务 `ibkr-delivery-daily`（每日上海时间 `00:30` = UTC `16:30`，位于 IBKR 每日 UTC `15:00` 刷新之后）
- 数据看板：看板（路径由 [`config/market_replay.toml`](../config/market_replay.toml) 推出） 只读读取 `state.json`，在首页“任务进度”显示 `ibkr-delivery-daily` 的数据日期
- 运行目录（NVMe）：`/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/runtime/ibkr_delivery/`
  - `snapshots/<YYYYMMDD>/<YYYYMMDDTHHMMSSZ>_<sha12>.json`：不可变原始响应快照
  - `state.json`：最近一次同步摘要

## 2. PostgreSQL 表结构（`market_metadata.cme_roll`）

1. `cme_roll.ibkr_delivery_sync_runs`：每次同步的审计记录（原始 SHA-256、快照路径、合约数、新增/修订/下线数、对账结果）。
2. `cme_roll.ibkr_physical_delivery_versions`：按 `(conid, record_hash)` 增量版本化保存所有历史观测：
   - 同一合约未变化时只刷新 `last_seen_utc`；
   - 任意字段（截止/强平时刻、强平提前量、现金账户标志等）变化时自动生成新版本并将旧版本置为 `is_latest = false`；
   - 合约到期从 IBKR 在市列表消失后，保留历史行并将 `active_in_latest_sync = false`。
3. `cme_roll.contract_deadlines`：按三分法第二层“账户持仓截止时间”规范化的查询表，主键 `(conid, constraint_kind, direction, source)`：
   - `constraint_kind`：`exchange_cutoff`（交易所截止）或 `broker_liquidation`（经纪商强平）
   - `direction`：`long` 或 `short`
   - `source`：`ibkr_physicaldelivery`（后续规则公式或交易所官方 API 可写入同一张表并区分 `source`）
   - 同时保留交易所当地时刻 `deadline_local`、IANA 时区 `timezone` 和换算后的 `deadline_utc`（夏令时回拨重叠时刻保守取较早时刻；未知交易所时区留 `NULL`，不猜测）。

## 3. 口径与注意事项

- **时区映射**：按 IBKR 页面脚注，所有时刻均为交易所当地时间；已核实 19 家交易所（`CBOT`/`CME` → `America/Chicago`，`COMEX`/`NYMEX`/`NYBOT`/`ICEUS` → `America/New_York`，`EUREX` → `Europe/Berlin`，`ENDEX` → `Europe/Amsterdam`，`MATIF` → `Europe/Paris`，`ICEEU`/`ICEEUSOFT`/`IPE` → `Europe/London`，`CDE` → `America/Toronto`，`OSE.JPN` → `Asia/Tokyo`，`BURSAMY` → `Asia/Kuala_Lumpur`，`KSE` → `Asia/Seoul`，`SGX` → `Asia/Singapore`，`HKFE` → `Asia/Hong_Kong`，`MEXDER` → `America/Mexico_City`）。如出现新交易所则保留 `NULL` 并触发钉钉提醒。
- **自动对账**：每次同步自动与 [`data/cme_roll/risk_days.csv`](../data/cme_roll/risk_days.csv) 逐合约核对；若出现日期不一致，仍落盘记录但发出钉钉告警并返回非零退出码。
- **非 CME 交易所空头截止口径**：在部分非 CME 交易所（例如 ICE US 可可 `CC`），IBKR 会把 `shortFutCallsLongPutsCutOff` 也设为更早的首次通知日；它作为多/空风控红线安全保守，但不等同于交易所的最后交易日。
- **钉钉策略**：正常无修订的每日同步保持静默；仅在**失败、与 `risk_days.csv` 对账不一致、出现未映射交易所、或已有合约期限被 IBKR 修订**时发钉钉。

## 4. 常用查询与手动运行

查询某个 LSEG 品种各合约多空最早截止时间（UTC 与当地时刻）：

```sql
SELECT lseg_exchange_dir, lseg_product, contract_month, direction,
       constraint_kind, deadline_local, timezone, deadline_utc, cash_accounts_only
FROM cme_roll.contract_deadlines
WHERE lseg_product = 'TY' AND active_in_latest_sync
ORDER BY contract_month, direction, deadline_utc;
```

## 5. 三分法架构与历史期限回补（`cme-deadlines-backfill`）

`crates/cme/cme_roll` 已按“三分法”拆成三层：

1. **层 1 — 市场主力判定（`rule::RuleConfig::market_v2` / `Engine::decide_market`）**
   - 三指标（OI、成交量、L2 深度）几何平均 > 1.1 倍、只往远月换，**不再耦合期限保护，也不需要 `RiskTable`**，可直接扩展到全部 188+ 品种。
2. **层 2 — 账户持仓截止时间（`deadlines::resolve_account_deadline` + `cme_roll.contract_deadlines`）**
   - 按 `(conid, constraint_kind, direction, source)` 统一存储多源期限：
     - `source = 'ibkr_physicaldelivery'`：在市与未来合约（含交易所截止 + 盈透多空强平精确时刻，每日由 `ibkr-delivery-daily` 自动更新）；
     - `source = 'exchange_rule'`：由 `cme-deadlines-backfill`（[`deadline_rules.rs`](../crates/cme/cme_roll/src/deadline_rules.rs)）按交易所确定性公式回补的 2020–2027 历史实物交割期限（**硬门禁**：必须与 PostgreSQL 内所有在市 IBKR 合约做到**日期与分钟 100% 精确一致**且与 `risk_days.csv` 零冲突，才允许写库）；
     - `source = 'hrd_ltd'`：由 `cme-deadlines-backfill` 从 LSEG `hrd.csv` 回补的纯现金交割品种 `Last Trading Day`（已验证停盘时刻如 CME 股指 `08:30 America/Chicago` 标为 `time_precision = 'minute'`；其余未核对具体停盘分钟的显式标为 `time_precision = 'date_only'`，绝不编造时刻）。
   - `resolve_account_deadline` 按账户策略（如保证金 vs 现金/IRA、是否启用经纪商强平）与持仓方向（`long` / `short`）自动取最早生效约束。
3. **层 3 — 策略实际退出时间（`deadlines::resolve_strategy_action`）**
   - 在账户截止时间之前预留 `buffer_sessions` 个完整交易时段（默认 `1`）；到达退出日时，若层 1 已切到期限安全的新主力则 `Roll`，否则必须发出 `Flatten`（先平仓、空仓，不得继续持有）；缺少层 2 期限数据的合约返回 `BlockedMissingDeadline`，绝不猜测。

运行历史期限核验与回补：

```bash
/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin/cme-deadlines-backfill --strict
```

## BTC 近月到期日（2026-12-29）

静态 HRD（2026-06 提取）里没有 BTC 2027 年的非季月合约，期限表因此缺 1、2 月，主力在 2026-12-23 平仓后无法换到已占持仓 87% 的 1 月合约。

- **规则（`deadline_rules::CASH_RULES`）：** 合约月最后一个周五，遇 CME 休市日提前到前一个营业日。只补 HRD 缺的月份，来源记 `exchange_rule`；必须和 HRD 已有的 BTC 日期全部一致才启用（2020–2027 共 88 个，0 个不一致）。
- **依据：** [CME Bitcoin 合约细则](https://www.cmegroup.com/markets/cryptocurrencies/bitcoin/bitcoin/specs)。假日条款有“伦敦或美国任一休市即提前”和“两地都休市才提前”两种写法，HRD 的 2025-12-26（仅伦敦休市）未提前，规则按后者；2027 年所补月份的到期日两地都不休市，两种写法结果相同。
- **补写：** `cme-deadlines-backfill --products BTC`。它是手动工具，默认只到 2027 年；2028 年 1 月合约成为候选之前（2027-12 之前）要用 `--to-year 2028` 再跑一次。
- **影响：** BTC 主力 2026-12-21 起改为 2027-01，12-21 至 12-24 的复权已重做；改前记录在 `runtime/btc_deadline_fix_20261229/`。
