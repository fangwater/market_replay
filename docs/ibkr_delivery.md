# IBKR 实物交割期限与经纪商强平时间（`ibkr-delivery-daily`）

每日从盈透证券公开接口 `https://www.interactivebrokers.com/webrest/futures/physicaldelivery` 同步全球 19 家交易所的实物交割期货合约截止时刻与盈透多/空强制平仓时刻，归档原始快照，并写入 PostgreSQL `market_metadata.cme_roll`。

## 1. 组件与文件

- 核心实现：[`crates/cme/cme_roll/src/ibkr_delivery.rs`](../crates/cme/cme_roll/src/ibkr_delivery.rs)
- 同步二进制：`ibkr-delivery-sync`（[`crates/cme/cme_roll/src/bin/ibkr_delivery_sync.rs`](../crates/cme/cme_roll/src/bin/ibkr_delivery_sync.rs)）
- 建表 SQL：[`crates/cme/cme_roll/sql/ibkr_physical_delivery.sql`](../crates/cme/cme_roll/sql/ibkr_physical_delivery.sql)
- IBKR ↔ LSEG 品种映射表：[`config/cme_roll/ibkr_product_map.csv`](../config/cme_roll/ibkr_product_map.csv)（65 个已核实实物交割品种）
- 定时调度：[`config/market_replay_server.toml`](../config/market_replay_server.toml) 中的任务 `ibkr-delivery-daily`（每日上海时间 `00:30` = UTC `16:30`，位于 IBKR 每日 UTC `15:00` 刷新之后）
- 数据看板：[`config/data_dashboard.toml`](../config/data_dashboard.toml) `[ib].delivery_state` 只读读取 `state.json`，在首页“任务进度”显示 `ibkr-delivery-daily` 的数据日期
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
- **自动对账**：每次同步自动与 [`config/cme_roll/risk_days.csv`](../config/cme_roll/risk_days.csv) 逐合约核对；若出现日期不一致，仍落盘记录但发出钉钉告警并返回非零退出码。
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

手动试跑（不写库）：

```bash
/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin/ibkr-delivery-sync --dry-run --no-dingtalk
```
