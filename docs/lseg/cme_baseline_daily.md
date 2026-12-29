# CME 底表每日更新（cme-baseline-daily）

`scripts/lseg/cme_baseline_daily.py`，由 `market-replay-server` 在 `l2-daily` 之后排程，更新 `lseg_data/baseline_data_{1min,5min,15min,1h,1day}` 及其 `_hfq`。口径见 AGENTS.md「CME 53 品种底表唯一口径」和 [../cme_roll.md](../cme_roll.md)。

## 哪些天会处理

- 交易日 D 用到 UTC 日 D−1 和 D。两天的 L1（`runtime/lseg_daily/state.json` 的 `delivered`）和 L2（`runtime/l2_daily/done.tsv`）都交付了才处理 D。
- 每个品种停在第一个没到齐的交易日，文件到了自动往后补；不跳过，也不写残缺文件。停了超过 7 天推一次钉钉。
- 元旦、耶稣受难日、圣诞节全天休市，缺数据不算没到齐。
- 上游确定不会再补的源文件，登记到 `data/cme_roll/accepted_source_gaps.csv`（`product,utc_day,layer,reason`，layer 为 `l1` 或 `l2`），任务就会越过它。D 当天的 L1 被登记时，不生成 D 的文件（否则只有约 1 小时）；D+1 照常生成，但缺开盘后的约 1 小时。**登记前要用户同意。**
- `IBV`、`JKM`、`PHC`、`TPY`、`ZP` 已没有可用主力，不更新。

## 步骤

1. `cme_roll_indicators --since`：只重算最近几天的指标。
2. `cme-roll-build --end D --keep-history`：整段重算主力。已发布日期的 `long_contract` 有任何变化就拒绝写入，推钉钉，等人确认；该品种的复权停更，原生底表照常。
3. 跨月时先用完整的上月重算大小单阈值（`size_thresholds/dominant_by_day/<YYYYMM>`）。平时一律 `--no-write-thresholds`，否则会用不完整的月份覆盖下月阈值。一次调用不跨月，原因相同。
4. `cme_baseline_lseg` 写合约级 1min 到 `_staging/`，再用 `cme_aggregate_baseline` 出 4 个粗频。
5. 核对：成交最大的合约分钟数低于平常的 15%（感恩节次日农产品只有 216/1055 分钟，属正常），或没有盘口的分钟比平常多出一成，就不发布，该品种停在这天前并推钉钉。通过后改名发布。
6. `cme-roll-hfq-offsets` → `cme_baseline_hfq_1min` → 粗频。D 的主力只用 D 开盘前已发布的数据，所以复权和原生同一天完成。

状态在 `runtime/cme_baseline_daily/state.json`：各品种原生、复权的最后完成日和已重算的阈值月份。`run --dry-run` 只看哪些天到齐。

## 主力规则的末尾日历（2026-12-26 修正）

强平日要从期限往回数交易日，日历取自已发布的 OI，只到最新一天。整段回算时后面的日期都在，没有问题；每天增量跑时，期限前几天的日期还不在日历里，强平和软窗口会晚触发，第二天历史就变了。现在日历包含推算的交易日，见下节。

## 交易日历（2026-12-29，用户同意）

`calendar::trade_dates`：从品种第一天有 OI 起，所有 Globex 营业日（周一到周五，去掉 CME 休市日）都是交易日，另加有新 OI 的假日。原来只认“OI 合计和前一天不同”的日子，会漏掉两类普通交易日，这些天有原生底表却没有主力和复权：

- 上游没有持仓量（ES、NQ、DM 的 2026-12-03，拿不到）；
- 合计碰巧没变（HRC、PL）或持仓确实没变（PLZ、ALI 等成交少的品种）。

拿不到当天持仓量时，沿用决策时刻前最近一次发布的值，日志记 `regular days without new OI`，不告警。假日没有分钟数据只记日志，也不告警。

## 2026-12-26 的历史修正（用户同意）

- **主力：** GC、SI、BTC 11-23 至 11-25，BR 11-27（末尾日历问题）；FC 2023-09-25 至 10-17 由 10 月合约改为 11 月合约（12-01 算主力时用的期限表随后又更新过）。
- **底表：** 重做上述日期的复权；FC 2023-09-25 以后的复权因累计偏移变化全部重做；FC 2023 年 10、11 月阈值和原生底表的大小单重算。
- FC 的原生底表用特殊成交拆分前的原文件重算（历史日期不套用新的拆分标准），除 12 个大小单列外逐值不变。
- 改前的主力、偏移和阈值记录在 `runtime/cme_roll_history_fix_20261226/`。
