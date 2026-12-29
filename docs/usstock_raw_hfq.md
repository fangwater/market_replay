# 美股 RAW HFQ

`usstock-replay-server` 在 RAW 底表更新之后接着更新 HFQ（`scripts/usstock_raw_hfq.py`，因子规则在 `scripts/usstock_actions.py`）。

| 频率 | 目录（`/mnt/hdd-raid5-72t/liang_torch/usstock_data` 下） |
|---|---|
| 1min | `baseline_data_1min_hfq_raw/<venue>/<RIC>/YYYYMMDD.parquet` |
| 1h | `baseline_data_1h_hfq_raw/...` |
| 1day | `baseline_data_1day_hfq_raw/...` |

文件与 `baseline_data_1m_raw` 一一对应，包括上市前没有成交的占位日。5min / 15min、`baseline_factor_*`、`ylabel_*` 不在更新范围内（2026-12-29 用户确定）。

## 口径

- 最新价格不动，向前调整历史：价格乘除权日之后全部事件的累计价格因子，股数乘累计数量因子，金额乘两者之积。除权日 09:30（纽约）起不再含该次调整。
- **有新的分红或拆股，那只证券的全部历史都会重写。** 没有新事件时只处理新增或有变化的 RAW 日文件。
- 价格因子以 Yahoo 日线为准：分红取 `Adj Close / Close` 在除权日前后的跳变，拆股取比例。
- LSEG 公司行为文件（COR-STND，目前更新到 2026-08-14）决定成交量因子，并且必须与 Yahoo 一致（相差不超过 0.1%）。这一天以后的 LSEG 记录只是预告，不使用，事件只有 Yahoo 一个来源。

## 什么情况会停下来等人确认

只停那一只，已发布的文件保持原样，其余照常更新，钉钉推一次：

- LSEG 与 Yahoo 的事件或因子对不上；分红与本地收盘价算出的因子对不上。
- LSEG 覆盖日以后，Yahoo 记了一个不是整数比的“拆股”（如 1281:1000，通常是业务剥离，成交量不应调整）。
- 本地最后成交价与 Yahoo 当日收盘价相差超过 5%（漏了拆股或日期错位）。
- 同一天既分红又拆股；已发布的事件从 Yahoo 消失；Yahoo 的证券类型、币种、代码不符。
- `SPCX.O` 出现任何事件：这个代码 2026-06-12 以前是另一只 ETF，之后是 SpaceX，事件不能套到以前的文件。

人工确认拆股的系数写进 `data/usstock/reviewed_actions.csv`（`ric,day,price_factor,volume_factor,reason`），下一轮自动采用。Yahoo 下载失败会自动重试，连续一天不成功才推送。

## 记录与手工运行

- 状态：`http://127.0.0.1:18314/status` 的 `raw.hfq`；进度账本是 `runtime/usstock_raw_daily/hfq_state.json`（每个输入文件的大小与修改时间、已发布的因子）。
- 因子与核对结果：PostgreSQL `public.adjustment_factor_us_equities_raw`、`public.adjustment_factor_us_equities_source_audit_raw`。
- Yahoo 原始响应：`raw_data/YAHOO/chart_1d/<RIC>.json`，经本机代理下载，请求里只有证券代码。

```bash
PY=/mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy/venv/bin/python
$PY /mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy/current/scripts/usstock_raw_hfq.py \
  --config config/market_replay.toml run                      # 全部；--ric AAPL.O 只跑一只
```
