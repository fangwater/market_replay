# 美股盘后服务

`usstock-replay-server` 是独立的 PM2 应用，使用现有 IB 只读连接，从 `ib_data.minute_data_stock` 归档美股和 ETF。证券以 IB `con_id` 为主键，同 ticker 的不同合约分别保留。产物含 IB 原始 OHLCV，`volume` 保留源表数值与单位。 [生产配置](../config/usstock_replay_server.toml)

## 底表

输出根为 `/mnt/hdd-raid5-72t/liang_torch/usstock_data/ib_baseline`。每个纽约交易日目录 `YYYYMMDD/` 内有 `baseline_data_{1min,5min,15min,1h,1day}.parquet` 和 `manifest.json`。清单记录来源、开收盘、合约数、分钟完整的合约数、拒收行数、各频率行数和文件 SHA-256。交易日目录链接在五份文件和清单写全后一起切换。读者需要在一次读取中跨频率固定版本时，先解析交易日目录的实际路径，再打开该路径下的文件。

- `ts`、`end_ts` 是 UTC Unix 秒，分别为首个源分钟的起点和末个源分钟的结束。`source_minutes` 是实际参与聚合的分钟数。
- 用 NYSE 日历限定常规交易时段，覆盖美国夏令时、休市和提前收盘。盘中按连续源分钟从段首切频率，缺分钟断段，末尾短 bar 保留。日线按同一交易日的全部有效分钟直接聚合。
- 聚合取首开、最高、最低、末收和成交量求和。有效 IB 源分钟原样进入 1 分钟表，非法时间或 OHLCV 行计入清单的拒收数，缺分钟留缺。
- 交易日收盘四小时后进入处理范围。服务每 15 分钟找一次待处理日，新交易日到期时重读最近三个交易日以纳入晚到或修订。源表当天完全无数据时继续等待。相同内容重复运行复用已有版本。

## 运行

从本仓库发布已提交版本。美股使用独立发布目录和 Python 虚拟环境。

```bash
bash scripts/deploy-usstock-release.sh <commit>
pm2 start deploy/pm2/usstock-replay-server.config.cjs
pm2 save
curl --noproxy '*' -fsS http://127.0.0.1:18314/status
```

升级后用 `pm2 restart usstock-replay-server`。状态接口返回应发布交易日、已发布最新日、缺日和最近运行时间。首次上线从配置的 `start_date` 处理。需要按日补跑时使用同一发布版本与配置，写入锁会将补跑与自动任务串行化。

```bash
USSTOCK_DEPLOY=/mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy
"$USSTOCK_DEPLOY/venv/bin/python" "$USSTOCK_DEPLOY/current/scripts/usstock_replay_server.py" \
  --config config/usstock_replay_server.toml backfill --start 2026-12-01 --end 2026-12-07
```
