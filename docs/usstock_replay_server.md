# 美股 LSEG 逐笔盘后服务

`usstock-replay-server` 是独立的 PM2 应用，从公司内网 `stock_daily/normalised/{RIC}/{RIC}_YYYY-MM-DD_tick.csv.gz` 读取 LSEG 美股和 ETF 逐笔。服务以文件里的 `#RIC` 校验证券身份，以 `Date-Time` 的 UTC 时间归属纽约常规交易时段。 [生产配置](../config/usstock_replay_server.toml)

## 底表

输出根为 `/mnt/hdd-raid5-72t/liang_torch/usstock_data/lseg_tas_baseline`。按 `baseline_data_{1min,5min,15min,1h,1day}/{venue}/{RIC}/YYYYMMDD.parquet` 读取各频率的非 RAW 底表，`venue` 表示 RIC 市场。各入口用相对链接指向同一证券日分区，源修订发布后随该分区一起更新。

`{venue}/{RIC}/YYYYMMDD/` 包含五份 Parquet 和 `manifest.json`。清单记录源 URL、HTTP 指纹、gzip SHA-256、逐笔处理计数、五份文件行数和 SHA-256。证券日目录链接在五份文件和清单写全后切换。跨频率读取同一快照时，先解析证券日目录的实际路径，再打开该路径下的文件。

- 分钟表从 RTH 内带正价量的 `Trade` 行计算 OHLC、成交量、成交额、成交笔数和 VWAP。同时间戳依源行顺序决定开收价。清单单独计数更正消息，量价按源成交打印口径发布。
- `ts` 为首个组成分钟的 UTC Unix 秒，`n_seconds` 是实际参与聚合的分钟数乘以 60。有源行情但无有效成交的分钟保留，量额笔数为零，OHLC 和 VWAP 为空。整分钟没有源行情才留缺并断段。盘中从连续段首切分，末尾短 bar 保留。日线从同一交易日的有效分钟直接聚合。NYSE 日历定义夏令时、休市和提前收盘。
- 服务每 15 分钟扫描一次日包目录，处理新增和修订文件。最近三个有源文件的交易日额外复查 HTTP 指纹。按已出现的 RIC 单独发布，状态接口分别显示源目录 RIC 数、最近交易日可用文件数和已发布数。历史 LSEG RAW FID 底表和 Nasdaq 单场所历史底表有各自的路径与字段口径。

## 运行

从本仓库的提交发布，使用独立发布目录和 Python 虚拟环境。

```bash
bash scripts/deploy-usstock-release.sh <commit>
pm2 start deploy/pm2/usstock-replay-server.config.cjs
pm2 save
curl --noproxy '*' -fsS http://127.0.0.1:18314/status
```

升级后用 `pm2 restart usstock-replay-server`。自动扫描从配置的 `start_date` 开始。补跑用同一发布版本与配置，`--ric` 可以重复指定，省略时覆盖源目录的 RIC。写入锁避免自动任务和补跑同时修改证券日分区。

```bash
USSTOCK_DEPLOY=/mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy
"$USSTOCK_DEPLOY/venv/bin/python" "$USSTOCK_DEPLOY/current/scripts/usstock_replay_server.py" \
  --config config/usstock_replay_server.toml backfill --start 2026-11-16 --end 2026-11-16 --ric AAPL.O
```
