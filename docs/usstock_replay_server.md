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

## RAW 底表日更

RAW 底表在 `usstock_data` 下：`backtest_1s_raw`、`baseline_data_1m_raw`（含大小单），以及 `baseline_data_{5min,15min,1h,1day}_raw`。它们从 LSEG RAW 原始消息经 RocksDB 回放后导出，和上面的 normalised 底表口径不同。HFQ、ylabel、因子不随日更更新。配置见 [usstock_raw_daily.toml](../config/usstock_raw_daily.toml)，代码见 `scripts/usstock_raw_daily.py`。

- **源**：DataMart `lseg_waipan_stock_data_daily` 的 `stock_daily/raw/<RIC>/<RIC>_<UTC日>_raw.csv.gz`，81 个 RIC，2026-08-14 起；之前用采购的整包。日包比整包多一列始终为空的 `Alias Underlying RIC`，sharder 读入时去掉，非空就报错。
- **镜像**：日包只读镜像到 `raw_data/stock_daily_raw/`，旁边的 `.fingerprint.json` 记录 HTTP 指纹和 sha256；源端修订时重新下载。
- **RocksDB 分期**：每个自然月一个库，`usstock_raw_rocksdb/<月初>_<下月初>`。下个月的大小单阈值取上个月的完整样本，所以分期不能从月中切开。2026-07、2026-08 是一个期间 `2026-07-01_2026-09-01`，由历史整包和 08-14 起的日包合成，之后每月一个库。
- **就绪**：一个 UTC 日的 81 个 RIC 都到齐才算就绪；到齐不了的，3 天后按已有的处理，缺的 RIC 记在状态里。gzip 损坏的源文件隔离、不入库，对应的 RIC-交易日不导出（不写无成交占位），源端重新发布后自动重下重做。
- **当月（临时版）**：每个新交易日 D 用 UTC 日 D-1 和 D 两个文件建一个小库（开盘盘口最多回看 24 小时，所以带上前一天），只导出 D 并聚合粗频，之后删掉小库。不做全库校验。大小单阈值只取上个月整月库（`--size-reference-only`），不会被小库里混入的上月最后一天污染。约 10–15 分钟/日。
- **完结月份（最终版）**：一个月的每个 UTC 日都就绪后，建整月库（新库在 `_building/` 建好、通过全库校验后再替换），从整月库重导全月并重新聚合，覆盖临时版。约 3 小时/月。下个月的交易日要等这个整月库建好才导出。
- **修订**：源文件指纹变了，完结月份重建整月；当月只重做读到该文件的交易日（D 和 D+1）。
- **发布**：先导出到 `usstock_data/_staging/`，逐个 RIC-交易日核对 parquet 和 manifest 齐全，再逐文件 rename 进正式目录。
- **写入锁**：服务线程和手工命令共用 `runtime_root/.writer.lock`，同一时间只有一个写入者。
- **服务开关**：在 `usstock_replay_server.toml` 加 `raw_config = ".../config/usstock_raw_daily.toml"` 后，`usstock-replay-server` 另起线程跑 RAW 日更，`/status` 的 `raw` 字段显示进度。二进制由 `deploy-usstock-release.sh` 从干净 checkout 构建到发布目录的 `bin/`。

手工补跑（与服务共用写入锁）：

```bash
PY=/mnt/nvme-raid0-28t/fanghaizhou/usstock_replay_deploy/venv/bin/python
$PY scripts/usstock_raw_daily.py --config config/usstock_raw_daily.toml mirror
$PY scripts/usstock_raw_daily.py --config config/usstock_raw_daily.toml build-month --month 2026-09-01 --last-day 2026-09-30
$PY scripts/usstock_raw_daily.py --config config/usstock_raw_daily.toml export \
  --rocksdb <库> --size-reference <上一期库> --start 2026-09-01 --end 2026-09-30
$PY scripts/usstock_raw_daily.py --config config/usstock_raw_daily.toml coarse --start 2026-09-01 --end 2026-09-30
```
