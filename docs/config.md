# 配置：`config/market_replay.toml`

market_replay 只有这一个配置文件（2026-12-21 起）。`market-replay-server`、它启动的全部服务和任务，以及独立的 `usstock-replay-server`，都读这一份。文件里只写本机相关的取值：主机地址、端口、几个根目录、上游数据源、已审核的固定产物，以及服务和任务表。其余路径都是根目录下的固定子目录，其余参数都用代码默认值。推导规则在 `crates/common/mr_config`（Rust），`scripts/mr_config.py` 是同一套规则的 Python 版本。

## 程序怎么找到它

- `--config <文件>`；没有时读环境变量 `MARKET_REPLAY_CONFIG`；再没有就用当前目录下的 `config/market_replay.toml`。
- `market-replay-server` 给每个子进程设置 `MARKET_REPLAY_CONFIG`，以及 `MR_HOST`、`MR_REPO`、`MR_BIN`、`MR_CN_DATA`、`MR_CN_ARCHIVE`、`MR_LSEG_DATA`、`MR_LSEG_DELIVERY`。任务因此不再带 `--config`；Shell 任务用 `MR_*`，不再在脚本里写路径。手动运行 Shell 脚本时，如果没有 `MR_*`，脚本会自己执行 `scripts/mr_config.py env` 取得这些变量。
- 每一层都拒绝未知字段，写错的键会让所有程序启动失败。`market-replay-server --check` 可以校验整个文件。

## 推导规则

| 取值 | 来源 |
| --- | --- |
| 发布版本的二进制 | `roots.deploy/current/bin`；服务和任务的 `command`、`args` 写 `bin/<名字>` 即指这里 |
| 服务和任务的 `cwd` | 默认仓库根目录；相对路径都相对仓库根目录 |
| 任务时区 | 默认 `Asia/Shanghai`；服务 `stop_timeout_s` 默认 10 秒，任务默认 30 秒；任务 `timeout_minutes` 默认 720 |
| 钉钉 | 环境变量名固定为 `CN_FUTURES_DB_DINGTALK_WEBHOOK_URL`、`CN_FUTURES_DB_DINGTALK_SECRET`（由 `env_file` 加载）；消息标签为 `market_replay@` 加 `host` 的后两段，如 `market_replay@30.38` |
| 本机 PostgreSQL `market_metadata` | `[postgres]` 的 `psql`、`socket`，不写时用代码常量（`mr_config::PSQL`、`PG_SOCKET`）；端口、库名、用户固定为 `PG_PORT`、`PG_DB`、`PG_USER`。子进程从 `MR_PSQL`、`MR_PG_SOCKET` 读取 |
| 国内期货时段快照 | 生产归档 `roots.cn_archive/_provenance/continuous_sessions.json` 的 `requested_session_as_of`；实时分钟、盘后裁剪和看板都用它 |
| cn-daily | `roots.cn_data` 下的 `msg_http_daily`、`cn_l2_rocksdb`、`staging/baseline_data_1min_untrimmed`、`logs/cn_daily`、`cn_daily_state.json`、`roll` |
| 行情服务（gRPC） | `roots.cn_data` 下的 `msg_http_live`、`live_segments_http`、`zmq_baseline_1min`(`_secondary`)、`size_thresholds`、`roll/result` |
| 期权 1 分钟 | 输出 `roots.cn_option_archive`；历史源为 `sources.tonglian_options` 下的 `future_opt_pricemin/`、`idx_opt_pricemin/`；状态文件 `roots.cn_data/cn_options_1min_state.json` |
| mdl-replay | 缓存 `roots.cn_data/mdl_replay_cache`，其余为默认值 |
| lseg-daily | 远端 `sources.lseg` + `future_daily/normalised/`；原始包和导出在 `roots.lseg_hdd`；工作目录 `roots.lseg_data/runtime/lseg_daily`；交付 `roots.lseg_delivery`；`[lseg_daily]` 里的产物路径相对 `roots.lseg_data` |
| lseg-daily 暂存核对 | `lseg-daily --staging-root <目录> run ...`：可写的根目录都放到该目录下，复用生产原始包（只读），catalog 只做 BTC，不写持仓量，二进制用开发构建 |
| 看板 | 全部由上面推出；品种名来自 `roots.lseg_data/artifacts` 下 `[dashboard]` 指定的两个产物目录 |
| 美股 | `usstock-replay-server` 与 RAW 日更都从 `roots.usstock_hdd`、`roots.lseg_data`、`roots.usstock_deploy` 推出；`[usstock]` 只写起始日期、交易日历和首月的大小单参考 |

## 数据文件

随代码维护的数据（不是配置）在 `data/`：`product_names.toml`、`cn_hfq_universe_75.json`、`cme_roll/`、`lseg/`、`cme_tas_backtest_session_overrides.json`。

## 新品种的交易时段

`cn-daily` 每次运行前把归档的快照与参考服务的最新快照比较。新快照只是增加了新品种的时段、已有品种完全不变时，自动升级 `_provenance`（旧记录保存为 `continuous_sessions.<日期>.json`，另写 `snapshot_upgrade_<日期>.json`）并发钉钉；已有品种的时段有变化时不升级，发钉钉等人确认。行情服务在下次重启时采用新快照；策略每 30 秒刷新一次时段参数，自己品种的时段没变时直接接受新版本。新品种的乘数仍需核实后写入 PostgreSQL（`preprocess/database/` 下的增量 SQL）。

## 一次性任务

历史回填的配置不放在这里：二进制保留 `--config`，需要时按 git 历史里的旧文件写一份临时配置。

## 国内期货生产机 10.61.10.32

国内期货与期权的每日、每月任务自 2026-12-24 起只在 10.61.10.32 运行，钉钉也由它发送；172.16.30.38 不再运行这些任务，本机的国内归档停在最后一次运行的日期。那台机器用 `config/market_replay.cn-10-32.toml`（通过 `--config` 指定）。LSEG、IB、美股留在 172.16.30.38，用 `config/market_replay.toml`。

新机器的 L2 RocksDB 只保留本月和前两个整月：初始数据用 `cn_l2_window copy --from <日期>` 从全量库复制，之后每月 3 日由 `cn-l2-prune-monthly`（`cn_l2_window prune`）裁剪。`replay_meta` 水位全部保留，已裁剪的日期不会被重新回放。
