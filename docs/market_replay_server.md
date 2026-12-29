# market-replay-server：统一服务进程

> **国内期货自 2026-12-24 起在 10.61.10.32 运行。** 接口地址、路径对照、L2 保留范围和发布方法以 [生产机说明](cn_production_host.md) 为准；本文中 172.16.30.38 的路径是迁移前的位置。

期货、期权和参考数据由 `market-replay-server` 集中管理（代码 `crates/server/market_replay_server`，配置 `config/market_replay.toml`）。PM2 还直接管理数据库 `pg-domestic-futures` 和独立的美股盘后服务。 [美股服务](usstock_replay_server.md)

```bash
./scripts/market_replay_server.sh start --execute   # 首次注册
./scripts/market_replay_server.sh restart --execute # 升级二进制或改配置后
target/release/market-replay-server --check  # 只校验配置
```

数据库不放进这个进程托管：服务升级、重启都不应该连带重启数据库。

## 发布（生产二进制与开发构建分离）

生产环境只运行 `/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin/` 下的二进制：服务器本身、各任务（cn-daily、lseg-daily 及其调用的子工具，以及 IB 任务）和 mdl-replay 都从这里启动。`target/release` 是所有 worktree 和开发构建共用的目录，生产不得指向它（2026-11-16 曾被一次开发构建覆盖）。

```bash
scripts/deploy-release.sh [<commit>]   # 用干净的 checkout 和独立的构建目录，为已提交的版本构建全部 bin，再原子切换 current
scripts/market_replay_server.sh restart --execute   # 有任务在跑时会拒绝重启
```

`releases/<commit>/REVISION` 记录提交号、构建时间和 rustc 版本，保留最近 5 个版本。回滚时把 `current` 指回旧版本，再重启服务器。已经在运行的进程不受切换影响，下一次启动的任务才使用新版本。

## 它做什么

| 部分 | 说明 |
| --- | --- |
| gRPC `cn_market.v1` | `0.0.0.0:18312`，配置由 `config/market_replay.toml` 推出（见 [config.md](config.md)）。逻辑在 `cn_kline_server` 库里，独立二进制 `cn-kline-server` 仍可单独运行 |
| HTTP | `0.0.0.0:18313`：主力合约 `/api/v1/dominant`、CME 参考数据 `/cme-reference` 和 `/api/cme-reference/*`、管理 API `/api/admin/*`、数据看板（页面 `/`，接口 `/api/dashboard/*`，路径由 `config/market_replay.toml` 推出；`/admin` 跳到看板的“服务与任务”页）；数据缺失清单 `/missing`（接口 `/api/dashboard/missing`） |
| 常驻服务 `[[service]]` | 子进程，退出后按 2 秒起、最长 60 秒的退避自动重启：`cn-reference-ui`（Python，仅 127.0.0.1:18766，:8765 转发给它）、`exchange-mcp`（:8780），以及 `mdl-replay`（默认关闭，按需在配置里启用） |
| 定时任务 `[[job]]` | 按时区和时刻排程，所有任务走同一个队列依次执行：`cn-daily`（上海 16:30）、`ib-kline-daily`（上海 09:30）、`cn-reference-daily`（上海 18:15）。每个任务各自发钉钉 |

`cn-hfq-daily` 在上海 17:00 排队，随后按国内分钟归档水位更新主力连续 HFQ。见 [国内期货每日处理](cn_daily_and_kline.md#主力连续-hfq)。

## CME 参考数据（`[cme_reference]`）

Market Replay 主站在 `/cme-reference` 提供历史合约定义和交易状态查询，MCP 通过 `/api/cme-reference/*` 查询。`parsed_dir` 指向离线脚本生成的 Parquet 和覆盖范围摘要。查询以 UTC 日期筛选，读取 Parquet 时跳过时间范围外的行组。

## 参考数据 API（`[reference]` 段，2026-11-17 起 Rust）

`crates/ref/cn_reference` 作为库挂在本进程里，`[reference].listen`（`0.0.0.0:8765`）由 Rust 直接监听，先于 cn_market 和看板启动，所以 kline 等下游取元数据不再依赖 Python 子进程的启动顺序。数据库连接串只从环境变量 `CN_FUTURES_REF_DATABASE_URL` 或 `[reference].env_file`（`reference/.env`）读取，不打印。

| 路径 | 谁处理 |
| --- | --- |
| `GET /api/v1/{health,schema,data-state,trading-sessions,overview,exchanges/*,instruments/*/*,exports/exchange-info,exports/records.csv,account-rates}` | Rust；响应与 Python 逐字节一致（键序、转义、`Cache-Control: no-store`、错误体 `{"error":{"status","message"}}`，数据错误 400、其他 500、未知 404） |
| `POST /api/v1/sync`、`POST /api/v1/trading-sessions/sync` | Rust；OpenCTP 抓取、解析、增量版本合并，返回 201（有新版本）或 200 |
| 其余所有方法与路径（网页 `/`、公告、报单费规则、`/api/v1/fees/*`、`/import`、`/overrides/import` 等） | 原样转发给 `[reference].fallback`（`cn-reference-ui`，Python，127.0.0.1:18766）：方法、查询串、请求体、状态码、`Content-Type`、`Content-Disposition` 等头都保持；不可达时返回 502 |

账户专属的手续费和保证金记录使用独立表 `account_rate_accounts` / `account_rate_observations`，通过 `cn-reference import-account-rates` 追加外部 CTP 成功查询回执，`GET /api/v1/account-rates` 按账户和观察时间查询；OpenCTP 公共记录不受影响。回测选择与历史时间语义见 [账户费率记录](cn_account_rates.md)。

有意的差异：抓取失败的错误信息文字不同（Rust 用 reqwest，Python 用 urllib，其余字段相同，状态码都是 400）；连续时段在源里消失时，Rust 会写入 `is_active=false` 的墓碑版本（Python 的这条路径要把 dict 写进 JSONB 列，实际会报错，生产里还从没触发过：没有停用的时段）；`Decimal` 运算超过 28 位有效数字时 Python 会舍入，Rust 精确计算（OpenCTP 数据到不了这个长度）。

`cn-reference` 命令行（`cn-reference --env-file … [--schema …] <sync|serve|parse-html|import-html|import-sessions>`）：`sync` 是每日任务（持 advisory lock，先手续费后时段，钉钉通知）；`--schema` 可指向一次性 schema 做验证，不会碰生产。

## 规则

- **环境变量：** 启动时从 `env_file`（`~/.config/market_replay/env`，权限必须是 600）读入钉钉等变量，子进程继承。代理变量沿用启动 PM2 时 shell 里的环境。
- **子进程：** 每个子进程单独一个进程组。stdout 和 stderr 合并写到 `state_dir/logs/{service,job}/<名称>.log`，超过 64 MB 时轮转成 `.log.1`。
- **停止：** 服务器收到 SIGINT 或 SIGTERM 后，向每个子进程组发 SIGTERM，超过各自的 `stop_timeout_s` 再发 SIGKILL。PM2 的配置是 `treekill: false`、`kill_timeout` 90 秒，不能改小。正在跑的任务会被记为 `interrupted`；cn-daily 等任务都能断点续跑，重启后手动触发一次即可。
- **定时任务：**
  - 每个任务最后处理到的时刻记在 `state_dir/job_slots.json`。
  - 第一次加入的任务从"现在"开始计时，所以上线时不会突然补跑。
  - 服务器停机期间错过的时刻，在 6 小时内恢复的会补跑一次（触发方式记为 `catch-up`），更早的不补。
  - 同一个任务已经在排队或在运行时，不会重复入队。
  - `retry_minutes`：运行失败（退出码非 0、超时、无法启动）后隔这么多分钟重跑，直到成功；触发方式记为 `retry`。是否要重试由运行记录推出，服务器重启后继续。
    每次失败和之后第一次成功都由服务器发钉钉。`rerun_on_recovery`：失败后重新成功时补跑的下游任务（触发方式 `recovery`）。
    2026-12-29 起用于 10.61.10.32 的 `cn-daily`、`cn-hfq-daily`、`cn-hfq-bars-daily`、`cn-option-ratio-daily`，都是 30 分钟。
    起因：12-28 供应商文件晚到，`cn-daily` 失败后无人重跑，归档和主力表缺了一天。
- **运行记录：** 每次运行追加一行到 `state_dir/runs.jsonl`，内容包括触发方式、计划时刻、开始和结束时间、结果和日志路径。
- **管理接口：** 不需要令牌，内网直接开放（2026-11-16 用户决定）：读接口和 POST 接口（立即运行任务、重启服务）任何内网机器都能调用，每次 POST 的来源地址记在服务器日志里。

## 新增任务或服务

在 `config/market_replay.toml` 里加一个 `[[job]]` 或 `[[service]]`，先用 `--check` 校验，再通过 `scripts/market_replay_server.sh restart --execute` 重启。**不要再为单个任务注册新的 PM2 进程。**

环境脚本重启前检查队列和运行任务；有任务时保留当前服务，并归档相关 PM2 日志后再执行空闲服务的重启。

## 数据缺失清单（`/missing`）

列出 LSEG 日包缺了什么，分期货（CME 等）和美股两页。代码在 `crates/web/data_dashboard/src/missing.rs`，独立后台任务每 10 分钟检查一次，只读：

- **来源：** 上游 `future_daily/normalised`、`stock_daily/{normalised,raw}` 的 HTTP 目录列表（每个品种一页，6 个并发）；`lseg-daily` 的 `state.json`；美股底表的分区文件名。
- **漏给：** 某天没有正式文件，但同一品种更晚的日期已经到了。期货按每个自然日检查，美股只查交易日。`.part` 不算到。
- **还没给到最新：** 最后一个文件之后的日期，不算漏给。
- **待交付：** 上游有、NFS 或底表还没有。期货中间缺一天时，`lseg-daily` 最多等 72 小时（`hole_wait_hours`），页面显示到什么时候会跳过。
- **空文件：** 0 字节的正式文件。超过一半是空文件的品种单独列为“长期给空文件”，不计入待交付。
