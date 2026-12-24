# 国内期货生产机 10.61.10.32

最后更新：2026-12-24。国内期货的数据、信号、Manager 部署以本文为准；其他文档里的旧机器路径按下面的对照表换算。

2026-12-24 13:38（上海时间）起，国内期货与期权的盘后任务、行情接口、CTA 信号、CN Manager 和云端隧道都在 10.61.10.32（用户 `u171`，根目录 `/mnt/data/fanghaizhou`）运行，钉钉也由它发送。LSEG、CME、IB、美股留在 172.16.30.38。CTP / 易达柜台执行进程仍在云端 `sh_dev`，没有迁移。

**旧机器上的国内信号、Manager、同步器和隧道不得再启动**：两边同时运行会重复发布目标。旧目录和账本只作留底，不再更新。

## 接口

| 接口 | 地址 | 内容 |
| --- | --- | --- |
| gRPC `cn_market.v1.CnFuturesMarket` | `10.61.10.32:18312` | 原生 / HFQ 分钟、数据状态、大小单阈值、交易时段、合约选择、乘数、历史与盘中回放流，共 9 个方法 |
| HTTP | `10.61.10.32:18313` | 主力合约 `/api/v1/dominant`、看板 `/`、管理 `/api/admin/*` |
| 国内参考数据 | `10.61.10.32:8765` | 合约、交易时段、费率 |
| MCP | `10.61.10.32:8780/mcp`、`172.16.30.38:8780/mcp` | 前者只有国内数据；后者 CME 数据取自本机，国内查询转发到 10.61.10.32，两类都能查 |
| CN Manager（网页、`ManagerPlans`、`PositionTargets`） | `127.0.0.1:18211` | 只监听本机，经云端隧道和 Nginx 访问 |
| CTA 信号面板 | `127.0.0.1:19401` / `19403` / `19402` | time-series-01 / time-series-02 / cross-sectional-01 |

172.16.30.38 的配置设了 `cn_host = "10.61.10.32"`：它的 `market-replay-server` 不启动 18312、8765 和主力接口，也没有 `cn-minute-cache` 与 `cn-reference-ui`；18313 只剩 CME 参考、海外看板和 `/api/admin/*`，看板的国内部分是指向新机器的链接。它的国内归档停在 2026-12-23。云端 `sh_dev` 回环上的同名端口由新机器的隧道提供，云端配置不用改。

## 路径对照

| 内容 | 旧机器 | 10.61.10.32（`/mnt/data/fanghaizhou/` 下） |
| --- | --- | --- |
| 仓库（只用于脚本和配置） | `~/market_replay` | `market_replay` |
| 生产二进制 | `/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy` | `market_replay_deploy` |
| 状态与日志 | `/mnt/nvme-raid0-28t/fanghaizhou/market_replay_server` | `market_replay_server` |
| L2、主力、阈值、盘中缓存 | `/mnt/nvme-raid0-28t/fanghaizhou/cn_futures_data` | `cn_futures_data` |
| 期货分钟与 HFQ 归档 | `/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_*` | `cn_archive/baseline_data_*` |
| 期权分钟 | `/mnt/hdd-raid5-72t/liang_torch/cn_futures_option_data` | `cn_futures_option_data` |
| 期权比值 | `/mnt/hdd-raid5-72t/liang_torch/cn_option_factor_1min` | `cn_option_factor_1min` |
| PostgreSQL 数据 / socket（端口 5433） | `/mnt/nvme-raid0-28t/fanghaizhou/postgresql/domestic_futures/16/{main,run}` | `postgresql/{main,run}`，程序在 `pgsql16/` |
| CTA 信号环境 | `~/cn-futures-*` | `cn-futures-*` |
| CN Manager 运行目录 / 副本 | `~/crypto_cta_manager/run/cn-futures` / NVMe | `crypto_cta_manager/run/cn-futures` / `cn-futures-manager` |
| 云端隧道、执行监控 | `~/sh_dev_service_tunnel`、`~/cn-execution-watch-01` | 同名目录 |
| Python 环境 | 各自的 `.venv` | `venv` |

没有复制的：LSEG / CME 数据与数据库 schema、`cta_research` 库、2026 年 10 月以前的 L2 数据库、因子与 ylabel 归档、`backtest_1s`。

## L2 数据库

- 线上只保留最近的数据，现有内容从 2026-10-01 开始。1.1T 的全历史库已于 2026-12-24 按用户决定删除，两台机器上都没有。172.16.30.38 上还有一份 10 月以来的副本，不再更新。
- 需要更早的 L2 时重新回放：2025-11-03 及以前用 `/mnt/nfs/30.3_tonglian_comm_l2`，2023-12-07 起也可用通联 HTTP `msg_backup`。写到单独的临时库，不写生产库。
- 分钟、HFQ、期权 Parquet 归档是完整历史，不受影响。
- **现行规则：** 每月 3 日 05:00 `cn-l2-prune-monthly` 保留本月和前两个整月。`replay_meta` 水位全部保留，已裁剪的日期不会重放。
- **已定、未实现：** 每月一个 RocksDB，滚动保留当月和上月，完成后替换上面的裁剪任务。每月 1 日算阈值要读完整的上个月，删旧库必须排在它之后。

## 每日任务（上海时间）

16:30 `cn-daily`、17:00 `cn-hfq-daily`、17:30 `cn-warrants-daily`、18:00 `cn-hfq-bars-daily`、18:15 `cn-reference-daily`、18:30 `cn-options-1min-daily`、18:45 `cn-option-ratio-daily`；每月 1 日 06:00 `size-thresholds-monthly`，每月 3 日 05:00 `cn-l2-prune-monthly`。配置是 `config/market_replay.cn-10-32.toml`，用 `--config` 指定；密钥和 `MR_PSQL` / `MR_PG_SOCKET` 在 `~/.config/market_replay/env`。

## 运维

全部由 `u171` 的 PM2 管理：`pg-domestic-futures`、`market-replay-server`、三个 `cn-futures-*` 信号、`cn-futures-manager`、`cn-futures-sync`、`cn-futures-sync-tunnel`、7 条 `sh_dev_service_tunnel-*`、`cn-execution-watch-01`。缺口告警是用户级 systemd 定时器 `cta-cn-futures-gap-alert@time-series-01.timer`。开机由用户级 `pm2-resurrect.service` 恢复（已启用，尚未做过重启演练）。

- 启动脚本在 `market_replay_ops/`：`run-pg.sh`、`run-market-replay.sh`、`start-manager.sh`、`start-signals.sh`、`start-tunnels.sh`。`scripts/market_replay_server.sh` 和 `scripts/deploy-release.sh` 里的路径是旧机器的，不在新机器上用。
- **发布：** 新机器没有 Rust。在 172.16.30.38 从干净的 checkout 构建，把二进制放进 `market_replay_deploy/releases/<commit>/bin`，原子切换 `current`，确认没有任务在跑后重启 `market-replay-server`；仓库 checkout 同步到同一提交。
- **信号启停：** 用各环境目录里的 `scripts/*_process.sh`。
- **CTA 控制：** 在新机器上运行 `python3 /mnt/data/fanghaizhou/cn-futures-time-series-01/cta_cn_futures_ctl.py -i time-series/01 status`。
