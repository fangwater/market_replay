"""market_replay's single config file (config/market_replay.toml) for Python and shell jobs.

Mirrors crates/common/mr_config: the file only holds roots, ports and sources;
the paths below are fixed subdirectories. The file is found from --config,
else $MARKET_REPLAY_CONFIG (set by market-replay-server for every child), else
config/market_replay.toml next to this script.

    eval "$(python3 scripts/mr_config.py env)"   # MR_* variables for a manual shell run
"""
import os
import sys
import tomllib
from pathlib import Path

ENV_CONFIG = "MARKET_REPLAY_CONFIG"
# Defaults of [postgres], as in crates/common/mr_config.
PSQL = "/mnt/nvme-raid0-28t/apps/pgsql16/bin/psql"
PG_SOCKET = "/mnt/nvme-raid0-28t/fanghaizhou/postgresql/domestic_futures/16/run"


LSEG_ACTIONS = ("raw_data/COR-STND/shanghai_evolution_equities_corax/"
                "Shanghai Evolution Equities Corax.csv")
YAHOO_PROXY = "http://127.0.0.1:10813"   # Yahoo answers 403 without it


def locate(arg=None):
    if arg:
        return Path(arg).resolve()
    if os.environ.get(ENV_CONFIG):
        return Path(os.environ[ENV_CONFIG]).resolve()
    return Path(__file__).resolve().parents[1] / "config" / "market_replay.toml"


def load(arg=None):
    path = locate(arg)
    site = tomllib.loads(path.read_text())
    site["_path"] = path
    return site


def repo(site):
    return site["_path"].parents[1]


def env(site):
    r, pg = site["roots"], site.get("postgres", {})
    return {
        ENV_CONFIG: str(site["_path"]),
        "MR_HOST": site["host"],
        "MR_REPO": str(repo(site)),
        "MR_BIN": str(Path(r["deploy"]) / "current" / "bin"),
        "MR_CN_DATA": r["cn_data"],
        "MR_CN_ARCHIVE": r["cn_archive"],
        "MR_LSEG_DATA": r["lseg_data"],
        "MR_LSEG_DELIVERY": r["lseg_delivery"],
        **{key: pg[name] for key, name in (("MR_PSQL", "psql"), ("MR_PG_SOCKET", "socket")) if name in pg},
    }


def cn_daily(site):
    """The cn-daily paths used by update_cn_hfq.py."""
    cn = Path(site["roots"]["cn_data"])
    return {
        "baseline_root": site["roots"]["cn_archive"],
        "state_file": str(cn / "cn_daily_state.json"),
        "roll_root": str(cn / "roll"),
    }


def usstock_server(site):
    """Settings of usstock_replay_server.py (its Config dataclass)."""
    r, u = site["roots"], site["usstock"]
    return {
        "output_root": Path(r["usstock_hdd"]) / "lseg_tas_baseline",
        "source_root": site["sources"]["lseg"] + "stock_daily/normalised/",
        "scratch_root": Path(r["usstock_deploy"]) / "scratch",
        "start_date": u["start_date"],
        "status_port": site["ports"]["usstock"],
        "refresh_sessions": 3,
        "poll_seconds": 900,
    }


def usstock_raw(site):
    """The settings dict of usstock_raw_daily.py."""
    r, u = site["roots"], site["usstock"]
    lseg = Path(r["lseg_data"])
    rocksdb = lseg / "usstock_raw_rocksdb"
    return {
        "source_root": site["sources"]["lseg"] + "stock_daily/raw/",
        "mirror_root": str(Path(r["usstock_hdd"]) / "raw_data" / "stock_daily_raw"),
        "package_root": str(lseg / "usstock_raw_daily_packages"),
        "bin_dir": str(Path(r["usstock_deploy"]) / "current" / "bin"),
        "calendar": str(lseg / u["calendar"]),
        "output_parent": r["usstock_hdd"],
        "export_workers": 16,
        "coarse_workers": 16,
        "shard_root": str(lseg / "usstock_raw_zstd_shards"),
        "parsed_root": str(lseg / "usstock_raw_parsed_by_ric"),
        "rocksdb_root": str(rocksdb),
        "runtime_root": str(lseg / "runtime" / "usstock_raw_daily"),
        "daily_first_month": u["daily_first_month"],
        "first_size_reference": str(rocksdb / u["first_size_reference"]),
        "daily_source_start": u["daily_source_start"],
        # RAW HFQ (usstock_raw_hfq.py)
        "lseg_actions": str(Path(r["usstock_hdd"]) / LSEG_ACTIONS),
        "yahoo_root": str(Path(r["usstock_hdd"]) / "raw_data" / "YAHOO" / "chart_1d"),
        "yahoo_proxy": YAHOO_PROXY,
        "reviewed_actions": str(repo(site) / "data" / "usstock" / "reviewed_actions.csv"),
        "psql": site.get("postgres", {}).get("psql", PSQL),
        "pg_socket": site.get("postgres", {}).get("socket", PG_SOCKET),
        "dingtalk": str(Path(r["deploy"]) / "current" / "bin" / "dingtalk-send"),
        "env_file": site["env_file"],
    }


if __name__ == "__main__":
    if sys.argv[1:] != ["env"]:
        sys.exit("usage: mr_config.py env")
    for key, value in env(load()).items():
        print(f"export {key}={value!r}")
