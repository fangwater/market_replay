#!/usr/bin/env python3
"""Export and publish `special.parquet` (KIND_CME_SPECIAL=2) for 2020-2026 across all
historical RocksDBs (`plan.json`) and post-2026-11-08 `lseg-daily` batches (`state.json`).

Uses deployed `lseg_tas_parquet --kinds special --layout ric-day` + `lseg_tas_publish`
(temp + fsync + footer check + non-overwriting hard link + sampled SHA-256).
Resumable via `<work>/completed.json`.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

CME_GROUP_53 = {
    "AUL", "BO", "C", "FF", "FV", "KW", "S", "SM", "TN", "TU", "TY", "US", "W", "YM", "YR", "ZP",
    "AD", "BP", "BR", "BTC", "CD", "DM", "ES", "FC", "IBV", "JY", "LH", "MP", "NE", "NOKA", "NQ",
    "PHC", "PLZ", "RA", "RTY", "S1R", "SEKA", "SF", "SRI", "TPY", "URO",
    "ALI", "GC", "HG", "HRC", "SI",
    "CL", "HO", "JKM", "NG", "PA", "PL", "RB",
}

DEFAULT_BIN = "/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin"
DEFAULT_PLAN = "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/artifacts/lseg_full_rocksdb_20261112/plan.json"
DEFAULT_STATE = "/mnt/nvme-raid0-28t/fanghaizhou/lseg_data/runtime/lseg_daily/state.json"
DEFAULT_TARGET = "/mnt/nfs/30.100_cta_data/lseg"
DEFAULT_WORK = "/mnt/hdd-raid5-72t/liang_torch/lseg_data/tas_special_stage"
REPO_ROOT = Path(__file__).resolve().parents[2]


def run(cmd: list[str], label: str) -> None:
    print(f"[RUN] {label}: {' '.join(cmd)}", flush=True)
    res = subprocess.run(cmd, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"{label} failed with exit code {res.returncode}")


def ensure_exchange_maps(work: Path, years: set[int]) -> dict[int, Path]:
    maps: dict[int, Path] = {}
    map_dir = work / "exchange_maps"
    map_dir.mkdir(parents=True, exist_ok=True)
    for y in sorted(years):
        out = map_dir / f"map_{y}.json"
        if not out.is_file():
            run(
                [
                    sys.executable,
                    str(REPO_ROOT / "scripts/lseg/tas_tick_exchange_map.py"),
                    "--year",
                    str(y),
                    "--out",
                    str(out),
                ],
                f"exchange_map {y}",
            )
        maps[y] = out
    return maps


def collect_groups(plan_path: Path, state_path: Path, products: set[str], min_year: int):
    """Returns ordered list of (group_id, db, year, period_start, period_end, product_list)."""
    grouped: dict[tuple[str, int, str], list[str]] = defaultdict(list)

    plan = json.load(open(plan_path))
    for job in plan["jobs"]:
        y = int(job["year"])
        p = str(job["product"])
        if y < min_year or (products and p not in products):
            continue
        db = str(job["db"])
        if not Path(db).is_dir():
            continue
        period = str(job["period"])
        if "cme_tas_rocksdb_all_products" in db and y == 2026 and period == "2026-01-01_2026-05-30":
            period = "2026-01-01_2026-06-01"
        grouped[(db, y, period)].append(p)

    if state_path.is_file():
        st = json.load(open(state_path))
        for batch in st.get("batches", []):
            for p, pr in batch.get("products", {}).items():
                if products and p not in products:
                    continue
                if pr.get("stage") != "Done" or pr.get("db_deleted"):
                    continue
                db = pr.get("db")
                period = pr.get("period")
                y = int(pr.get("year", 2026))
                if y < min_year or not db or not period or not Path(db).is_dir():
                    continue
                grouped[(str(db), y, str(period))].append(p)

    tasks = []
    for (db, y, period), prods in sorted(grouped.items(), key=lambda kv: (kv[0][1], kv[0][2], kv[0][0])):
        ps, pe = period.split("_", 1)
        uniq_prods = sorted(set(prods))
        # Short stable ID
        db_tag = Path(db).parent.name + "_" + Path(db).name
        if "cme_tas_rocksdb_all_products" in db:
            db_tag = "main"
        elif "supplement" in db:
            db_tag = "supp"
        elif "cme_tas_daily_20261109" in db:
            db_tag = f"d1109_{Path(db).parent.name}"
        elif "cme_tas_daily" in db:
            parts = Path(db).parts
            db_tag = f"daily_{parts[-3]}_{parts[-2]}"
        gid = f"{y}_{period}_{db_tag}"
        tasks.append((gid, db, y, ps, pe, uniq_prods))
    return tasks


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", default=DEFAULT_BIN)
    ap.add_argument("--plan", default=DEFAULT_PLAN)
    ap.add_argument("--state", default=DEFAULT_STATE)
    ap.add_argument("--target", default=DEFAULT_TARGET)
    ap.add_argument("--work", default=DEFAULT_WORK)
    ap.add_argument("--min-year", type=int, default=2020)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--publish-threads", type=int, default=8)
    ap.add_argument("--all-products", action="store_true", help="Export all products instead of CME Group 53")
    ap.add_argument("--products", default="", help="Comma-separated product subset")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    if args.products.strip():
        prods = {x.strip().upper() for x in args.products.split(",") if x.strip()}
    elif args.all_products:
        prods = set()
    else:
        prods = set(CME_GROUP_53)

    work = Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    completed_path = work / "completed.json"
    completed: dict[str, dict] = json.load(open(completed_path)) if completed_path.is_file() else {}

    tasks = collect_groups(Path(args.plan), Path(args.state), prods, args.min_year)
    pending = [t for t in tasks if t[0] not in completed]
    print(f"special.parquet export plan: total_groups={len(tasks)} completed={len(completed)} pending={len(pending)}", flush=True)
    if args.dry_run:
        for t in pending[:15]:
            print(" ", t[0], f"n_prods={len(t[5])}", t[1])
        return

    years = {t[2] for t in pending}
    maps = ensure_exchange_maps(work, years)
    bin_dir = Path(args.bin_dir)
    exporter = str(bin_dir / "lseg_tas_parquet")
    publisher = str(bin_dir / "lseg_tas_publish")

    total_special_rows = sum(v.get("special_rows", 0) for v in completed.values())
    total_files = sum(v.get("files", 0) for v in completed.values())

    for idx, (gid, db, y, ps, pe, plist) in enumerate(pending, 1):
        stage = work / "stage" / gid
        if not (stage / "_SUCCESS.json").is_file():
            if stage.exists():
                shutil.rmtree(stage)
            stage.parent.mkdir(parents=True, exist_ok=True)
            w = min(args.workers, max(1, len(plist)))
            run(
                [
                    "nice",
                    "-n",
                    "10",
                    exporter,
                    "--db",
                    db,
                    "--year",
                    str(y),
                    "--period-start",
                    ps,
                    "--period-end",
                    pe,
                    "--output",
                    str(stage),
                    "--layout",
                    "ric-day",
                    "--kinds",
                    "special",
                    "--exchange-map",
                    str(maps[y]),
                    "--readback",
                    "sampled",
                    "--workers",
                    str(w),
                    "--products",
                    ",".join(plist),
                ],
                f"[{idx}/{len(pending)}] export {gid} ({len(plist)} prods)",
            )
        else:
            print(f"[RESUME] [{idx}/{len(pending)}] reusing completed stage {stage}", flush=True)
        summary = json.load(open(stage / "_SUCCESS.json"))
        files = int(summary.get("files", 0))
        srows = int(summary.get("special_rows", 0))
        if files > 0:
            prog = work / "progress" / f"{gid}.json"
            prog.parent.mkdir(parents=True, exist_ok=True)
            run(
                [
                    "nice",
                    "-n",
                    "10",
                    publisher,
                    "--export",
                    str(stage),
                    "--target",
                    args.target,
                    "--threads",
                    str(min(args.publish_threads, max(1, files))),
                    "--progress",
                    str(prog),
                    "--no-gate",
                ],
                f"[{idx}/{len(pending)}] publish {gid} ({files} files, {srows} rows)",
            )
        shutil.rmtree(stage)
        completed[gid] = {"files": files, "special_rows": srows, "products": len(plist)}
        tmp = completed_path.with_suffix(".json.tmp")
        with open(tmp, "w") as f:
            json.dump(completed, f, indent=2)
        os.replace(tmp, completed_path)
        total_special_rows += srows
        total_files += files
        if idx % 20 == 0 or idx == len(pending):
            print(
                f"[PROGRESS] {idx}/{len(pending)} groups done; cumulative special_files={total_files} special_rows={total_special_rows}",
                flush=True,
            )

    print(
        f"[DONE] special.parquet export complete: groups={len(completed)} files={total_files} special_rows={total_special_rows}",
        flush=True,
    )


if __name__ == "__main__":
    main()
