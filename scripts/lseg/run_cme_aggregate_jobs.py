#!/usr/bin/env python3
"""Generate `jobs.json` for `cme_aggregate_baseline` from a `baseline_data_1min*` directory
and execute `cme_aggregate_baseline` to build `5min`, `15min`, `1h`, and `1day` Parquets.
"""
import argparse
import json
import subprocess
from pathlib import Path

DEFAULT_BIN = "/mnt/nvme-raid0-28t/fanghaizhou/market_replay_deploy/current/bin/cme_aggregate_baseline"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input-root", required=True)
    ap.add_argument("--out-root", required=True)
    ap.add_argument("--jobs-out", required=True)
    ap.add_argument("--hfq", action="store_true")
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--bin", default=DEFAULT_BIN)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    in_root = Path(args.input_root)
    jobs = []
    for ex_dir in sorted(p for p in in_root.iterdir() if p.is_dir() and not p.name.startswith("_")):
        for prod_dir in sorted(p for p in ex_dir.iterdir() if p.is_dir() and not p.name.startswith("_")):
            for pq_file in sorted(prod_dir.glob("*.parquet")):
                stem = pq_file.stem
                if len(stem) != 8 or not stem.isdigit():
                    continue
                jobs.append(
                    {
                        "input": str(pq_file),
                        "depth_audit": None,
                        "exchange": ex_dir.name,
                        "product": prod_dir.name,
                        "day": int(stem),
                        "hfq": bool(args.hfq),
                    }
                )
    jobs_path = Path(args.jobs_out)
    jobs_path.parent.mkdir(parents=True, exist_ok=True)
    with open(jobs_path, "w") as f:
        json.dump(jobs, f)
    print(f"wrote {len(jobs)} jobs to {jobs_path} (hfq={args.hfq})", flush=True)
    if args.dry_run:
        return
    cmd = [
        "nice",
        "-n",
        "10",
        args.bin,
        "--jobs",
        str(jobs_path),
        "--out-root",
        args.out_root,
        "--workers",
        str(args.workers),
        "--execute",
    ]
    print("[RUN]", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


if __name__ == "__main__":
    main()
