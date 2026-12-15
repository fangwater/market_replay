#!/usr/bin/env python3
"""Prepare per-contract option minutes with VWAP for the factor pipeline."""

import argparse
import math
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


DATA_ROOT = Path("/mnt/hdd-raid5-72t/liang_torch/cn_futures_option_data")
PSQL = "/mnt/nvme-raid0-28t/apps/pgsql16/bin/psql"
PG_SOCKET = "/mnt/nvme-raid0-28t/fanghaizhou/postgresql/domestic_futures/16/run"
EXCHANGES = {"ccfx", "xdce", "xgfe", "xsge", "xsie", "xzce"}
INDEX_OPTIONS = ("IO", "HO", "MO")


def load_multipliers():
    result = subprocess.run(
        [
            PSQL, "-X", "-h", PG_SOCKET, "-p", "5433", "-U", "u171",
            "-d", "market_metadata", "-At", "-F", "\t", "-v", "ON_ERROR_STOP=1",
            "-c", "SELECT exchange, product, volume_multiple "
            "FROM public.domestic_future_product_multipliers WHERE verified",
        ],
        env={**os.environ, "PGOPTIONS": "-c default_transaction_read_only=on"},
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    multipliers = {}
    for line in result.stdout.splitlines():
        exchange, product, raw = line.split("\t")
        value = float(raw)
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"invalid verified multiplier for {exchange}/{product}: {raw}")
        multipliers[exchange.lower(), product.upper()] = value
    # Official CFFEX index option contract specifications, quoted in CNY per index point.
    multipliers.update({("ccfx", product): 100.0 for product in INDEX_OPTIONS})
    return multipliers


def add_vwap(table, multiplier):
    volume = table["volume"].chunk(0).to_numpy()
    amount = table["amount"].chunk(0).to_numpy()
    traded = np.isfinite(volume) & (volume > 0)
    # In the historical archive a positive volume paired with zero or negative
    # turnover does not furnish a quoted VWAP. Preserve the source columns.
    valid_amount = np.isfinite(amount) & (amount > 0)
    valid = traded & valid_amount
    vwap = np.zeros(len(table), dtype=np.float64)
    np.divide(amount, volume * multiplier, out=vwap, where=valid)
    valid &= np.isfinite(vwap)
    quoted = pa.array(vwap, mask=~valid)
    index = table.schema.get_field_index("vwap")
    if index >= 0:
        table = table.set_column(index, "vwap", quoted)
    else:
        table = table.append_column("vwap", quoted)
    return table, int(valid.sum())


@dataclass(frozen=True)
class Partition:
    source: Path
    multiplier: float
    overwrite: bool


def enrich(partition):
    target = partition.source
    temporary = target.with_name(f".{target.name}.{uuid4().hex}.tmp")
    try:
        source_stat = target.stat()
        source = pq.ParquetFile(target)
        if "vwap" in source.schema_arrow.names and not partition.overwrite:
            return None
        table, valid = add_vwap(source.read(use_threads=False).combine_chunks(), partition.multiplier)
        with temporary.open("xb") as writer:
            pq.write_table(table, writer, compression="zstd", compression_level=1, row_group_size=len(table))
        if pq.read_metadata(temporary).num_rows != source.metadata.num_rows:
            raise ValueError("output row count differs from source")
        target_stat = target.stat()
        if (target_stat.st_ino, target_stat.st_mtime_ns) != (source_stat.st_ino, source_stat.st_mtime_ns):
            raise ValueError("source changed while computing VWAP")
        temporary.replace(target)
        return len(table), valid
    except Exception as exc:
        raise RuntimeError(f"cannot enrich {partition.source}: {exc}") from exc
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=DATA_ROOT / "baseline_data_1min")
    parser.add_argument("--start", type=date.fromisoformat, default=date.min)
    parser.add_argument("--end", type=date.fromisoformat, default=date.max)
    parser.add_argument("--exchange", choices=sorted(EXCHANGES))
    parser.add_argument("--product", type=str.upper)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()
    source_root = args.input.resolve()
    if not source_root.is_dir():
        parser.error("input directory must exist")
    if args.start > args.end or args.workers <= 0:
        parser.error("start must be no later than end and workers must be positive")

    multipliers = load_multipliers()
    partitions = []
    products = set()
    for exchange in sorted(EXCHANGES):
        if args.exchange and args.exchange != exchange:
            continue
        for product_dir in sorted((source_root / exchange).glob("*")):
            product = product_dir.name
            if (exchange, product) == ("xzce", "ZC"):
                continue
            if args.product and args.product != product:
                continue
            for source in sorted(product_dir.glob("????????.parquet")):
                day = date.fromisoformat(source.stem)
                if not args.start <= day <= args.end:
                    continue
                multiplier = multipliers.get((exchange, product))
                if multiplier is None:
                    raise ValueError(f"missing verified multiplier for {exchange}/{product}")
                partitions.append(Partition(source, multiplier, args.overwrite))
                products.add((exchange, product))
    if not partitions:
        parser.error("no input partitions matched")

    print(f"Checking {len(partitions):,} files for {len(products)} products", flush=True)
    rows = vwaps = updated = 0
    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        for index, result in enumerate(executor.map(enrich, partitions), 1):
            if result is not None:
                n, valid = result
                rows += n
                vwaps += valid
                updated += 1
            if index % 2500 == 0:
                print(f"{index:,}/{len(partitions):,} files, {rows:,} rows", flush=True)
    print(f"Updated {updated:,} files, {rows:,} rows, {vwaps:,} valid VWAPs "
          f"({len(partitions) - updated:,} already current). {source_root}")


if __name__ == "__main__":
    main()
