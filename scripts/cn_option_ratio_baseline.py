#!/usr/bin/env python3
"""Build unshifted, dominant-futures-guided option bars, one file per product."""

import argparse
import csv
import fcntl
import hashlib
import json
import re
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
from pathlib import Path
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from . import mr_config
else:
    import mr_config


SITE = mr_config.load()
# cn_futures_option_data/baseline_data_1min sits two levels below the data root.
DATA_ROOT = Path(SITE["roots"]["cn_option_archive"]).parents[1]
RUNTIME = Path(SITE["roots"]["cn_data"])
OUTPUT = DATA_ROOT / "cn_option_factor_1min/futures_guide"
EXCHANGES = ("ccfx", "xdce", "xgfe", "xsge", "xsie", "xzce")
INDEX_FUTURES = {"IO": "IF", "HO": "IH", "MO": "IM"}
PRICES = ("open", "high", "low", "close")
TOTALS = ("volume", "amount", "open_interest")
RATIO = "dominant_near_atm_premium_ratio"
OPTION_ID = re.compile(
    r"([a-z]+)([0-9]{3,4})(-?MS)?-?([CP])-?([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE
)
FUTURE_ID = re.compile(r"([a-z]+)([0-9]{3,4})", re.IGNORECASE)
SCHEMA = pa.schema([
    pa.field("ts", pa.int64(), nullable=False),
    pa.field("trad_day", pa.date32(), nullable=False),
    pa.field("futures_id", pa.string(), nullable=False),
    pa.field("call_id", pa.string()),
    pa.field("put_id", pa.string()),
    pa.field("strike_call", pa.float64()),
    pa.field("strike_put", pa.float64()),
    *(pa.field(name, pa.float64()) for name in (*PRICES, *TOTALS, RATIO)),
])


def contract_month(code, day):
    """Match the futures archive's three-digit CZCE convention at TradDay."""
    if len(code) == 4:
        return code
    year_ones, month = int(code[0]), int(code[1:])
    decade = day.year // 10 * 10
    reference = day.year * 12 + day.month
    offsets = (decade + year_ones + delta for delta in (-10, 0, 10))
    year = min(offsets, key=lambda y: (abs(y * 12 + month - reference), y * 12 + month < reference))
    return f"{year % 100:02d}{month:02d}"


@lru_cache(maxsize=131072)
def option_code(contract):
    match = OPTION_ID.fullmatch(contract)
    if match is None:
        raise ValueError(f"unrecognized option contract {contract!r}")
    code, month, short_series, side, strike = match.groups()
    return code.upper(), month, bool(short_series), side.upper(), float(strike)


def read_bars(path, columns):
    return pq.ParquetFile(path, read_dictionary=["contract_id"]).read(
        columns=["contract_id", "ts", *columns], use_threads=False,
    ).combine_chunks()


def values(table, column):
    return table[column].chunk(0).to_numpy(zero_copy_only=False)


def dominant_bars(path, day, dominant):
    wanted = FUTURE_ID.fullmatch(dominant)
    if wanted is None:
        raise ValueError(f"unrecognized dominant contract {dominant!r}")
    product, code = wanted.groups()
    month = contract_month(code, day)
    futures = read_bars(path, ("close",))
    ids = futures["contract_id"].chunk(0)
    available = []
    for contract in ids.dictionary.to_pylist():
        match = FUTURE_ID.fullmatch(contract)
        available.append(
            match is not None and match[1].casefold() == product.casefold()
            and contract_month(match[2], day) == month
        )
    rows = np.flatnonzero(np.asarray(available, dtype=bool)[ids.indices.to_numpy()])
    timestamps = values(futures, "ts")
    rows = rows[np.argsort(timestamps[rows], kind="stable")]
    timestamps = timestamps[rows]
    if np.any(np.diff(timestamps) <= 0):
        raise ValueError(f"duplicate dominant minute in {path} for {dominant}")
    return timestamps, values(futures, "close")[rows], month


def closest_legs(options, product, month, day, timestamps, futures_close):
    ids = options["contract_id"].chunk(0)
    contracts = ids.dictionary.to_pylist()
    metadata = [option_code(contract) for contract in contracts]
    eligible = np.asarray([
        code == product and contract_month(expiry, day) == month
        for code, expiry, _, _, _ in metadata
    ], dtype=bool)
    codes = ids.indices.to_numpy()
    rows = np.flatnonzero(eligible[codes])
    minutes = values(options, "ts")[rows]
    future_rows = np.searchsorted(timestamps, minutes)
    in_range = future_rows < len(timestamps)
    rows, minutes, future_rows = rows[in_range], minutes[in_range], future_rows[in_range]
    close = futures_close[future_rows]
    option_close = values(options, "close")[rows]
    matched = (
        (timestamps[future_rows] == minutes) & np.isfinite(close) & (close > 0)
        & np.isfinite(option_close) & (option_close > 0)
    )
    rows, future_rows = rows[matched], future_rows[matched]
    side = np.asarray([item[3] for item in metadata])
    strikes = np.asarray([item[4] for item in metadata], dtype=np.float64)
    short_series = np.asarray([item[2] for item in metadata], dtype=bool)
    legs = []
    for right in ("C", "P"):
        selected = side[codes[rows]] == right
        leg_rows, targets = rows[selected], future_rows[selected]
        strike = strikes[codes[leg_rows]]
        distance = np.abs(strike - futures_close[targets])
        # At equal distances choose the lower strike, then the regular series.
        order = np.lexsort((codes[leg_rows], short_series[codes[leg_rows]], strike, distance, targets))
        targets = targets[order]
        first = np.unique(targets, return_index=True)[1]
        best = np.full(len(timestamps), -1, dtype=np.int64)
        best[targets[first]] = leg_rows[order[first]]
        legs.append(best)
    return legs, ids, strikes


def ratio_day(path, option_path, day, dominant, option_product):
    timestamps, futures_close, month = dominant_bars(path, day, dominant)
    count = len(timestamps)
    if count == 0:
        return None
    data = {
        "ts": pa.array(timestamps),
        "trad_day": pa.repeat(pa.scalar(day, type=pa.date32()), count),
        "futures_id": pa.repeat(pa.scalar(dominant), count),
    }
    for field in list(SCHEMA)[len(data):]:
        data[field.name] = pa.nulls(count, field.type)
    options = read_bars(option_path, (*PRICES, *TOTALS)) if option_path.is_file() else None
    if options is not None and len(options):
        (call, put), ids, strikes = closest_legs(options, option_product, month, day, timestamps, futures_close)
        pair = (call >= 0) & (put >= 0)
        for name, leg in (("call", call), ("put", put)):
            indexes = ids.indices.take(pa.array(leg, mask=~pair))
            data[f"{name}_id"] = ids.dictionary.take(indexes)
            data[f"strike_{name}"] = pa.array(strikes[ids.indices.to_numpy()[leg]], mask=~pair)
        for name in (*PRICES, *TOTALS):
            option_values = values(options, name)
            combined = option_values[call] + option_values[put]
            valid = pair & np.isfinite(combined)
            if name in PRICES:
                np.divide(combined, futures_close, out=combined, where=valid)
            data[name] = pa.array(combined, mask=~valid)
        data[RATIO] = data["close"]
    return pa.table(data, schema=SCHEMA)


@dataclass(frozen=True)
class Product:
    future: Path
    option: Path
    output: Path
    days: tuple
    through: date
    missing_roll_days: int


def dominant_days(path):
    by_product = {}
    with path.open(newline="") as reader:
        for row in csv.DictReader(reader):
            if instrument := row["instrument_id"].strip():
                day = date.fromisoformat(row["trad_day"])
                by_product.setdefault(row["product_id"].upper(), {})[day] = instrument
    return by_product


def day_inputs(product, day):
    name = f"{day:%Y%m%d}.parquet"
    return product.future / name, product.option / name


def fingerprint(product, previous_through):
    """Detect amendments to an already published prefix, including late option files."""
    digest = hashlib.sha256()
    previous = digest.hexdigest()
    for day, dominant in product.days:
        inputs = []
        for path in day_inputs(product, day):
            try:
                stat = path.stat()
                inputs.append((str(path), stat.st_ino, stat.st_size, stat.st_mtime_ns))
            except FileNotFoundError:
                inputs.append((str(path),))
        digest.update(repr((day.isoformat(), dominant, inputs)).encode())
        if day <= previous_through:
            previous = digest.hexdigest()
    return digest.hexdigest(), previous


def export_product(product, overwrite):
    if not product.days:
        raise ValueError(f"no futures minutes with a published dominant contract for {product.future}")
    target = product.output
    existing = pq.ParquetFile(target) if target.exists() else None
    previous_through = date.min
    previous_hash = None
    if existing is not None:
        if not existing.schema_arrow.equals(SCHEMA):
            raise ValueError(f"{target}: existing parquet has a different schema")
        metadata = existing.schema_arrow.metadata or {}
        if b"through_trad_day" in metadata:
            previous_through = date.fromisoformat(metadata[b"through_trad_day"].decode())
        if product.through < previous_through:
            raise ValueError(f"{target}: requested end would remove published history")
        previous_hash = metadata.get(b"source_sha256")

    digest, previous = fingerprint(product, previous_through)
    reuse = not overwrite and previous_hash == previous.encode()
    if reuse and product.through == previous_through:
        return f"{target.stem} already written for {product.through}"

    schema = SCHEMA.with_metadata({
        "first_trad_day": product.days[0][0].isoformat(),
        "through_trad_day": product.through.isoformat(),
        "source_sha256": digest,
    })

    temporary = target.with_name(f".{target.name}.{uuid4().hex}.tmp")
    count = paired = missing_futures = 0
    previous_ts = None
    try:
        with temporary.open("xb") as file, pq.ParquetWriter(file, schema, compression="zstd") as writer:
            if reuse:
                for index in range(existing.num_row_groups):
                    table = existing.read_row_group(index, use_threads=False)
                    writer.write_table(table)
                    previous_ts = table["ts"][-1].as_py()
                    count += len(table)
                    paired += len(table) - table[RATIO].null_count
            chunks = []
            buffered = 0
            for day, dominant in product.days:
                if reuse and day <= previous_through:
                    continue
                future, option = day_inputs(product, day)
                table = ratio_day(future, option, day, dominant, product.option.name)
                if table is None:
                    missing_futures += 1
                    continue
                if previous_ts is not None and table["ts"][0].as_py() <= previous_ts:
                    raise ValueError(f"minutes overlap neighboring trading days on {day}")
                previous_ts = table["ts"][-1].as_py()
                chunks.append(table)
                buffered += len(table)
                count += len(table)
                paired += len(table) - table[RATIO].null_count
                if buffered >= 16_384:
                    writer.write_table(pa.concat_tables(chunks))
                    chunks.clear()
                    buffered = 0
            if chunks:
                writer.write_table(pa.concat_tables(chunks))
        if count == 0 or pq.read_metadata(temporary).num_rows != count:
            raise ValueError("invalid output row count")
        if fingerprint(product, previous_through)[0] != digest:
            raise ValueError("source partitions changed during export; retry")
        temporary.replace(target)
    except Exception as exc:
        raise RuntimeError(f"{target.stem}: {exc}") from exc
    finally:
        temporary.unlink(missing_ok=True)
    return (f"{target.stem} {count:,} rows, {paired:,} matched, "
            f"{product.missing_roll_days} days without a published dominant, "
            f"{missing_futures} days without that contract's minutes")


def build_products(args):
    tasks = []
    for exchange in EXCHANGES:
        rolls = dominant_days(args.roll / f"{exchange}_dominant.csv")
        through = min(args.end, max(day for history in rolls.values() for day in history))
        for option in sorted((args.options / exchange).iterdir()):
            if not option.is_dir() or option.name == "ZC":
                continue
            name = INDEX_FUTURES[option.name] if exchange == "ccfx" else option.name
            if args.product and name not in args.product:
                continue
            first = min(option.glob("????????.parquet"), default=None)
            if first is None:
                continue
            start = max(args.start, date.fromisoformat(first.stem))
            future = args.futures / exchange / name
            days = sorted(date.fromisoformat(path.stem) for path in future.glob("????????.parquet"))
            days = [day for day in days if start <= day <= through]
            selected = tuple((day, rolls[name][day]) for day in days if day in rolls.get(name, {}))
            if days:
                tasks.append(Product(future, option, args.output / f"{name}.parquet", selected,
                                     through, len(days) - len(selected)))
    return tasks


def publish(tasks, args):
    tasks.sort(key=lambda task: len(task.days), reverse=True)
    print(f"Writing {len(tasks)} products through {args.end} to {args.output}", flush=True)
    failed = []
    with ProcessPoolExecutor(max_workers=args.workers) as workers:
        exports = {workers.submit(export_product, product, args.overwrite): product for product in tasks}
        for number, result in enumerate(as_completed(exports), 1):
            try:
                message = result.result()
            except Exception as exc:
                failed.append(exports[result].output.stem)
                message = str(exc)
            print(f"[{number}/{len(tasks)}] {message}", flush=True)
    if failed:
        raise SystemExit(f"Failed products: {', '.join(sorted(failed))}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--futures", type=Path, default=Path(SITE["roots"]["cn_archive"]))
    parser.add_argument("--options", type=Path, default=Path(SITE["roots"]["cn_option_archive"]))
    parser.add_argument("--roll", type=Path, default=RUNTIME / "roll/result")
    parser.add_argument("--futures-state", type=Path, default=RUNTIME / "cn_daily_state.json")
    parser.add_argument("--options-state", type=Path, default=RUNTIME / "cn_options_1min_state.json")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    parser.add_argument("--start", type=date.fromisoformat, default=date.min)
    parser.add_argument("--end", type=date.fromisoformat, help="default: latest day completed by both archives")
    parser.add_argument("--product", type=str.upper, action="append")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--overwrite", action="store_true", help="rebuild history through the selected end")
    args = parser.parse_args()
    if args.end is None:
        futures_day = json.loads(args.futures_state.read_text())["last_done"]
        options_day = json.loads(args.options_state.read_text())["last_trad_day"]
        args.end = min(date.fromisoformat(futures_day), date.fromisoformat(options_day))
    if args.start > args.end or args.workers <= 0:
        parser.error("invalid date range or number of workers")
    if args.output.resolve() in {args.futures.resolve(), args.options.resolve()}:
        parser.error("output must be separate from the contract archives")
    args.output.mkdir(parents=True, exist_ok=True)
    with (args.output / ".export.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.start != date.min and any(args.output.glob("*.parquet")):
            parser.error("--start requires a separate, empty output directory")
        tasks = build_products(args)
        if not tasks:
            parser.error("no products matched")
        publish(tasks, args)


if __name__ == "__main__":
    main()
