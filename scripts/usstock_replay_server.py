#!/usr/bin/env python3
"""Build US-stock baselines from LSEG Normalized Time and Sales daily ticks."""

import argparse
import fcntl
import gzip
import hashlib
import json
import logging
import math
import os
import re
import signal
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from urllib.parse import quote, unquote
from urllib.request import ProxyHandler, Request, build_opener

import pandas_market_calendars as market_calendars
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq

if __package__:
    from . import mr_config, usstock_raw_daily, usstock_raw_hfq
    from .usstock_aggregate_baseline import FREQUENCIES, aggregate_table
else:
    import mr_config
    import usstock_raw_daily
    import usstock_raw_hfq
    from usstock_aggregate_baseline import FREQUENCIES, aggregate_table

SOURCE = "LSEG Normalized Time and Sales"
SCHEMA_VERSION = 2
VENUES = {"O": "NASDAQ", "N": "NYSE", "P": "ARCA", "BAT": "BZX"}
SOURCE_FIELDS = {"#RIC": pa.string(), "Type": pa.string(), "Date-Time": pa.timestamp("ns", "UTC"),
                 "Price": pa.string(), "Volume": pa.string()}
SCHEMA = pa.schema([
    ("ric", pa.string()), ("venue", pa.string()), ("ts", pa.int64()),
    ("open", pa.float64()), ("high", pa.float64()), ("low", pa.float64()), ("close", pa.float64()),
    ("volume", pa.float64()), ("amount", pa.float64()), ("count", pa.int64()),
    ("vwap", pa.float64()), ("n_seconds", pa.int64()),
], metadata={b"source": SOURCE.encode(), b"session": b"NYSE RTH", b"time_unit": b"UTC Unix seconds"})
NS_PER_MINUTE = 60_000_000_000


@dataclass(frozen=True)
class Config:
    output_root: Path
    source_root: str
    scratch_root: Path
    start_date: date
    status_port: int
    refresh_sessions: int
    poll_seconds: int
    # LSEG RAW daily pipeline settings (scripts/usstock_raw_daily.py), run in its own thread.
    raw_config: dict | None = None


@dataclass(frozen=True)
class DailyFile:
    ric: str
    day: date
    url: str
    listing_stamp: str

    @property
    def venue(self):
        return VENUES[self.ric.rsplit(".", 1)[1]]

    @property
    def label(self):
        return self.day.strftime("%Y%m%d")

    def partition(self, root):
        return root / self.venue / self.ric / self.label


def http_client():
    return build_opener(ProxyHandler({}))


def directory_links(client, url):
    with client.open(url, timeout=30) as response:
        html = response.read().decode()
    for href, stamp in re.findall(r'<a href="([^"]+)">[^<]*</a>([^\r\n]*)', html):
        yield unquote(href), stamp.strip()


def inventory(root, start, end, wanted):
    client = http_client()
    root = root.rstrip("/") + "/"
    rics = sorted({name[:-1] for name, _ in directory_links(client, root)
                   if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.^-]*\.(?:O|N|P|BAT)/", name)})
    if not rics or wanted.difference(rics):
        raise ValueError(f"LSEG listing does not contain requested RICs {sorted(wanted.difference(rics))}")
    files = {}
    for ric in rics:
        if wanted and ric not in wanted:
            continue
        folder = root + quote(ric) + "/"
        for name, stamp in directory_links(client, folder):
            match = re.fullmatch(re.escape(ric) + r"_(\d{4}-\d{2}-\d{2})_tick\.csv\.gz", name)
            if match:
                day = date.fromisoformat(match[1])
                if start <= day <= end:
                    files[(day, ric)] = DailyFile(ric, day, folder + quote(name), stamp)
    return sorted(files.values(), key=lambda file: (file.day, file.ric)), len(wanted or rics)


def sessions(start, end, now):
    if start > end:
        return {}
    schedule = market_calendars.get_calendar("NYSE").schedule(start, end)
    return {day.date(): (int(row.market_open.timestamp()), int(row.market_close.timestamp()))
            for day, row in schedule.iterrows() if row.market_close <= now}


def fingerprint(response):
    return {"bytes": int(response.headers["Content-Length"]), "etag": response.headers.get("ETag"),
            "last_modified": response.headers.get("Last-Modified")}


def remote_head(client, url):
    with client.open(Request(url, method="HEAD"), timeout=30) as response:
        return fingerprint(response)


def download(client, url, dest, remote):
    digest = hashlib.sha256()
    with client.open(url, timeout=60) as response, dest.open("wb") as output:
        if fingerprint(response) != remote:
            raise ValueError("source changed after HEAD")
        while chunk := response.read(1024 * 1024):
            output.write(chunk)
            digest.update(chunk)
    if dest.stat().st_size != remote["bytes"] or remote_head(client, url) != remote:
        raise ValueError("source changed during download")
    return digest.hexdigest()


@dataclass
class Minute:
    first_ns: int
    last_ns: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    amount: float = 0.0
    count: int = 0

    def add(self, ns, price, volume):
        if ns < self.first_ns:
            self.first_ns, self.open = ns, price
        if ns >= self.last_ns:
            self.last_ns, self.close = ns, price
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.volume += volume
        self.amount += price * volume
        self.count += 1


def minute_table(path, file, session):
    minutes = {}
    observed_minutes = set()
    stats = dict(source_rows=0, rth_trade_rows=0, rejected_trade_rows=0, rth_correction_rows=0)
    start, close = (pa.scalar(t, pa.timestamp("s", "UTC")) for t in session)
    convert = arrow_csv.ConvertOptions(include_columns=list(SOURCE_FIELDS), column_types=SOURCE_FIELDS,
                                       strings_can_be_null=True, null_values=[""])
    with gzip.open(path, "rb") as stream:
        if not stream.peek(1):
            return pa.Table.from_pylist([], schema=SCHEMA), stats
        batches = arrow_csv.open_csv(stream, read_options=arrow_csv.ReadOptions(block_size=4 * 1024 * 1024),
                                     parse_options=arrow_csv.ParseOptions(newlines_in_values=True),
                                     convert_options=convert)
        for batch in batches:
            stats["source_rows"] += batch.num_rows
            ric, types, stamp, prices, volumes = batch.columns
            if pc.any(pc.fill_null(pc.not_equal(ric, file.ric), True)).as_py():
                raise ValueError("unexpected RIC in LSEG source file")
            in_session = pc.and_(pc.greater_equal(stamp, start), pc.less(stamp, close))
            session_ns = pc.cast(pc.filter(stamp, in_session), pa.int64())
            observed_minutes.update(minute * 60 for minute in pc.unique(pc.divide(session_ns, NS_PER_MINUTE)).to_pylist())
            corrections = pc.filter(types, pc.and_(in_session, pc.equal(types, "Correction")))
            stats["rth_correction_rows"] += len(corrections)
            selected = pc.and_(in_session, pc.equal(types, "Trade"))
            trade_times = pc.cast(pc.filter(stamp, selected), pa.int64()).to_pylist()
            stats["rth_trade_rows"] += len(trade_times)
            for ns, price, volume in zip(trade_times, pc.filter(prices, selected).to_pylist(),
                                         pc.filter(volumes, selected).to_pylist()):
                try:
                    price, volume = float(price), float(volume)
                    valid = price > 0 and volume > 0 and math.isfinite(price * volume)
                except (TypeError, ValueError):
                    valid = False
                if not valid:
                    stats["rejected_trade_rows"] += 1
                    continue
                ts = (ns // NS_PER_MINUTE) * 60
                bar = minutes.get(ts)
                if bar is None:
                    bar = minutes[ts] = Minute(ns, ns, price, price, price, price)
                bar.add(ns, price, volume)
    records = []
    for ts in sorted(observed_minutes):
        bar = minutes.get(ts)
        values = (dict(open=bar.open, high=bar.high, low=bar.low, close=bar.close, volume=bar.volume,
                       amount=bar.amount, count=bar.count, vwap=bar.amount / bar.volume) if bar else
                  dict(volume=0.0, amount=0.0, count=0))
        records.append(dict(ric=file.ric, venue=file.venue, ts=ts, n_seconds=60, **values))
    return pa.Table.from_pylist(records, schema=SCHEMA), stats


def read_manifest(partition):
    try:
        manifest = json.loads((partition / "manifest.json").read_text())
        return manifest if manifest.get("schema_version") == SCHEMA_VERSION else None
    except FileNotFoundError:
        return None


def publish_frequency_paths(root, file):
    partition = file.partition(root)
    for frequency in ("1min", *FREQUENCIES):
        family = f"baseline_data_{frequency}"
        source = partition / f"{family}.parquet"
        path = root / family / file.venue / file.ric / f"{file.label}.parquet"
        target = Path(os.path.relpath(source, path.parent))
        if not source.is_file():
            raise FileNotFoundError(source)
        if path.is_symlink() and path.readlink() == target:
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.symlink_to(target)


def publish(root, file, session, table, stats, remote, source_hash):
    partition = file.partition(root)
    versions = partition.parent / ".versions"
    versions.mkdir(parents=True, exist_ok=True)
    tables = {"1min": table}
    for frequency in FREQUENCIES:
        tables[frequency] = aggregate_table(table, frequency, str(file.day))[0] if len(table) else table

    with tempfile.TemporaryDirectory(dir=versions, prefix=".building-") as folder:
        stage = Path(folder)
        hashes = {}
        for frequency, result in tables.items():
            name = f"baseline_data_{frequency}.parquet"
            pq.write_table(result, stage / name, compression="zstd")
            with (stage / name).open("rb") as saved:
                hashes[name] = hashlib.file_digest(saved, "sha256").hexdigest()
        manifest = dict(source=SOURCE, schema_version=SCHEMA_VERSION, source_url=file.url,
                        remote=remote, listing_stamp=file.listing_stamp,
                        compressed_source_sha256=source_hash, ric=file.ric, venue=file.venue, session=str(file.day),
                        open_ts=session[0], close_ts=session[1], trade_corrections_applied=False,
                        rows={name: len(result) for name, result in tables.items()}, sha256=hashes, **stats)
        content = json.dumps(manifest, sort_keys=True, indent=2) + "\n"
        version = versions / f"{file.label}-{hashlib.sha256(content.encode()).hexdigest()}"
        if not version.exists():
            (stage / "manifest.json").write_text(content)
            stage.chmod(versions.stat().st_mode & 0o770)
            stage.rename(version)
        if partition.resolve() != version.resolve():
            pending = partition.parent / stage.name
            try:
                pending.symlink_to(version.relative_to(partition.parent), target_is_directory=True)
                pending.replace(partition)
            finally:
                pending.unlink(missing_ok=True)
    publish_frequency_paths(root, file)
    return manifest


@contextmanager
def writer_lock(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def process_file(root, file, session, old, scratch):
    client = http_client()
    remote = remote_head(client, file.url)
    if old and old["remote"] == remote and old["listing_stamp"] == file.listing_stamp:
        return old
    if not remote["bytes"]:
        raise ValueError("source is a zero-byte placeholder")
    with tempfile.TemporaryDirectory(dir=scratch, prefix=".tick-") as folder:
        source = Path(folder) / "source.csv.gz"
        source_hash = download(client, file.url, source, remote)
        table, stats = minute_table(source, file, session)
    manifest = publish(root, file, session, table, stats, remote, source_hash)
    logging.info("%s %s source_rows=%d valid_trades=%d bars=%s", file.day, file.ric,
                 stats["source_rows"], stats["rth_trade_rows"] - stats["rejected_trade_rows"], manifest["rows"])
    return manifest


def run(config, start, end, rics, stop, status):
    files, ric_count = inventory(config.source_root, start, end, rics)
    windows = sessions(start, end, datetime.now(UTC))
    work = [file for file in files if file.day in windows]
    available = Counter(file.day for file in work)
    published = Counter()
    failures = []
    latest = max(available, default=None)
    recent = set(sorted(available)[-config.refresh_sessions:])

    def report(state):
        last_done = max(published, default=None)
        return dict(state=state, source=SOURCE, source_root=config.source_root, source_rics=ric_count,
                    latest_source_session=str(latest) if latest else None,
                    latest_published_session=str(last_done) if last_done else None,
                    latest_source_rics=available.get(latest, 0), latest_published_rics=published.get(latest, 0),
                    published_partitions=published.total(), listed_partitions=len(work),
                    failed_partitions=len(failures), failures=failures[:10], checked_at=datetime.now(UTC).isoformat())

    def task(file):
        old = None
        try:
            old = read_manifest(file.partition(config.output_root))
            if stop.is_set():
                return file, old, None
            if old:
                publish_frequency_paths(config.output_root, file)
                if file.day not in recent and old["listing_stamp"] == file.listing_stamp:
                    return file, old, None
            return file, process_file(config.output_root, file, windows[file.day], old, scratch), None
        except Exception as error:
            logging.error("%s %s %s", file.day, file.ric, error)
            return file, old, str(error)

    status.update(report("running"))
    config.scratch_root.mkdir(parents=True, exist_ok=True)
    with writer_lock(config.output_root), tempfile.TemporaryDirectory(dir=config.scratch_root, prefix=".tas-") as scratch:
        with ThreadPoolExecutor(max_workers=2) as pool:
            for file, manifest, error in pool.map(task, work):
                if manifest:
                    published[file.day] += 1
                if error:
                    failures.append(dict(day=str(file.day), ric=file.ric, error=error))
                status.update(report("running"))
    state = "error" if failures else "idle" if latest else "waiting_for_source"
    status.update(report(state))
    return not failures


def raw_loop(config, stop, status):
    """Run the RAW daily cycle until stopped; it has its own poll interval and status."""
    raw_config = config.raw_config
    poll = int(raw_config.get("poll_seconds", 1800))
    status["raw"] = {"state": "starting"}

    def report(**fields):
        # Replace rather than mutate so /status can serialize a consistent snapshot.
        status["raw"] = {**status["raw"], **fields, "checked_at": datetime.now(UTC).isoformat()}

    while not stop.is_set():
        try:
            usstock_raw_daily.daily_cycle(raw_config, stop, report, after=usstock_raw_hfq.cycle)
            status["raw"] = {k: v for k, v in status["raw"].items() if k != "error"}
        except BlockingIOError:
            report(state="backfill_running")
        except Exception as error:
            report(state="error", error=str(error))
            logging.exception("LSEG RAW daily run failed")
        stop.wait(poll)


def serve(config, stop):
    status = {"state": "starting", "source": SOURCE}
    raw_thread = None
    if config.raw_config:
        raw_thread = Thread(target=raw_loop, args=(config, stop, status), name="raw-daily", daemon=True)
        raw_thread.start()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/status":
                self.send_error(404)
                return
            body = json.dumps(status.copy()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", config.status_port), Handler) as http:
        thread = Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            while not stop.is_set():
                try:
                    run(config, config.start_date, datetime.now(UTC).date(), set(), stop, status)
                    status.pop("error", None)
                except BlockingIOError:
                    status["state"] = "backfill_running"
                except Exception as error:
                    status.update(state="error", error=str(error))
                    logging.exception("LSEG stock baseline run failed")
                stop.wait(config.poll_seconds)
        finally:
            http.shutdown()
            thread.join()
            if raw_thread:
                # A running RAW subprocess finishes or is killed by PM2; its staging is
                # discarded and rebuilt by the next cycle.
                raw_thread.join(timeout=150)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path,
                        help="config/market_replay.toml (default: $MARKET_REPLAY_CONFIG)")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    backfill = commands.add_parser("backfill")
    backfill.add_argument("--start", type=date.fromisoformat, required=True)
    backfill.add_argument("--end", type=date.fromisoformat, required=True)
    backfill.add_argument("--ric", action="append", default=[])
    args = parser.parse_args()
    site = mr_config.load(args.config)
    config = Config(**mr_config.usstock_server(site), raw_config=mr_config.usstock_raw(site))
    if config.poll_seconds <= 0 or config.refresh_sessions <= 0:
        parser.error("poll_seconds and refresh_sessions must be positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    if args.command == "serve":
        serve(config, stop)
        return 0
    if args.start > args.end or args.end > datetime.now(UTC).date():
        parser.error("backfill requires start <= end <= today")
    status = {}
    try:
        success = run(config, args.start, args.end, set(args.ric), stop, status)
    except BlockingIOError:
        parser.error("another stock baseline writer is already running")
    print(json.dumps(status, indent=2))
    return 0 if success and status["listed_partitions"] and not stop.is_set() else 1


if __name__ == "__main__":
    raise SystemExit(main())
