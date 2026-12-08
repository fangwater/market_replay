#!/usr/bin/env python3
"""Archive the IB US stock and ETF minute feed and serve local job status."""

import argparse
import calendar
import fcntl
import hashlib
import json
import logging
import math
import os
import signal
import tempfile
import tomllib
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import groupby
from pathlib import Path
from threading import Event, Thread
from typing import NamedTuple

import pandas_market_calendars as market_calendars
import pyarrow as pa
import pyarrow.parquet as pq
import pymysql

SOURCE = "ib_data.minute_data_stock"
FREQUENCIES = {"1min": 1, "5min": 5, "15min": 15, "1h": 60, "1day": None}
SCHEMA = pa.schema([
    ("con_id", pa.string()), ("symbol", pa.string()), ("exchange", pa.string()),
    ("ts", pa.int64()), ("end_ts", pa.int64()), ("open", pa.float64()),
    ("high", pa.float64()), ("low", pa.float64()), ("close", pa.float64()),
    ("volume", pa.float64()), ("source_minutes", pa.int32()),
], metadata={b"source": SOURCE.encode(), b"session": b"NYSE RTH", b"time_unit": b"UTC Unix seconds",
             b"baseline_version": b"1"})


@dataclass(frozen=True)
class Config:
    output_root: Path
    ib_env: Path
    start_date: date
    status_port: int
    settle_minutes: int
    refresh_sessions: int
    poll_seconds: int


@dataclass(frozen=True)
class Session:
    day: date
    start: datetime
    end: datetime

    @property
    def partition(self):
        return self.day.strftime("%Y%m%d")

    @property
    def minutes(self):
        return (self.end - self.start) // timedelta(minutes=1)


class Bar(NamedTuple):
    con_id: str
    symbol: str
    exchange: str | None
    ts: int
    end_ts: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    source_minutes: int


def sessions(start, end):
    if start > end:
        return []
    schedule = market_calendars.get_calendar("NYSE").schedule(start, end)
    return [Session(day.date(), row.market_open.to_pydatetime(), row.market_close.to_pydatetime())
            for day, row in schedule.iterrows()]


@contextmanager
def writer_lock(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


@contextmanager
def ib_connection(env):
    values = {
        key.strip(): value.strip()
        for key, value in (line.split("=", 1) for line in env.read_text().splitlines()
                           if line.strip() and not line.lstrip().startswith("#"))
    }
    with pymysql.connect(
        host=values["IB_MYSQL_HOST"], port=int(values["IB_MYSQL_PORT"]),
        user=values["IB_MYSQL_USER"], password=values["IB_MYSQL_PASSWORD"],
        database=values["IB_MYSQL_DATABASE"], charset="utf8mb4", autocommit=True,
        connect_timeout=10, read_timeout=60, write_timeout=15,
    ) as conn, conn.cursor() as cursor:
        cursor.execute("SET SESSION time_zone = '+00:00'")
        cursor.execute("SET SESSION MAX_EXECUTION_TIME = 45000")
        cursor.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cursor.execute("SET SESSION TRANSACTION READ ONLY")
        yield conn


def stock_rows(conn, con_ids, session):
    if not con_ids:
        return
    placeholders = ",".join(["%s"] * len(con_ids))
    with conn.cursor(pymysql.cursors.SSCursor) as cursor:
        cursor.execute(f"""
            SELECT t.con_id, t.symbol, t.exchange, t.`utc_time`, t.`timestamp`,
                   t.open, t.high, t.low, t.close, t.volume
            FROM minute_data_stock t FORCE INDEX(uk_conid_utctime)
            WHERE t.con_id IN ({placeholders}) AND t.`utc_time` >= %s AND t.`utc_time` < %s
              AND t.sec_type = 'STK'
            ORDER BY t.con_id, t.`utc_time`
        """, (*con_ids, session.start.replace(tzinfo=None), session.end.replace(tzinfo=None)))
        yield from cursor


def minute_bars(rows, stats):
    previous_ts = None
    for con_id, symbol, exchange, stamp, millis, opening, high, low, close, volume in rows:
        stats["source_rows"] += 1
        numbers = (opening, high, low, close, volume)
        if (not con_id or not symbol or not isinstance(stamp, datetime) or stamp.second
                or stamp.microsecond or any(value is None or not math.isfinite(value) for value in numbers)
                or not (0 < low <= min(opening, close) <= max(opening, close) <= high) or volume < 0):
            stats["rejected_rows"] += 1
            continue
        ts = calendar.timegm(stamp.utctimetuple())
        if millis not in (None, 0, ts * 1000):
            stats["rejected_rows"] += 1
            continue
        if previous_ts is not None and ts <= previous_ts:
            raise ValueError(f"non-increasing IB minutes for con_id={con_id}")
        previous_ts = ts
        yield Bar(con_id, symbol, exchange, ts, ts + 60, opening, high, low, close, volume, 1)


def aggregate(minutes):
    first, last = minutes[0], minutes[-1]
    return Bar(first.con_id, first.symbol, first.exchange, first.ts, last.end_ts, first.open,
               max(row.high for row in minutes), min(row.low for row in minutes),
               last.close, math.fsum(row.volume for row in minutes), len(minutes))


def intraday_bars(minutes, width):
    segment_start = 0
    for index in range(1, len(minutes) + 1):
        if index == len(minutes) or minutes[index].ts != minutes[index - 1].end_ts:
            for left in range(segment_start, index, width):
                yield aggregate(minutes[left:min(left + width, index)])
            segment_start = index


def write_session(stage, session, rows):
    counts = dict.fromkeys(FREQUENCIES, 0)
    stats = dict(source_rows=0, rejected_rows=0, contracts=0, full_session_contracts=0)
    buffers = {name: [] for name in FREQUENCIES}
    with ExitStack() as stack:
        writers = {name: stack.enter_context(pq.ParquetWriter(
            stage / f"baseline_data_{name}.parquet", SCHEMA, compression="zstd"
        )) for name in FREQUENCIES}

        def flush(name):
            rows = buffers[name]
            if rows:
                columns = [pa.array(values, type=field.type) for values, field in zip(zip(*rows), SCHEMA)]
                writers[name].write_batch(pa.RecordBatch.from_arrays(columns, schema=SCHEMA))
                counts[name] += len(rows)
                rows.clear()

        for _, contract_rows in groupby(rows, key=lambda row: row[0]):
            minutes = list(minute_bars(contract_rows, stats))
            if not minutes:
                continue
            stats["contracts"] += 1
            stats["full_session_contracts"] += len(minutes) == session.minutes
            for name, width in FREQUENCIES.items():
                if width == 1:
                    buffers[name].extend(minutes)
                elif width is None:
                    buffers[name].append(aggregate(minutes))
                else:
                    buffers[name].extend(intraday_bars(minutes, width))
                if len(buffers[name]) >= 32768:
                    flush(name)

        for name in FREQUENCIES:
            flush(name)
    return counts, stats


def export_session(conn, con_ids, root, session):
    versions = root / ".versions"
    versions.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=versions, prefix=".building-") as tmp:
        stage = Path(tmp)
        counts, stats = write_session(stage, session, stock_rows(conn, con_ids, session))
        if not counts["1min"]:
            if stats["source_rows"]:
                raise ValueError(f"all IB minutes rejected for {session.day}")
            return None
        hashes = {}
        for path in sorted(stage.glob("*.parquet")):
            with path.open("rb") as file:
                hashes[path.name] = hashlib.file_digest(file, "sha256").hexdigest()
        manifest = {"source": SOURCE, "session": str(session.day), "open_utc": session.start.isoformat(),
                    "close_utc": session.end.isoformat(), "expected_minutes": session.minutes,
                    "rows": counts, "sha256": hashes, **stats}
        content = json.dumps(manifest, sort_keys=True, indent=2) + "\n"
        digest = hashlib.sha256(content.encode()).hexdigest()
        target = versions / f"{session.partition}-{digest}"
        if not target.exists():
            (stage / "manifest.json").write_text(content)
            stage.chmod(versions.stat().st_mode & 0o770)
            stage.rename(target)
        day_path = root / session.partition
        if day_path.resolve() != target.resolve():
            pending = root / stage.name
            try:
                pending.symlink_to(target.relative_to(root), target_is_directory=True)
                pending.replace(day_path)
            finally:
                pending.unlink(missing_ok=True)
        return manifest


def export_sessions(config, work, stop):
    if not work:
        return True
    complete = True
    with writer_lock(config.output_root), ib_connection(config.ib_env) as conn:
        for session in work:
            if stop.is_set():
                return False
            conn.begin()
            try:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT DISTINCT con_id FROM minute_data_stock FORCE INDEX(uk_conid_utctime)")
                    con_ids = [row[0] for row in cursor.fetchall()]
                manifest = export_session(conn, con_ids, config.output_root, session)
            finally:
                conn.rollback()
            if manifest is None:
                logging.warning("%s waiting for IB source rows", session.day)
                complete = False
            else:
                logging.info("%s contracts=%d full_sessions=%d rejected_rows=%d rows=%s",
                             session.day, manifest["contracts"], manifest["full_session_contracts"],
                             manifest["rejected_rows"], manifest["rows"])
    return complete


def serve(config, stop):
    status = {"state": "starting", "source": SOURCE}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/status":
                self.send_error(404)
                return
            body = json.dumps(status).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    def missing(session):
        return not (config.output_root / session.partition / "manifest.json").is_file()

    refreshed_through = None
    last_attempt = last_finished = None
    with ThreadingHTTPServer(("127.0.0.1", config.status_port), Handler) as http:
        http_thread = Thread(target=http.serve_forever, daemon=True)
        http_thread.start()
        try:
            while not stop.is_set():
                now = datetime.now(UTC)
                eligible = []
                expected = None
                error = None
                state = "idle"
                try:
                    eligible = [session for session in sessions(config.start_date, now.date())
                                if session.end + timedelta(minutes=config.settle_minutes) <= now]
                    expected = eligible[-1].day if eligible else None
                    work = {session.day: session for session in eligible if missing(session)}
                    if expected != refreshed_through:
                        work.update((session.day, session) for session in eligible[-config.refresh_sessions:])
                    if work:
                        last_attempt = datetime.now(UTC).isoformat()
                        status = {**status, "state": "running", "last_attempt_utc": last_attempt}
                        export_sessions(config, [work[day] for day in sorted(work)], stop)
                        refreshed_through = expected
                        last_finished = datetime.now(UTC).isoformat()
                except BlockingIOError:
                    state = "backfill_running"
                except Exception as exc:
                    state, error = "error", str(exc)
                    logging.exception("IB stock baseline run failed")
                pending = [str(session.day) for session in eligible if missing(session)]
                latest = next((session for session in reversed(eligible) if not missing(session)), None)
                status = {"state": "waiting_for_source" if pending and state == "idle" else state,
                          "source": SOURCE, "expected_session": str(expected) if expected else None,
                          "latest_session": str(latest.day) if latest else None, "missing_sessions": pending,
                          "last_attempt_utc": last_attempt, "last_finished_utc": last_finished, "error": error}
                stop.wait(config.poll_seconds)
        finally:
            http.shutdown()
            http_thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    backfill = commands.add_parser("backfill")
    backfill.add_argument("--start", type=date.fromisoformat, required=True)
    backfill.add_argument("--end", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    raw = tomllib.loads(args.config.read_text())
    raw["output_root"] = Path(raw["output_root"])
    raw["ib_env"] = Path(raw["ib_env"])
    config = Config(**raw)
    if config.poll_seconds <= 0 or config.refresh_sessions <= 0 or config.settle_minutes < 0:
        parser.error("poll_seconds and refresh_sessions must be positive, settle_minutes nonnegative")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    if args.command == "serve":
        serve(config, stop)
        return 0
    if args.start > args.end or args.end > datetime.now(UTC).date():
        parser.error("backfill requires start <= end <= today")
    work = sessions(args.start, args.end)
    if work and work[-1].end + timedelta(minutes=config.settle_minutes) > datetime.now(UTC):
        parser.error("backfill includes a session still within the source settle window")
    try:
        return 0 if export_sessions(config, work, stop) else 1
    except BlockingIOError:
        parser.error("another stock baseline writer is already running")


if __name__ == "__main__":
    raise SystemExit(main())
