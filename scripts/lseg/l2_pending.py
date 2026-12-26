#!/usr/bin/env python3
"""Which Normalized LL2 daily files l2-daily still has to process (upstream files arrive up to weeks late).

  l2_pending.py plan   --done done.tsv --from DAY --to DAY --out RUN_DIR
  l2_pending.py commit --done done.tsv --run RUN_DIR
  l2_pending.py notified --run RUN_DIR --notified overdue_notified.tsv

plan lists the remote product directories once and writes to RUN_DIR
  todo.tsv     (product, day) with data upstream and not in done.tsv
  groups.tsv   todo as runs of consecutive days: start, end, days (comma), products (comma)
  overdue.tsv  (product, day) without data upstream OVERDUE_DAYS after the day, not notified before;
               Saturdays and products without any data in the window are left out
commit adds the todo pairs that RUN_DIR/wash.log reports as washed to done.tsv; it is called only after
wash and delivery succeeded, so anything else is tried again by the next run.
"""
import argparse
import datetime as dt
import json
import os
import re
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

BASE = "http://10.61.20.12/public/users/u158/public/lseg_data/future_daily/normalisedLL2/"
OVERDUE_DAYS = 5
HEADER_ONLY = 1000  # a file without rows is a 236-byte gzip of the header
ROW = re.compile(r'href="([A-Za-z0-9]+)_(\d{4}-\d\d-\d\d)_normll2\.csv\.gz"[^\n]*?\s([\d.]+[KMGT]?)\s*$', re.M)


def parse_listing(html):
    """{day: bytes} (rounded by the listing); a zero-byte file is a placeholder."""
    unit = {"K": 1e3, "M": 1e6, "G": 1e9, "T": 1e12}
    return {day: int(float(size.rstrip("KMGT")) * unit.get(size[-1], 1)) for _, day, size in ROW.findall(html)}


def pairs(path):
    if not os.path.exists(path):
        return set()
    with open(path) as f:
        return {tuple(line.split("\t")[:2]) for line in f.read().splitlines() if line}


def day_range(start, end):
    a, b = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
    return [str(a + dt.timedelta(i)) for i in range((b - a).days + 1)]


def plan(remote, done, days, today, notified=frozenset()):
    """remote: {product: {day: bytes}} -> (todo, overdue)."""
    todo, overdue = [], []
    for product, listing in sorted(remote.items()):
        active = any(listing.get(d, 0) > HEADER_ONLY for d in days)
        for d in days:
            if listing.get(d):
                if (product, d) not in done:
                    todo.append((product, d))
                continue
            day = dt.date.fromisoformat(d)
            if active and day.weekday() != 5 and (today - day).days >= OVERDUE_DAYS and (product, d) not in notified:
                overdue.append((product, d))
    return todo, overdue


def groups(todo):
    out = []
    for d in sorted({d for _, d in todo}):
        prev = str(dt.date.fromisoformat(d) - dt.timedelta(1))
        if out and out[-1][-1] == prev:
            out[-1].append(d)
        else:
            out.append([d])
    return [(g[0], g[-1], ",".join(g), ",".join(sorted({p for p, d in todo if d in g}))) for g in out]


def washed(log):
    """Units the wash reports as being in the database (it leaves out files younger than 10 minutes)."""
    done = set()
    for line in log.splitlines():
        if line.startswith("{") and '"unit"' in line:
            r = json.loads(line)
            if r.get("status") in ("washed", "kept_existing", "no_book"):
                done.add(tuple(r["unit"].split(":")))
    return done


def write(path, rows):
    with open(path, "w") as f:
        f.writelines("\t".join(r) + "\n" for r in rows)


def append(path, rows):
    with open(path, "a") as f:
        f.writelines("\t".join(r) + "\n" for r in rows)
        f.flush()
        os.fsync(f.fileno())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["plan", "commit", "notified"])
    ap.add_argument("--done")
    ap.add_argument("--notified")
    ap.add_argument("--from", dest="start")
    ap.add_argument("--to", dest="end")
    ap.add_argument("--out")
    ap.add_argument("--run")
    a = ap.parse_args()
    if a.command == "commit":
        with open(os.path.join(a.run, "wash.log"), errors="replace") as f:
            new = (pairs(os.path.join(a.run, "todo.tsv")) & washed(f.read())) - pairs(a.done)
        append(a.done, sorted(new))
        print(len(new))
        return
    if a.command == "notified":
        append(a.notified, sorted(pairs(os.path.join(a.run, "overdue.tsv"))))
        return
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    get = lambda path: opener.open(BASE + path, timeout=60).read().decode()
    products = sorted(set(re.findall(r'href="([A-Za-z0-9]+)/"', get(""))))
    if not products:
        sys.exit("no product directories upstream")
    with ThreadPoolExecutor(4) as pool:
        remote = dict(zip(products, pool.map(lambda p: parse_listing(get(p + "/")), products)))
    if not any(remote.values()):
        sys.exit("no daily file recognised in the upstream listings")
    todo, overdue = plan(remote, pairs(a.done), day_range(a.start, a.end), dt.datetime.now(dt.timezone.utc).date(),
                         pairs(a.notified) if a.notified else set())
    write(os.path.join(a.out, "todo.tsv"), todo)
    write(os.path.join(a.out, "groups.tsv"), groups(todo))
    write(os.path.join(a.out, "overdue.tsv"), overdue)
    print(f"{len(products)} products, {len(todo)} files to process, {len(overdue)} newly overdue")


if __name__ == "__main__":
    main()
