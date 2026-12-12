"""Scale run: 10M+ source changes, loaded into the table one chunk at a time, then checked against an independent recount.

The rows are SIMULATED: the column values are the real flights repeated many times under new keys, and the inserts,
updates, deletes, duplicates and late deliveries are generated here. Only one chunk is ever held in pandas.

    python fetch_data.py && python scripts/scale_run.py                 # full size
    python scripts/scale_run.py --changes 100000 --chunk 20000          # quick try
"""
import argparse, json, os, platform, shutil, sys, threading, time
from pathlib import Path
import numpy as np, pandas as pd
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cdclake.source import COLS, load_flights
from cdclake.table import Table, spark


def chunks(base, changes, chunk, seed=0, p_update=0.27, p_delete=0.03, p_dup=0.01, p_late=0.005):
    """Yield one delivery (a DataFrame of events) at a time. Late events are held back and sent with the next chunk."""
    rng = np.random.default_rng(seed)
    alive = np.zeros(changes, dtype=bool)          # alive[id]: the source still has this row (there are fewer ids than changes)
    next_id = lsn = 0
    held = None
    while lsn < changes:
        n = min(chunk, changes - lsn)
        live = np.flatnonzero(alive[:next_id])
        n_upd = min(int(n * p_update), len(live)); n_del = min(int(n * p_delete), len(live) - n_upd)
        picked = rng.choice(live, n_upd + n_del, replace=False)     # one change per key in a chunk
        n_ins = n - n_upd - n_del
        new_ids = np.arange(next_id, next_id + n_ins); next_id += n_ins
        ids = np.concatenate([new_ids, picked])
        ops = np.repeat(["I", "U", "D"], [n_ins, n_upd, n_del])
        alive[new_ids] = True; alive[picked[n_upd:]] = False
        order = rng.permutation(n)                                  # commit order at the source
        ids, ops = ids[order], ops[order]
        ev = base[COLS].iloc[ids % len(base)].reset_index(drop=True)
        upd = ops == "U"
        ev.loc[upd, "arr_delay"] = ev.loc[upd, "arr_delay"].fillna(0) + rng.integers(-15, 40, upd.sum())
        ev.insert(0, "key", "f" + pd.Series(ids).astype(str))
        ev.insert(0, "op", ops)
        ev.insert(0, "lsn", np.arange(lsn + 1, lsn + n + 1))
        lsn += n
        late = rng.random(n) < p_late
        parts = [ev[~late], ev[~late].sample(frac=p_dup, random_state=int(rng.integers(1 << 31)))]
        if held is not None: parts.append(held)
        held = ev[late]
        if lsn >= changes: parts.append(held)                       # nothing comes after the last chunk
        yield pd.concat(parts).sample(frac=1, random_state=int(rng.integers(1 << 31))).reset_index(drop=True)


def tree_rss_mb(root):
    """Resident memory of a process and everything it started (Python plus the Spark JVM and workers). Linux only."""
    kids, rss = {}, {}
    for p in Path("/proc").glob("[0-9]*"):
        try: s = (p / "status").read_text()
        except OSError: continue
        d = dict(line.split(":", 1) for line in s.splitlines() if ":" in line)
        pid = int(p.name); kids.setdefault(int(d["PPid"]), []).append(pid)
        rss[pid] = int(d.get("VmRSS", "0 kB").split()[0])
    todo, total = [root], 0
    while todo:
        pid = todo.pop(); total += rss.get(pid, 0); todo += kids.get(pid, [])
    return total / 1024


class PeakMemory(threading.Thread):
    def __init__(self, every=0.5):
        super().__init__(daemon=True); self.every = every; self.peak = 0.0; self.done = threading.Event()

    def run(self):
        while not self.done.is_set():
            self.peak = max(self.peak, tree_rss_mb(os.getpid())); self.done.wait(self.every)


def recount(sp, events_dir):
    """The expected current table, worked out without using Table: newest event per key, deletes dropped."""
    ev = sp.read.parquet(str(events_dir))
    newest = ev.groupBy("key").agg(F.max_by(F.struct("lsn", "op", "arr_delay"), "lsn").alias("e"))
    return newest.select("key", "e.*").filter("op != 'D'").select("key", "lsn", "arr_delay")


class FileFedTable(Table):
    """Table that reads each chunk from its parquet file. Turning 750K pandas rows into Spark rows one by one is too slow."""
    chunk_file = None

    def _to_spark(self, pdf):
        return self.sp.read.parquet(str(self.chunk_file))


def run(sp, base, work, changes, chunk):
    work = Path(work); shutil.rmtree(work, ignore_errors=True); (work / "events").mkdir(parents=True)
    table = FileFedTable(work / "lake", sp)
    batches, delivered, load_s, t0 = [], 0, 0.0, time.time()
    for i, ev in enumerate(chunks(base, changes, chunk)):
        t = time.time(); table.chunk_file = work / "events" / f"chunk_{i:03d}.parquet"
        ev.to_parquet(table.chunk_file, index=False)
        r = table.apply(f"c{i}", ev); load_s += time.time() - t
        delivered += len(ev); batches.append(r); print(r, flush=True)
        for old in table.commits()[:-1]:                            # keep disk use flat: drop superseded data
            shutil.rmtree(table.root / f"v{old}", ignore_errors=True)
    total_s = time.time() - t0
    got = table.current().select("key", "lsn", "arr_delay")
    exp = recount(sp, work / "events")
    n_exp = exp.count(); n_got = got.count()
    check = dict(expected_rows=n_exp, current_rows=n_got, missing=exp.exceptAll(got).count(), extra=got.exceptAll(exp).count())
    return dict(changes=changes, chunk=chunk, chunks=len(batches), delivered=delivered, history_rows=batches[-1]["rows"],
                load_seconds=round(load_s, 1), generate_and_load_seconds=round(total_s, 1), check=check, batches=batches)


def main():
    a = argparse.ArgumentParser(); a.add_argument("--changes", type=int, default=10_500_000)
    a.add_argument("--chunk", type=int, default=750_000); a.add_argument("--work", default="data/scale")
    a.add_argument("--out", default="results/scale.json"); a = a.parse_args()
    mem = PeakMemory(); mem.start()
    sp = spark(32)
    res = run(sp, load_flights(), a.work, a.changes, a.chunk)
    mem.done.set(); mem.join(); sp.stop()
    res.update(peak_memory_mb=round(mem.peak), cpus=os.cpu_count(), spark_master="local[2]", driver_memory="2g", python=platform.python_version())
    Path(a.out).parent.mkdir(exist_ok=True); json.dump(res, open(a.out, "w"), indent=1)
    print(json.dumps({k: v for k, v in res.items() if k != "batches"}, indent=1))


if __name__ == "__main__":
    main()
