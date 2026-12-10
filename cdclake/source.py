"""The 'source system': real NYC flights (nycflights13, 336,776 rows) replayed as a change-data-capture (CDC) log.

Every change gets a log sequence number (lsn) when it is committed at the source. Delivery to us is messy on purpose:
events arrive out of order, some are delivered twice, and an older update can arrive AFTER a newer one (in a later batch).
"""
import numpy as np, pandas as pd

COLS = ["year", "month", "day", "sched_dep_time", "dep_delay", "arr_delay", "carrier", "flight", "tailnum", "origin", "dest", "distance", "time_hour"]


def load_flights(path="data/flights_source.csv", limit=None):
    d = pd.read_csv(path, usecols=COLS + ["sched_arr_time"]).drop(columns="sched_arr_time")
    d["key"] = d.time_hour + "|" + d.carrier + "|" + d.flight.astype(str) + "|" + d.origin + "|" + d.dest
    d = d.drop_duplicates("key").reset_index(drop=True)
    return d if limit is None else d.sample(limit, random_state=0).reset_index(drop=True)


def make_cdc(flights, n_batches=8, seed=0, p_update=0.02, p_delete=0.004, p_dup=0.03, p_late=0.01):
    """Return a list of event DataFrames (one per delivery batch), the oracle (true final state at the source) and the full log."""
    rng = np.random.default_rng(seed)
    rec = flights.to_dict("records"); n = len(rec); keys_of = [r["key"] for r in rec]
    keyidx = {k: j for j, k in enumerate(keys_of)}
    order = rng.permutation(n)
    first = order[: int(n * 0.8)]; rest = np.array_split(order[int(n * 0.8):], n_batches)
    lsn = 0; live = {}; log = []   # log = every committed change at the source, in commit order

    def commit(op, i, row):
        nonlocal lsn; lsn += 1
        e = dict(row); e["lsn"] = lsn; e["op"] = op; e["key"] = keys_of[i]; log.append(e); return e

    def bump(row, d):
        r = dict(row); r["arr_delay"] = (0.0 if pd.isna(r["arr_delay"]) else r["arr_delay"]) + d; return r

    for i in first:
        live[int(i)] = rec[i]; commit("I", i, rec[i])
    deliveries = [list(log)]            # batch 0: the initial snapshot
    pending_late = []
    for b in range(n_batches):
        start = len(log)
        for i in rest[b]:
            live[int(i)] = rec[i]; commit("I", i, rec[i])
        ids = list(live.keys())
        upd = rng.choice(ids, int(len(ids) * p_update), replace=False)
        ups = []
        for i in upd:
            i = int(i); live[i] = bump(live[i], float(rng.integers(-15, 40))); ups.append(commit("U", i, live[i]))
        for i in rng.choice(ids, int(len(ids) * p_delete), replace=False):
            i = int(i)
            if i in live: commit("D", i, live[i]); del live[i]
        # some keys get a SECOND, newer update in this batch; the older one is held back and delivered a batch later
        late = []
        for e in ups:
            i = keyidx[e["key"]]
            if i in live and rng.random() < p_late * 10:
                live[i] = bump(live[i], 5.0); commit("U", i, live[i]); late.append(e)
        batch = log[start:]
        dup = [e for e in batch if rng.random() < p_dup]
        late_ids = {e["lsn"] for e in late}
        out = [e for e in batch if e["lsn"] not in late_ids] + dup + pending_late
        pending_late = late
        rng.shuffle(out); deliveries.append(out)
    deliveries.append(pending_late)
    oracle = {}
    for e in log:                      # log is already in lsn order
        if e["op"] == "D": oracle.pop(e["key"], None)
        else: oracle[e["key"]] = e
    cols = ["lsn", "op", "key"] + COLS
    return [pd.DataFrame(x, columns=cols) for x in deliveries], oracle, log
