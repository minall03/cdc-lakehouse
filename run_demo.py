"""Full-size demo: 336K real flights through 10 CDC batches, crash + recovery, time travel, verified against the source."""
import shutil, time, json
from cdclake.source import load_flights, make_cdc
from cdclake.table import Table, spark, CrashForTest
from cdclake.verify import diff_against_oracle

shutil.rmtree("data/lake", ignore_errors=True)
sp = spark(8); f = load_flights(); t0 = time.time()
batches, oracle, log = make_cdc(f, n_batches=8, seed=11)
n_events = sum(len(b) for b in batches); uniq = len({(r.key, r.lsn) for b in batches for r in b.itertuples()})
print(f"source: {len(f):,} flights; {len(log):,} committed changes; {n_events:,} delivered events ({n_events-uniq:,} duplicates)")
t = Table("data/lake", sp); rows = []
for i, b in enumerate(batches):
    if i == 5:   # crash mid-run, prove readers keep seeing the last good version, then recover
        try: t.apply("b5", b, crash_before_commit=True)
        except CrashForTest: print("crash injected at batch 5; head still =", t.head()); t.vacuum()
    rows.append(t.apply(f"b{i}", b))
    print(rows[-1])
res = diff_against_oracle(t.current(), oracle); print("final vs source:", res)
L = log[len(log) // 2]["lsn"]; exp = {}
for e in sorted(log, key=lambda e: e["lsn"]):
    if e["lsn"] > L: break
    exp.pop(e["key"], None) if e["op"] == "D" else exp.__setitem__(e["key"], e)
tt = diff_against_oracle(t.as_of_lsn(L), exp); print("time travel at lsn", L, tt)
summary = dict(flights=len(f), changes=len(log), delivered=n_events, duplicates=n_events - uniq, batches=rows, final=res, time_travel=tt,
               total_seconds=round(time.time() - t0, 1))
json.dump(summary, open("results/demo.json", "w"), indent=1, default=str)
