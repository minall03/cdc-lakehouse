"""The scale script on a tiny input: chunks deliver every change, with duplicates and late events, and the load is right."""
import pandas as pd
from cdclake.source import COLS
from scripts.scale_run import chunks, run

BASE = pd.DataFrame([{c: f"{c}{i}" for c in COLS} | dict(dep_delay=1.0, arr_delay=float(i)) for i in range(50)])


def test_chunks_deliver_every_change_with_duplicates_and_late_events():
    out = list(chunks(BASE, changes=3000, chunk=1000, p_dup=0.05, p_late=0.05))
    ev = pd.concat(out)
    assert sorted(ev.lsn.unique()) == list(range(1, 3001))
    assert len(ev) > 3000                                   # duplicates
    assert (out[1].lsn <= 1000).any()                       # events from chunk 0 arriving with chunk 1
    assert set(ev.op) == {"I", "U", "D"}


def test_chunked_load_matches_an_independent_recount(tmp_path, sp):
    res = run(sp, BASE, tmp_path / "w", changes=3000, chunk=1000)
    assert res["chunks"] == 3 and res["history_rows"] == 3000
    c = res["check"]
    assert c["missing"] == 0 and c["extra"] == 0 and c["current_rows"] == c["expected_rows"] > 0
