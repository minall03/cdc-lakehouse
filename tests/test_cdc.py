import pandas as pd, pytest
from cdclake.source import load_flights, make_cdc, COLS
from cdclake.table import Table, spark, CrashForTest
from cdclake.verify import diff_against_oracle


@pytest.fixture(scope="session")
def sp():
    s = spark(2); yield s; s.stop()


@pytest.fixture(scope="module")
def world():
    f = load_flights(limit=4000); batches, oracle, log = make_cdc(f, n_batches=4, seed=3)
    return f, batches, oracle, log


def run_all(tmp, sp, batches):
    t = Table(tmp, sp)
    for i, b in enumerate(batches): t.apply(f"b{i}", b)
    return t


def test_final_state_matches_source(tmp_path, sp, world):
    _, batches, oracle, _ = world
    t = run_all(tmp_path / "t", sp, batches)
    assert diff_against_oracle(t.current(), oracle) == dict(rows=len(oracle), expected=len(oracle), missing=0, extra=0, wrong_values=0)


def test_batches_contain_the_mess(world):
    _, batches, _, _ = world
    allev = pd.concat(batches)
    assert allev.duplicated(["key", "lsn"]).sum() > 0                       # duplicates were really injected
    seen = {}; stale = 0
    for b in batches:
        for _, e in b.iterrows():
            if e.key in seen and e.lsn < seen[e.key]: stale += 1
        for _, e in b.iterrows(): seen[e.key] = max(seen.get(e.key, 0), e.lsn)
    assert stale > 0                                                         # an older update really arrived after a newer one


def test_replaying_a_batch_changes_nothing(tmp_path, sp, world):
    _, batches, oracle, _ = world
    t = run_all(tmp_path / "t", sp, batches); head = t.head()
    assert t.apply("b1", batches[1])["skipped"] and t.head() == head
    # even under a NEW batch id the same events are de-duplicated on (key, lsn)
    t.apply("replay-with-new-id", batches[1])
    assert diff_against_oracle(t.current(), oracle)["wrong_values"] == 0 and diff_against_oracle(t.current(), oracle)["extra"] == 0


def test_crash_before_commit_then_rerun_is_correct(tmp_path, sp, world):
    _, batches, oracle, _ = world
    t = Table(tmp_path / "t", sp)
    for i, b in enumerate(batches[:2]): t.apply(f"b{i}", b)
    with pytest.raises(CrashForTest): t.apply("b2", batches[2], crash_before_commit=True)
    assert t.head() == 2                                                     # readers still see the last good version
    t.vacuum()
    for i in range(2, len(batches)): t.apply(f"b{i}", batches[i])
    assert diff_against_oracle(t.current(), oracle) == dict(rows=len(oracle), expected=len(oracle), missing=0, extra=0, wrong_values=0)


def test_time_travel_matches_replay_of_the_log(tmp_path, sp, world):
    _, batches, oracle, log = world
    t = run_all(tmp_path / "t", sp, batches)
    L = log[len(log) // 2]["lsn"]
    expect = {}
    for e in sorted(log, key=lambda e: e["lsn"]):
        if e["lsn"] > L: break
        expect.pop(e["key"], None) if e["op"] == "D" else expect.__setitem__(e["key"], e)
    assert diff_against_oracle(t.as_of_lsn(L), expect) == dict(rows=len(expect), expected=len(expect), missing=0, extra=0, wrong_values=0)


def test_deleted_rows_leave_current_but_stay_in_history(tmp_path, sp, world):
    _, batches, oracle, log = world
    t = run_all(tmp_path / "t", sp, batches)
    deleted = {e["key"] for e in log if e["op"] == "D"} - set(oracle)
    assert deleted
    cur = {r.key for r in t.current().select("key").collect()}; hist = {r.key for r in t.history().select("key").collect()}
    assert not (deleted & cur) and deleted <= hist


def test_old_commit_is_still_readable(tmp_path, sp, world):
    _, batches, _, _ = world
    t = run_all(tmp_path / "t", sp, batches)
    assert t.current(version=1).count() < t.current().count()
