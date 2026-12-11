"""The four ways a change feed goes wrong, each on a few hand-written events so the expected rows are obvious."""
import pandas as pd, pytest
from cdclake.table import Table, CrashForTest, SchemaChangeError


def ev(lsn, op, key, **cols):
    return dict(lsn=lsn, op=op, key=key, **cols)


def apply(table, batch_id, *events, **kw):
    return table.apply(batch_id, pd.DataFrame(list(events)), **kw)


def chain(table, *cols):
    """History as (lsn, valid_to_lsn, ...) tuples in commit order."""
    return [(r.lsn, r.valid_to_lsn, *(r[c] for c in cols)) for r in table.history().orderBy("key", "lsn").collect()]


def now(table):
    return {r.key: r.asDict() for r in table.current().collect()}


@pytest.fixture
def t(tmp_path, sp):
    return Table(tmp_path / "t", sp)


# ---- duplicates --------------------------------------------------------------------------------------------
def test_duplicate_events_in_one_batch_and_across_batches(t):
    first, second = ev(1, "I", "a", delay=1.0), ev(2, "U", "a", delay=2.0)
    apply(t, "b0", first, first, second, second)
    apply(t, "b1", second, first)
    assert chain(t, "delay") == [(1, 2, 1.0), (2, None, 2.0)]


# ---- out of order ------------------------------------------------------------------------------------------
def test_older_update_arriving_late_does_not_overwrite_the_newer_one(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0))
    apply(t, "b1", ev(3, "U", "a", delay=3.0))
    apply(t, "b2", ev(2, "U", "a", delay=2.0))
    assert now(t)["a"]["delay"] == 3.0
    assert chain(t, "delay") == [(1, 2, 1.0), (2, 3, 2.0), (3, None, 3.0)]


def test_late_update_does_not_bring_back_a_deleted_row(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0))
    apply(t, "b1", ev(3, "D", "a", delay=1.0))
    apply(t, "b2", ev(2, "U", "a", delay=2.0))
    assert now(t) == {}
    assert [row[0] for row in chain(t)] == [1, 2, 3]


# ---- schema change -----------------------------------------------------------------------------------------
def test_new_column_is_null_for_older_rows(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0), ev(2, "I", "b", delay=5.0))
    apply(t, "b1", ev(3, "U", "a", delay=2.0, gate="B4"))
    assert now(t)["a"]["gate"] == "B4" and now(t)["b"]["gate"] is None
    assert chain(t, "gate")[0] == (1, 3, None)


def test_dropped_column_is_null_from_then_on_and_kept_in_history(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0, gate="B4"))
    apply(t, "b1", ev(2, "U", "a", delay=2.0))
    assert chain(t, "gate") == [(1, 2, "B4"), (2, None, None)]


def test_batch_where_a_column_is_entirely_empty(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0, gate="B4"))
    apply(t, "b1", ev(2, "U", "a", delay=None, gate=None))
    assert now(t)["a"]["delay"] is None and now(t)["a"]["gate"] is None


def test_missing_values_are_null_not_nan(t):
    apply(t, "b0", ev(1, "I", "a", delay=float("nan"), gate=None), ev(2, "I", "b", delay=4.0, gate="B4"))
    assert now(t)["a"]["delay"] is None and now(t)["a"]["gate"] is None
    assert t.current().agg({"delay": "sum"}).first()[0] == 4.0


def test_type_change_is_rejected_and_the_table_is_untouched(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0))
    with pytest.raises(SchemaChangeError, match="delay"):
        apply(t, "b1", ev(2, "U", "a", delay="late"))
    assert t.head() == 1 and not (t.root / "v2").exists()
    assert now(t)["a"]["delay"] == 1.0
    apply(t, "b1", ev(2, "U", "a", delay=2.0))                    # a corrected batch can reuse the id
    assert now(t)["a"]["delay"] == 2.0


def test_whole_numbers_and_decimals_can_mix(t):
    apply(t, "b0", ev(1, "I", "a", delay=1))
    apply(t, "b1", ev(2, "U", "a", delay=2.5))
    assert chain(t, "delay") == [(1, 2, 1.0), (2, None, 2.5)]


# ---- mid-run failure ---------------------------------------------------------------------------------------
def test_retry_after_crash_works_even_without_cleanup(t):
    apply(t, "b0", ev(1, "I", "a", delay=1.0))
    with pytest.raises(CrashForTest):
        apply(t, "b1", ev(2, "U", "a", delay=2.0), crash_before_commit=True)
    assert t.head() == 1 and (t.root / "v2").exists()             # orphan data is on disk but nobody reads it
    assert now(t)["a"]["delay"] == 1.0
    apply(t, "b1", ev(2, "U", "a", delay=2.0))                    # no vacuum first: the retry overwrites the orphan
    assert t.head() == 2 and chain(t, "delay") == [(1, 2, 1.0), (2, None, 2.0)]
