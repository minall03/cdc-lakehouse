"""Compare the lake against the oracle (the true state at the source)."""
import math
from .source import COLS


def missing_value(x):
    return x is None or (isinstance(x, float) and math.isnan(x))


def same(v, w):
    """v is what the lake holds, w is what the source says. The lake must use NULL for a missing value."""
    if missing_value(w): return v is None
    return v == w


def diff_against_oracle(df, oracle):
    rows = {r["key"]: r.asDict() for r in df.collect()}
    missing = [k for k in oracle if k not in rows]; extra = [k for k in rows if k not in oracle]
    wrong = [k for k in oracle if k in rows and not all(same(rows[k][c], oracle[k][c]) for c in ("arr_delay", "dep_delay", "tailnum", "carrier"))]
    return dict(rows=len(rows), expected=len(oracle), missing=len(missing), extra=len(extra), wrong_values=len(wrong))
