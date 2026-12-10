"""Compare the lake against the oracle (the true state at the source)."""
import math
from .source import COLS


def same(v, w):
    if v is None or w is None: return v is None and w is None
    try:
        if math.isnan(float(v)) and math.isnan(float(w)): return True
    except (TypeError, ValueError): pass
    return v == w


def diff_against_oracle(df, oracle):
    rows = {r["key"]: r.asDict() for r in df.collect()}
    missing = [k for k in oracle if k not in rows]; extra = [k for k in rows if k not in oracle]
    wrong = [k for k in oracle if k in rows and not all(same(rows[k][c], oracle[k][c]) for c in ("arr_delay", "dep_delay", "tailnum", "carrier"))]
    return dict(rows=len(rows), expected=len(oracle), missing=len(missing), extra=len(extra), wrong_values=len(wrong))
