# CDC Lakehouse: replaying a changing database into a history table, safely

![tests](https://img.shields.io/badge/tests-7%20passing-brightgreen) ![spark](https://img.shields.io/badge/PySpark-3.5-orange) ![python](https://img.shields.io/badge/python-3.11%2B-blue)

**The problem.** A source database changes all day: rows are inserted, corrected and deleted. A change feed (CDC) carries those changes to the warehouse, but real feeds are messy. Events arrive **out of order**, some arrive **twice**, and an **old update can land after a newer one**. A naive pipeline then shows wrong numbers, double counts, or loses a delete. After a crash it is also unclear what state the table is in.

**What this builds.** A PySpark pipeline that applies a CDC feed to a table that is always correct, keeps **full history** (what did this row look like last Tuesday?), and **recovers cleanly from a crash**. The source data is real: 336,776 NYC flights (nycflights13), replayed as 399,785 committed changes.

```mermaid
flowchart LR
  S[Source DB<br/>399,785 changes] -->|messy delivery:<br/>out of order, duplicates, late| B[Batches 0..9]
  B --> A{apply batch}
  A -->|dedupe on key+lsn<br/>rebuild chain per touched key| H[(new version vN<br/>history table)]
  H -->|atomic rename of commit file| C[_commits/N.json]
  C --> R1[current view]
  C --> R2[time travel as of lsn / version]
```

## Results (full size, 2 CPU cores)
| Check | Result |
|---|---|
| Source | 336,776 flights, 399,785 committed changes, 403,695 events delivered (**3,910 duplicates**, plus older updates delivered after newer ones) |
| Final table vs the true source state | **0 missing, 0 extra, 0 wrong values** (327,077 rows) |
| Time travel to the middle of the log (lsn 199,893) | **0 differences** against a replay of the log |
| Crash injected after writing data, before commit | Readers still saw the last good version; after cleanup and re-run the result is identical to the source |
| Re-applying a batch (same id, or a new id with the same events) | No change |
| Speed | 10 batches in 81 s total; incremental batches 2.6 to 5.5 s each |

`results/demo.json` has every batch. Re-create with `python run_demo.py`.

## How it works
- **Dedupe on (key, lsn).** `lsn` is the source's commit number. The same event twice becomes one.
- **Rebuild the chain for each touched key.** The table stores one row per change with `valid_to_lsn = lead(lsn)` over the key. A late event is slotted into its place and its neighbours' validity ranges are fixed, so an old update can never overwrite a newer one.
- **Copy-on-write versions + atomic commit.** Each batch writes a new directory `vN/`. It exists for readers only after `_commits/N.json` is renamed into place (rename is atomic). A crash before that leaves the previous version untouched; `vacuum()` removes the orphan.
- **Idempotent.** A batch id is applied at most once, and even a replay under a new id changes nothing because events are de-duplicated.
- **Deletes** remove a row from the current view but stay in history.

## Run it
```
pip install -r requirements.txt        # needs Java 17+
python fetch_data.py                   # downloads the real flights table (32 MB)
python -m pytest -q                    # 7 tests, about 1 min
python run_demo.py                     # full-size run, about 1.5 min
```
Tests: final state equals source; the generator really produces duplicates and stale events; replay is a no-op; crash then re-run is correct; time travel equals log replay; deleted rows leave the current view but stay in history; old versions stay readable.

## Limits (stated plainly)
- This is a **small table format I wrote to show the mechanics**, not Delta Lake or Iceberg. Delta could not be downloaded in the environment I built this in. In production I would use one of them; the ideas (commit log, copy-on-write, idempotent merge) are the same ones they use.
- Each commit rewrites the whole table. Fine at 400K rows; a real system rewrites only touched files.
- The CDC feed is **generated** from real flights. The flights are real; the changes and the delivery mess are simulated on purpose so there is something to catch.
- Single machine (`local[2]`). No orchestrator: `run_demo.py` runs the steps in order.
