# CDC Lakehouse: replaying a changing database into a history table, safely

![tests](https://img.shields.io/badge/tests-19%20passing-brightgreen) ![spark](https://img.shields.io/badge/PySpark-3.5-orange) ![python](https://img.shields.io/badge/python-3.11%2B-blue)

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
| Speed | whole run 78 s; incremental batches 2.8 to 6.4 s each |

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
python -m pytest -q                    # 19 tests, about 1 to 2 min
python run_demo.py                     # full-size run, about 1.5 min
```
`tests/test_cdc.py` checks the pipeline end to end: final state equals source; the generator really produces duplicates and stale events; replay is a no-op; crash then re-run is correct; time travel equals log replay; deleted rows leave the current view but stay in history; old versions stay readable. `tests/test_failures.py` covers the cases in the next section.

## Failure scenarios
What happens when the feed or the job misbehaves. Each answer is checked by tests in [`tests/test_failures.py`](tests/test_failures.py) on a few hand-written events, so the expected rows can be read straight off the test.

**The same event is delivered twice.** Events are identified by `(key, lsn)`. Copies are dropped inside a batch and against history already written, so a second delivery adds no row.
Test: `test_duplicate_events_in_one_batch_and_across_batches`.

**An older update arrives after a newer one.** The history chain of every touched key is re-sorted by `lsn`. The late event is slotted between its neighbours and the newer value stays current. The same rule stops a late update from reviving a deleted row.
Tests: `test_older_update_arriving_late_does_not_overwrite_the_newer_one`, `test_late_update_does_not_bring_back_a_deleted_row`.

**The source changes its schema.**

| Change | Behaviour |
|---|---|
| New column | Added; older rows read NULL |
| Column no longer sent | Kept; new versions of a row read NULL |
| Column empty for a whole batch | Stored as NULL |
| Whole numbers become decimals, or back | Column widens to decimal |
| Any other type change (number to text, say) | Batch is rejected with `SchemaChangeError` before anything is written |

A renamed column looks like one column dropped and another added; nothing here can tell that it is a rename.
Tests: the five schema tests in the file, from `test_new_column_is_null_for_older_rows` to `test_whole_numbers_and_decimals_can_mix`.

**The job dies half way.** Data is written to a new `vN/` directory first and the commit file is renamed in last. If the job dies in between, readers still get the previous version. Running the batch again overwrites the orphan directory; `vacuum()` can also delete it.
Tests: `test_retry_after_crash_works_even_without_cleanup` here, and `test_crash_before_commit_then_rerun_is_correct` in `test_cdc.py`.

Writing these tests turned up three bugs, now fixed: missing text values were stored as the string `"NaN"` (and the checker accepted it), an entirely empty column crashed the batch, and a number column that turned into text was silently converted.

## Limits (stated plainly)
- This is a **small table format I wrote to show the mechanics**, not Delta Lake or Iceberg. Delta could not be downloaded in the environment I built this in. In production I would use one of them; the ideas (commit log, copy-on-write, idempotent merge) are the same ones they use.
- Each commit rewrites the whole table. Fine at 400K rows; a real system rewrites only touched files.
- The CDC feed is **generated** from real flights. The flights are real; the changes and the delivery mess are simulated on purpose so there is something to catch.
- One writer at a time. Two jobs committing at once could both claim the same version number; there is no lock.
- The crash test simulates a process dying. Nothing is fsynced, so power loss is not covered.
- Single machine (`local[2]`). No orchestrator: `run_demo.py` runs the steps in order.
