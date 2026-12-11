"""A tiny table format with the three properties that make a lakehouse safe:
  1. copy-on-write versions: every commit writes a NEW directory, old versions are never edited
  2. an atomic commit: a version only exists once its pointer file is renamed into _commits/ (rename is atomic)
  3. idempotent apply: events are de-duplicated on (key, lsn) and a batch id is applied at most once
History keeps one row per change: valid_from_lsn .. valid_to_lsn, so you can ask 'what did the table look like at lsn L?'.
"""
import json, os, shutil, time
from pathlib import Path
import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F, types as T
from .source import COLS


class CrashForTest(RuntimeError): ...


class SchemaChangeError(ValueError): ...


def spark(parts=8):
    return (SparkSession.builder.master("local[2]").appName("cdclake").config("spark.sql.shuffle.partitions", parts)
            .config("spark.ui.enabled", "false").config("spark.driver.memory", "2g").getOrCreate())


class Table:
    def __init__(self, root, sp):
        self.root = Path(root); self.sp = sp
        (self.root / "_commits").mkdir(parents=True, exist_ok=True)

    # ---- commit log -------------------------------------------------------------------------------------------
    def commits(self):
        return sorted(int(p.stem) for p in (self.root / "_commits").glob("*.json"))

    def head(self):
        c = self.commits(); return c[-1] if c else 0

    def read_commit(self, v):
        return json.load(open(self.root / "_commits" / f"{v}.json"))

    def applied_batches(self):
        return {self.read_commit(v)["batch_id"] for v in self.commits()}

    def history(self, version=None):
        v = self.head() if version is None else version
        if v == 0: return None
        return self.sp.read.parquet(str(self.root / f"v{v}"))

    # ---- incoming events -------------------------------------------------------------------------------------
    def _to_spark(self, pdf):
        """Turn a pandas batch into Spark rows where every missing value is a real NULL."""
        if len(pdf):                                                   # a column with no values at all has no type; leave it out
            pdf = pdf.dropna(axis=1, how="all")
        pdf = pdf.copy()
        for c in pdf.columns:
            if not pd.api.types.is_numeric_dtype(pdf[c]):              # otherwise a missing string arrives as the text "NaN"
                pdf[c] = pdf[c].astype(object).where(pdf[c].notna(), None)
        df = self.sp.createDataFrame(pdf)
        for c, t in df.dtypes:
            if t == "double":
                df = df.withColumn(c, F.when(F.isnan(c), None).otherwise(F.col(c)))
        return df.withColumn("lsn", F.col("lsn").cast("long"))

    def _check_types(self, prev, new):
        """New and missing columns are fine. A column changing type is not (int <-> float aside): Spark would silently rewrite history."""
        old = {f.name: f.dataType for f in prev.schema.fields}
        for f in new.schema.fields:
            was = old.get(f.name)
            if was is None or was == f.dataType: continue
            if isinstance(was, T.NumericType) and isinstance(f.dataType, T.NumericType): continue
            raise SchemaChangeError(f"column '{f.name}' changed from {was.simpleString()} to {f.dataType.simpleString()}")

    # ---- apply a batch ----------------------------------------------------------------------------------------
    def apply(self, batch_id, events_pdf, crash_before_commit=False):
        if batch_id in self.applied_batches():
            return dict(batch_id=batch_id, skipped=True)
        t0 = time.time(); sp = self.sp
        new = self._to_spark(events_pdf).dropDuplicates(["key", "lsn"])   # duplicate delivery -> one event
        prev = self.history()
        if prev is not None: self._check_types(prev, new)               # fail before anything is written
        if prev is None:
            allrows = new
        else:
            keep = prev.drop("valid_to_lsn")
            touched = new.select("key").distinct()
            untouched = keep.join(touched, "key", "left_anti")
            existing_touched = keep.join(touched, "key", "left_semi")
            allrows = untouched.unionByName(existing_touched.unionByName(new, allowMissingColumns=True)
                                            .dropDuplicates(["key", "lsn"]), allowMissingColumns=True)
        w = Window.partitionBy("key").orderBy("lsn")                   # rebuild each key's chain so late events slot into place
        hist = allrows.withColumn("valid_to_lsn", F.lead("lsn").over(w))
        v = self.head() + 1
        out = self.root / f"v{v}"
        hist.write.mode("overwrite").parquet(str(out))                 # step 1: data written, invisible to readers
        if crash_before_commit: raise CrashForTest("simulated crash after writing data, before commit")
        n_rows = self.sp.read.parquet(str(out)).count()
        tmp = self.root / "_commits" / f".{v}.tmp"
        json.dump(dict(version=v, batch_id=batch_id, rows=n_rows, events_in=int(len(events_pdf)), ts=time.time()), open(tmp, "w"))
        os.replace(tmp, self.root / "_commits" / f"{v}.json")          # step 2: atomic commit
        return dict(batch_id=batch_id, version=v, rows=n_rows, seconds=round(time.time() - t0, 2))

    def vacuum(self):
        """Remove data directories that were written but never committed (e.g. after a crash)."""
        ok = {f"v{v}" for v in self.commits()}
        for p in self.root.glob("v*"):
            if p.name not in ok: shutil.rmtree(p)

    # ---- reads ------------------------------------------------------------------------------------------------
    def current(self, version=None):
        h = self.history(version)
        return h.filter(F.col("valid_to_lsn").isNull() & (F.col("op") != "D"))

    def as_of_lsn(self, lsn, version=None):
        h = self.history(version)
        return h.filter((F.col("lsn") <= lsn) & (F.col("valid_to_lsn").isNull() | (F.col("valid_to_lsn") > lsn)) & (F.col("op") != "D"))
