"""Prove idempotency: re-running the pipeline for the same dates leaves the Lakehouse unchanged.

Two modes, run inside the Spark container:

1. Take a snapshot before and after a re-run (same batch date(s), e.g. Airflow "Clear"):
    spark-submit --master spark://spark-master:7077 --conf spark.log.level=WARN \
        /opt/workspace/scripts/check_idempotency.py snapshot --label before
    ... re-run the pipeline for the same date(s) ...
    spark-submit --master spark://spark-master:7077 --conf spark.log.level=WARN \
        /opt/workspace/scripts/check_idempotency.py snapshot --label after

2. Compare the two snapshots (plain Python, no Spark needed):
    spark-submit /opt/workspace/scripts/check_idempotency.py compare --before before --after after

A snapshot covers every Delta table under `bronze/`, `silver/`, `silver_quarantine/` and `gold/`:
- `rows`: row count (only `_batch_date` in `--start..--end` when the table has that column);
- `fingerprint`: order-independent content hash (sum of xxhash64 over each row) that skips the
  per-run columns (`run_id`, and `_..._at` timestamps such as `_ingested_at`,
  `_silver_updated_at`, `_gold_updated_at`, `_quarantined_at`).
`dq_audit_results` is append-only by design (every run adds rows with a new `run_id`), so it is
compared by the LATEST status of every check `(layer, table, batch_date, check)`, not by rows.

Exit code 1 (and `RESULT: DIFF`) if any table or the audit summary differs.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any

LAYERS: tuple[str, ...] = ("bronze", "silver", "silver_quarantine", "gold")
AUDIT_PARTS: tuple[str, ...] = ("dq", "dq_audit_results")
SNAPSHOT_DIR = "_idempotency"
TABLE_FORMAT = "delta"
VOLATILE_COLUMNS: frozenset[str] = frozenset({"run_id", "_run_id", "checked_at"})


def is_volatile(column: str) -> bool:
    """Columns that legitimately change on every run (run ids, technical timestamps)."""
    return column in VOLATILE_COLUMNS or (column.startswith("_") and column.endswith("_at"))


def snapshot_path(root: str, label: str) -> Path:
    if label.endswith(".json"):
        return Path(label)
    return Path(root) / SNAPSHOT_DIR / f"{label}.json"


def _list_delta_tables(spark: Any, layer_path: str) -> list[str]:
    """Names of the sub-directories of `layer_path` that contain a `_delta_log`."""
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(layer_path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(hpath):
        return []
    names = []
    for status in fs.listStatus(hpath):
        if status.isDirectory() and fs.exists(
            jvm.org.apache.hadoop.fs.Path(status.getPath(), "_delta_log")
        ):
            names.append(status.getPath().getName())
    return sorted(names)


def table_summary(df: Any, start: str | None, end: str | None) -> dict[str, Any]:
    """Row count and content fingerprint of a DataFrame (volatile columns excluded)."""
    from pyspark.sql import functions as F

    if "_batch_date" in df.columns and start and end:
        df = df.filter(F.col("_batch_date").between(start, end))
    stable = sorted(c for c in df.columns if not is_volatile(c))
    row_hash = F.xxhash64(F.to_json(F.struct(*[F.col(f"`{c}`") for c in stable])))
    row = df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.coalesce(F.sum(row_hash.cast("decimal(38,0)")), F.lit(0)).cast("string").alias("fp"),
    ).first()
    return {"rows": int(row["rows"]), "fingerprint": row["fp"], "columns": len(stable)}


def audit_summary(df: Any, start: str | None, end: str | None) -> dict[str, Any]:
    """Latest status of every DQ check, counted per layer and status."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if start and end:
        df = df.filter(F.col("batch_date").between(start, end))
    key = ["layer", "table_name", "batch_date", "check_name"]
    latest = (
        df.withColumn(
            "_rn", F.row_number().over(Window.partitionBy(*key).orderBy(F.col("checked_at").desc()))
        )
        .filter("_rn = 1")
        .groupBy("layer", "status")
        .count()
        .collect()
    )
    counts = {f"{r['layer']}:{r['status']}": int(r["count"]) for r in latest}
    return {"latest_status_counts": dict(sorted(counts.items())), "rows_total": df.count()}


def take_snapshot(spark: Any, root: str, start: str | None, end: str | None) -> dict[str, Any]:
    from spark_jobs.common.spark_session import join_path

    tables: dict[str, Any] = {}
    for layer in LAYERS:
        for name in _list_delta_tables(spark, join_path(root, layer)):
            df = spark.read.format(TABLE_FORMAT).load(join_path(root, layer, name))
            label = f"{layer}/{name}"
            tables[label] = table_summary(df, start, end)
            print(f"  {label:<44} rows={tables[label]['rows']:>12,}")
    audit_path = join_path(root, *AUDIT_PARTS)
    audit = None
    if _list_delta_tables(spark, join_path(root, AUDIT_PARTS[0])):
        audit = audit_summary(spark.read.format(TABLE_FORMAT).load(audit_path), start, end)
    return {"start": start, "end": end, "tables": tables, "audit": audit}


def compare(before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    """Human-readable differences between two snapshots (empty list = identical)."""
    diffs: list[str] = []
    for name in sorted(set(before["tables"]) | set(after["tables"])):
        b, a = before["tables"].get(name), after["tables"].get(name)
        if b is None or a is None:
            diffs.append(f"{name}: only in {'after' if b is None else 'before'}")
        elif b["rows"] != a["rows"]:
            diffs.append(f"{name}: rows {b['rows']:,} -> {a['rows']:,}")
        elif b["fingerprint"] != a["fingerprint"]:
            diffs.append(f"{name}: same rows ({b['rows']:,}) but content changed")
    b_audit = (before.get("audit") or {}).get("latest_status_counts")
    a_audit = (after.get("audit") or {}).get("latest_status_counts")
    if b_audit != a_audit:
        keys = sorted(set(b_audit or {}) | set(a_audit or {}))
        changed = [
            f"{k} {(b_audit or {}).get(k, 0)} -> {(a_audit or {}).get(k, 0)}"
            for k in keys
            if (b_audit or {}).get(k, 0) != (a_audit or {}).get(k, 0)
        ]
        diffs.append("dq_audit_results latest status: " + ", ".join(changed))
    return diffs


def _fmt_rows(summary: dict[str, Any] | None) -> str:
    return "-" if summary is None else f"{summary['rows']:,}"


def print_comparison(before: dict[str, Any], after: dict[str, Any]) -> int:
    diffs = compare(before, after)
    diff_names = {d.split(":", 1)[0] for d in diffs}
    print(f"{'table':<44} {'rows before':>12} {'rows after':>12}  result")
    for name in sorted(set(before["tables"]) | set(after["tables"])):
        b = _fmt_rows(before["tables"].get(name))
        a = _fmt_rows(after["tables"].get(name))
        result = "DIFF" if name in diff_names else "identical"
        print(f"{name:<44} {b:>12} {a:>12}  {result}")
    b_audit, a_audit = before.get("audit") or {}, after.get("audit") or {}
    if b_audit or a_audit:
        print("\ndq_audit_results (latest status per check):")
        b_counts = b_audit.get("latest_status_counts", {})
        a_counts = a_audit.get("latest_status_counts", {})
        for k in sorted(set(b_counts) | set(a_counts)):
            bv, av = b_counts.get(k, 0), a_counts.get(k, 0)
            print(f"  {k:<28} {bv:>8} {av:>8}  {'identical' if bv == av else 'DIFF'}")
        print(
            f"  audit rows (append-only, may grow): {b_audit.get('rows_total', 0):,} -> "
            f"{a_audit.get('rows_total', 0):,}"
        )
    if diffs:
        print("\nDifferences:")
        for d in diffs:
            print(f"  - {d}")
        print(f"\nRESULT: DIFF ({len(diffs)})")
        return 1
    print(f"\nRESULT: ALL OK ({len(before['tables'])} tables identical, audit statuses identical)")
    return 0


def _counter_note(snapshot: dict[str, Any]) -> str:
    per_layer = Counter(name.split("/", 1)[0] for name in snapshot["tables"])
    return ", ".join(f"{layer} {n}" for layer, n in sorted(per_layer.items()))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="mode", required=True)
    snap = sub.add_parser("snapshot", help="snapshot row counts and content fingerprints")
    snap.add_argument("--label", required=True, help="name (or .json path) of the snapshot")
    snap.add_argument("--start", default=None, help="first _batch_date (default: all)")
    snap.add_argument("--end", default=None, help="last _batch_date (default: all)")
    snap.add_argument("--lakehouse-root", default=None)
    cmp_ = sub.add_parser("compare", help="compare two snapshots")
    cmp_.add_argument("--before", required=True)
    cmp_.add_argument("--after", required=True)
    cmp_.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args(argv)

    from spark_jobs.common.spark_session import get_lakehouse_root

    root = get_lakehouse_root(args.lakehouse_root)
    if args.mode == "compare":
        before = json.loads(snapshot_path(root, args.before).read_text(encoding="utf-8"))
        after = json.loads(snapshot_path(root, args.after).read_text(encoding="utf-8"))
        return print_comparison(before, after)

    from spark_jobs.common.spark_session import get_spark_session

    spark = get_spark_session("check-idempotency")
    try:
        snapshot = take_snapshot(spark, root, args.start, args.end)
    finally:
        spark.stop()
    out = snapshot_path(root, args.label)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(snapshot, indent=2, sort_keys=True), encoding="utf-8")
    print(f"\n[idempotency] snapshot '{args.label}' saved to {out} ({_counter_note(snapshot)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
