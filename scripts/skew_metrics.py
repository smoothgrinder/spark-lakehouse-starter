"""Read task-level skew metrics of the benchmark runs from the Spark History Server API.

For every `skew-benchmark-*` application it finds the stage that reads the shuffled events
(largest shuffle read) and prints min / median / max of the task run time and shuffle read
size. In a skewed shuffle join, max >> median; with a broadcast there is no such stage.

Usage (on the host, History Server on http://localhost:18080):
    python scripts/skew_metrics.py
"""

from __future__ import annotations

import json
import sys
import urllib.request

BASE = "http://localhost:18080/api/v1"
QUANTILES = "0.0,0.5,1.0"


def get(path: str):
    with urllib.request.urlopen(f"{BASE}{path}", timeout=30) as response:  # noqa: S310
        return json.load(response)


def main() -> None:
    apps = [a for a in get("/applications?limit=200") if a["name"].startswith("skew-benchmark-")]
    if not apps:
        sys.exit("No skew-benchmark applications found in the History Server.")
    print(
        "| mode | app | wall time (s) | total shuffle read (KB) | largest shuffle stage: tasks "
        "| shuffle read min/med/max per task (KB) | max/median read | max/median task time |"
    )
    print("|---|---|---:|---:|---:|---|---:|---:|")
    for app in sorted(apps, key=lambda a: a["attempts"][0]["startTime"]):
        app_id, mode = app["id"], app["name"].removeprefix("skew-benchmark-")
        total_s = app["attempts"][0]["duration"] / 1000
        stages = get(f"/applications/{app_id}/stages?status=complete")
        total_read = sum(s["shuffleReadBytes"] for s in stages) / 1024
        shuffled = [s for s in stages if s["shuffleReadBytes"] > 0]
        stage = max(shuffled, key=lambda s: s["shuffleReadBytes"]) if shuffled else None
        if stage is None:
            print(f"| {mode} | {app_id} | {total_s:.1f} | {total_read:.0f} | - | - | - | - |")
            continue
        summary = get(
            f"/applications/{app_id}/stages/{stage['stageId']}/{stage['attemptId']}"
            f"/taskSummary?quantiles={QUANTILES}"
        )
        t = summary["executorRunTime"]
        r = [b / 1024 for b in summary["shuffleReadMetrics"]["readBytes"]]
        read_ratio = f"{r[2] / r[1]:.1f}" if r[1] >= 1 else "n/a"
        time_ratio = f"{t[2] / t[1]:.1f}" if t[1] else "n/a"
        print(
            f"| {mode} | {app_id} | {total_s:.1f} | {total_read:.0f} | {stage['numCompleteTasks']} "
            f"| {r[0]:.0f} / {r[1]:.0f} / {r[2]:.0f} | {read_ratio} | {time_ratio} |"
        )


if __name__ == "__main__":
    main()
