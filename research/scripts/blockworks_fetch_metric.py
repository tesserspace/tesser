"""Fetch a Blockworks metric time series and export to CSV for tesser ingestion.

No third-party dependencies (stdlib only).

Example:
  python3 research/scripts/blockworks_fetch_metric.py \
    --metric rev-native --project solana \
    --api-key-env BW_KEY \
    --output /tmp/sol_rev_native.csv

The output CSV always includes:
  timestamp,value

`timestamp` is the returned `date` field (YYYY-MM-DD). Use `tesser-cli data normalize-metrics`
with `--lag-seconds 86400` to avoid look-ahead for daily series.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import urllib.parse
import urllib.request
from pathlib import Path


def fetch_metric(metric: str, project: str, api_key: str) -> list[dict[str, object]]:
    base = "https://api.blockworks.com/v1/metrics"
    url = f"{base}/{urllib.parse.quote(metric)}?{urllib.parse.urlencode({'project': project})}"
    req = urllib.request.Request(url, headers={"x-api-key": api_key})
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = resp.read().decode("utf-8")
    data = json.loads(payload)
    if project not in data:
        raise ValueError(f"Unexpected response keys: {sorted(data.keys())}")
    rows = data[project]
    if not isinstance(rows, list):
        raise ValueError("Unexpected response shape (expected list)")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--metric", required=True, help="Blockworks metric id, e.g. rev-native")
    parser.add_argument("--project", required=True, help="Project slug, e.g. solana")
    parser.add_argument(
        "--api-key-env",
        default="BW_KEY",
        help="Env var name containing Blockworks API key (default: BW_KEY)",
    )
    parser.add_argument("--output", type=Path, required=True, help="Output CSV path")
    args = parser.parse_args()

    api_key = os.environ.get(args.api_key_env)
    if not api_key:
        print(f"Missing API key env var: {args.api_key_env}", file=sys.stderr)
        sys.exit(2)

    rows = fetch_metric(args.metric, args.project, api_key)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["timestamp", "value"])
        for row in rows:
            if not isinstance(row, dict):
                continue
            ts = row.get("date")
            val = row.get("value")
            if ts is None or val is None:
                continue
            writer.writerow([ts, val])
    print(f"Wrote {len(rows)} row(s) -> {args.output}")


if __name__ == "__main__":
    main()

