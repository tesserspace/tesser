"""Derive SOL staking participation ratio from Blockworks CSV exports (stdlib only).

Inputs (CSV with header timestamp,value):
  - token_supply:                  SOL (total supply, locked inclusive)
  - token_price_usd:               USD per SOL
  - token_supply_staked_usd:       USD value staked

Formula (daily):
  staked_tokens = staked_usd / price_usd
  stake_ratio   = staked_tokens / supply_tokens

Example:
  python3 research/scripts/derive_stake_ratio.py \
    --token-supply /tmp/sol_token_supply.csv \
    --token-price-usd /tmp/sol_token_price_usd.csv \
    --token-supply-staked-usd /tmp/sol_token_supply_staked_usd.csv \
    --output /tmp/sol_stake_ratio.csv
"""

from __future__ import annotations

import argparse
import csv
from decimal import Decimal, InvalidOperation
from pathlib import Path


def load_series(path: Path) -> dict[str, Decimal]:
    out: dict[str, Decimal] = {}
    with path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if "timestamp" not in reader.fieldnames or "value" not in reader.fieldnames:
            raise ValueError(f"CSV must contain timestamp,value: {path}")
        for row in reader:
            ts = (row.get("timestamp") or "").strip()
            raw = (row.get("value") or "").strip()
            if not ts or not raw:
                continue
            try:
                out[ts] = Decimal(raw)
            except InvalidOperation:
                continue
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--token-supply", type=Path, required=True)
    parser.add_argument("--token-price-usd", type=Path, required=True)
    parser.add_argument("--token-supply-staked-usd", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    supply = load_series(args.token_supply)
    price = load_series(args.token_price_usd)
    staked_usd = load_series(args.token_supply_staked_usd)

    timestamps = sorted(set(supply.keys()) & set(price.keys()) & set(staked_usd.keys()))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["timestamp", "value"])
        for ts in timestamps:
            p = price[ts]
            s = supply[ts]
            v = staked_usd[ts]
            if p <= 0 or s <= 0:
                continue
            stake_ratio = (v / p) / s
            writer.writerow([ts, str(stake_ratio)])
    print(f"Wrote {len(timestamps)} row(s) -> {args.output}")


if __name__ == "__main__":
    main()

