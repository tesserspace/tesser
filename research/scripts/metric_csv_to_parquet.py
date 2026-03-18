"""Convert a metric CSV into Tesser's canonical on-chain metric parquet schema.

This is intentionally provider-agnostic: you can export data from Blockworks, Flipside, Dune,
Solana RPC snapshots, etc., reshape it into a simple CSV, and convert it here.

Canonical schema:
  - timestamp: UTC timestamp (ns precision)
  - symbol: e.g. "SOLUSDT"
  - metric: e.g. "sol.priority_fees"
  - value: decimal128(38, 18)
  - source: optional string label
"""

from __future__ import annotations

import argparse
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


DECIMAL_TYPE = pa.decimal128(38, 18)


def _parse_timestamp(series: pd.Series) -> pd.DatetimeIndex:
    if pd.api.types.is_datetime64_any_dtype(series):
        ts = pd.DatetimeIndex(series)
        if ts.tz is None:
            return ts.tz_localize("UTC")
        return ts.tz_convert("UTC")

    if pd.api.types.is_integer_dtype(series) or pd.api.types.is_float_dtype(series):
        values = series.astype("int64", errors="ignore")
        unit = "ns" if values.max() > 10_000_000_000_000 else "ms"
        return pd.to_datetime(values, unit=unit, utc=True)

    return pd.to_datetime(series, utc=True, errors="raise")


def _to_decimal(value: object) -> Decimal:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        raise ValueError("metric value contains null/NaN")
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def build_table(
    df: pd.DataFrame,
    symbol_default: str | None,
    metric_default: str | None,
    source_default: str | None,
) -> pa.Table:
    if "timestamp" not in df.columns:
        raise ValueError("CSV must contain a 'timestamp' column")
    if "value" not in df.columns:
        raise ValueError("CSV must contain a 'value' column")

    ts = _parse_timestamp(df["timestamp"]).astype("datetime64[ns]")

    if "symbol" in df.columns:
        symbol = df["symbol"].astype(str)
    elif symbol_default is not None:
        symbol = pd.Series([symbol_default] * len(df))
    else:
        raise ValueError("missing 'symbol' column (and no --symbol default provided)")

    if "metric" in df.columns:
        metric = df["metric"].astype(str)
    elif metric_default is not None:
        metric = pd.Series([metric_default] * len(df))
    else:
        raise ValueError("missing 'metric' column (and no --metric default provided)")

    if "source" in df.columns:
        source = df["source"].astype("string")
    elif source_default is not None:
        source = pd.Series([source_default] * len(df), dtype="string")
    else:
        source = pd.Series([pd.NA] * len(df), dtype="string")

    values = pa.array([_to_decimal(v) for v in df["value"].tolist()], type=DECIMAL_TYPE)

    table = pa.table(
        {
            "timestamp": pa.array(ts.to_pydatetime(), type=pa.timestamp("ns", tz="UTC")),
            "symbol": pa.array(symbol.tolist(), type=pa.utf8()),
            "metric": pa.array(metric.tolist(), type=pa.utf8()),
            "value": values,
            "source": pa.array(source.fillna(pd.NA).tolist(), type=pa.utf8()),
        }
    )
    table = table.sort_by([("timestamp", "ascending")])
    return table


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True, help="Input CSV path")
    parser.add_argument("--output", type=Path, required=True, help="Output parquet path")
    parser.add_argument("--symbol", type=str, default=None, help="Default symbol if column missing")
    parser.add_argument("--metric", type=str, default=None, help="Default metric if column missing")
    parser.add_argument("--source", type=str, default=None, help="Default source if column missing")
    args = parser.parse_args()

    df = pd.read_csv(args.input)
    table = build_table(df, args.symbol, args.metric, args.source)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, args.output, compression="zstd")
    print(f"Wrote {table.num_rows} row(s) -> {args.output}")


if __name__ == "__main__":
    main()

