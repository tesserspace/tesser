"""Study the Price-Volume Impulse (PVI) factor on candle data."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class PviConfig:
    return_period: int
    volume_period: int


def _parse_timestamp(series: pd.Series) -> pd.DatetimeIndex | None:
    if series is None:
        return None
    if pd.api.types.is_datetime64_any_dtype(series):
        return pd.DatetimeIndex(series)
    if pd.api.types.is_integer_dtype(series) or pd.api.types.is_float_dtype(series):
        values = series.astype("int64", errors="ignore")
        # Heuristic: canonical parquet uses ns since epoch.
        unit = "ns" if values.max() > 10_000_000_000_000 else "ms"
        return pd.to_datetime(values, unit=unit, utc=True)
    return pd.to_datetime(series, utc=True, errors="coerce")


def load_candles(path: Path) -> pd.DataFrame:
    if path.suffix == ".parquet":
        df = pd.read_parquet(path)
    elif path.suffix == ".csv":
        df = pd.read_csv(path)
    else:
        raise ValueError(f"Unsupported extension: {path.suffix}")

    required = {"close", "volume"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Input data missing columns: {sorted(missing)}")

    if "timestamp" in df.columns:
        ts = _parse_timestamp(df["timestamp"])
        df = df.assign(timestamp=ts)
        df = df.sort_values("timestamp")

    df["close"] = df["close"].astype(float)
    df["volume"] = df["volume"].astype(float)
    return df.reset_index(drop=True)


def z_score(values: pd.Series, window: int) -> pd.Series:
    mean = values.rolling(window, min_periods=window).mean()
    std = values.rolling(window, min_periods=window).std(ddof=0)
    z = (values - mean) / std
    return z.replace([np.inf, -np.inf], np.nan)


def compute_pvi(df: pd.DataFrame, cfg: PviConfig) -> pd.DataFrame:
    close = df["close"]
    volume = df["volume"]
    ret = close.pct_change()
    z_ret = z_score(ret, cfg.return_period)
    z_vol = z_score(volume, cfg.volume_period)
    impulse = z_ret * np.maximum(z_vol, 0.0)

    out = df.copy()
    out["return"] = ret
    out["z_return"] = z_ret
    out["z_volume"] = z_vol
    out["impulse"] = impulse
    return out


def forward_return(close: pd.Series, horizon: int) -> pd.Series:
    return close.shift(-horizon) / close - 1.0


def _corr(a: pd.Series, b: pd.Series, method: str) -> float:
    joined = pd.concat([a, b], axis=1).dropna()
    if len(joined) < 3:
        return float("nan")
    return float(joined.iloc[:, 0].corr(joined.iloc[:, 1], method=method))


def _ic_t_stat(ic: float, n: int) -> float:
    if n <= 2 or not np.isfinite(ic) or abs(ic) >= 1.0:
        return float("nan")
    return float(ic * np.sqrt(n - 2) / np.sqrt(1.0 - ic * ic))


def summarize_factor(df: pd.DataFrame, horizons: list[int], quantiles: int) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    for h in horizons:
        fwd = forward_return(df["close"], h)
        ic = _corr(df["impulse"], fwd, method="pearson")
        ric = _corr(df["impulse"], fwd, method="spearman")
        joined = pd.concat([df["impulse"], fwd], axis=1).dropna()
        n = len(joined)
        ic_t = _ic_t_stat(ic, n)
        ric_t = _ic_t_stat(ric, n)

        q = pd.qcut(joined.iloc[:, 0], q=quantiles, labels=False, duplicates="drop")
        grouped = joined.iloc[:, 1].groupby(q)
        means = grouped.mean()
        spread = float(means.iloc[-1] - means.iloc[0]) if len(means) >= 2 else float("nan")

        rows.append(
            {
                "horizon": h,
                "n": n,
                "ic": ic,
                "ic_t": ic_t,
                "rank_ic": ric,
                "rank_ic_t": ric_t,
                "quantile_spread": spread,
            }
        )
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Study Price-Volume Impulse (PVI) factor")
    parser.add_argument("--data", type=Path, required=True, help="Path to CSV/Parquet candles")
    parser.add_argument("--return-period", type=int, default=48)
    parser.add_argument("--volume-period", type=int, default=48)
    parser.add_argument(
        "--horizons",
        default="1,3,5,10,30",
        help="Comma-separated forward return horizons (in bars)",
    )
    parser.add_argument("--quantiles", type=int, default=5)
    parser.add_argument("--output", type=Path, help="Optional CSV output for factor series")
    parser.add_argument(
        "--summary-output",
        type=Path,
        help="Optional CSV output for IC / spread summary",
    )
    args = parser.parse_args()

    horizons = [int(x) for x in args.horizons.split(",") if x.strip()]
    df = load_candles(args.data)
    features = compute_pvi(df, PviConfig(args.return_period, args.volume_period))
    summary = summarize_factor(features, horizons=horizons, quantiles=args.quantiles)

    print(summary.to_string(index=False))

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        features.to_csv(args.output, index=False)
        print(f"Factor series written to {args.output}")
    if args.summary_output:
        args.summary_output.parent.mkdir(parents=True, exist_ok=True)
        summary.to_csv(args.summary_output, index=False)
        print(f"Summary written to {args.summary_output}")


if __name__ == "__main__":
    main()

