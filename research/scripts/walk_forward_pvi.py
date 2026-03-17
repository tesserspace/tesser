"""Walk-forward optimization for the Price-Volume Impulse (PVI) strategy mapping."""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from itertools import product
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd
import toml


@dataclass(frozen=True)
class PviParams:
    return_period: int
    volume_period: int
    volume_z_threshold: float
    entry_threshold: float
    exit_threshold: float


def _parse_timestamp(series: pd.Series) -> pd.DatetimeIndex | None:
    if series is None:
        return None
    if pd.api.types.is_datetime64_any_dtype(series):
        return pd.DatetimeIndex(series)
    if pd.api.types.is_integer_dtype(series) or pd.api.types.is_float_dtype(series):
        values = series.astype("int64", errors="ignore")
        unit = "ns" if values.max() > 10_000_000_000_000 else "ms"
        return pd.to_datetime(values, unit=unit, utc=True)
    return pd.to_datetime(series, utc=True, errors="coerce")


def load_series(path: Path) -> tuple[pd.Series, pd.Series]:
    if path.suffix == ".parquet":
        df = pd.read_parquet(path)
    elif path.suffix == ".csv":
        df = pd.read_csv(path)
    else:
        raise ValueError(f"Unsupported extension: {path.suffix}")

    if "close" not in df or "volume" not in df:
        raise ValueError("Input data must contain 'close' and 'volume' columns")

    close = df["close"].astype(float)
    volume = df["volume"].astype(float)
    if "timestamp" in df:
        close.index = _parse_timestamp(df["timestamp"])
        volume.index = close.index
    return close, volume


def z_score(values: pd.Series, window: int) -> pd.Series:
    mean = values.rolling(window, min_periods=window).mean()
    std = values.rolling(window, min_periods=window).std(ddof=0)
    z = (values - mean) / std
    return z.replace([np.inf, -np.inf], np.nan)


def simulate_mapping(
    close: pd.Series,
    volume: pd.Series,
    params: PviParams,
    fee_bps: float = 0.0,
) -> float:
    ret = close.pct_change().fillna(0.0)
    z_ret = z_score(ret, params.return_period)
    z_vol = z_score(volume, params.volume_period)

    position = np.zeros(len(close), dtype=np.int8)
    current = 0
    for i in range(len(close)):
        zr = z_ret.iat[i]
        zv = z_vol.iat[i]
        if not np.isfinite(zr) or not np.isfinite(zv) or zv < params.volume_z_threshold:
            current = 0
            position[i] = current
            continue

        if current == 0:
            if zr >= params.entry_threshold:
                current = 1
            elif zr <= -params.entry_threshold:
                current = -1
        elif current == 1:
            if zr <= -params.exit_threshold:
                current = 0
        elif current == -1:
            if zr >= params.exit_threshold:
                current = 0
        position[i] = current

    pos = pd.Series(position, index=close.index, dtype=float)
    pnl = pos.shift(1).fillna(0.0) * ret

    if fee_bps > 0:
        turnover = pos.diff().abs().fillna(0.0)
        pnl = pnl - turnover * (fee_bps / 10_000.0)

    return float(pnl.cumsum().iloc[-1])


def parse_range_int(values: str) -> list[int]:
    parts = [int(value.strip()) for value in values.split(",") if value.strip()]
    if not parts:
        raise ValueError("At least one value must be provided")
    return parts


def parse_range_float(values: str) -> list[float]:
    parts = [float(value.strip()) for value in values.split(",") if value.strip()]
    if not parts:
        raise ValueError("At least one value must be provided")
    return parts


def walk_forward(
    close: pd.Series,
    volume: pd.Series,
    train_window: int,
    test_window: int,
    grid: Iterable[PviParams],
    fee_bps: float,
) -> list[dict[str, object]]:
    results: list[dict[str, object]] = []
    end = len(close)
    step = test_window

    if end < train_window + test_window:
        raise ValueError("Not enough data for the requested windows")

    window_index = 0
    for start in range(0, end - train_window - test_window + 1, step):
        train_close = close.iloc[start : start + train_window]
        train_volume = volume.iloc[start : start + train_window]
        test_close = close.iloc[start + train_window : start + train_window + test_window]
        test_volume = volume.iloc[start + train_window : start + train_window + test_window]

        best_score = float("-inf")
        best_params: PviParams | None = None
        for params in grid:
            score = simulate_mapping(train_close, train_volume, params, fee_bps=fee_bps)
            if score > best_score:
                best_score = score
                best_params = params

        if best_params is None:
            continue

        test_score = simulate_mapping(test_close, test_volume, best_params, fee_bps=fee_bps)
        results.append(
            {
                "window": window_index,
                "train_start": train_close.index[0] if len(train_close.index) else start,
                "train_end": train_close.index[-1] if len(train_close.index) else start + train_window,
                "test_start": test_close.index[0] if len(test_close.index) else start + train_window,
                "test_end": test_close.index[-1] if len(test_close.index) else start + train_window + test_window,
                "train_score": best_score,
                "test_score": test_score,
                **best_params.__dict__,
            }
        )
        window_index += 1

    return results


def aggregate_best_params(results: list[dict[str, object]]) -> PviParams:
    scores: defaultdict[tuple[object, ...], list[float]] = defaultdict(list)
    for row in results:
        key = (
            int(row["return_period"]),
            int(row["volume_period"]),
            float(row["volume_z_threshold"]),
            float(row["entry_threshold"]),
            float(row["exit_threshold"]),
        )
        scores[key].append(float(row["test_score"]))
    best_key = max(scores.items(), key=lambda item: np.mean(item[1]))[0]
    return PviParams(
        return_period=int(best_key[0]),
        volume_period=int(best_key[1]),
        volume_z_threshold=float(best_key[2]),
        entry_threshold=float(best_key[3]),
        exit_threshold=float(best_key[4]),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Walk-forward optimizer for PVI mapping")
    parser.add_argument("--data", type=Path, required=True, help="Path to CSV/Parquet candles")
    parser.add_argument("--symbol", default="SOLUSDT")
    parser.add_argument("--train-window", type=int, default=20_000)
    parser.add_argument("--test-window", type=int, default=5_000)
    parser.add_argument("--return-periods", default="24,48,96")
    parser.add_argument("--volume-periods", default="24,48,96")
    parser.add_argument("--volume-z-thresholds", default="0.5,1.0,1.5")
    parser.add_argument("--entry-thresholds", default="0.8,1.0,1.2")
    parser.add_argument("--exit-thresholds", default="0.2,0.25,0.3")
    parser.add_argument("--fee-bps", type=float, default=0.0)
    parser.add_argument("--summary-csv", type=Path, help="Optional output CSV for per-window stats")
    parser.add_argument(
        "--config-output",
        type=Path,
        default=Path("strategies/pvi_walk_forward.toml"),
        help="Location to write the resulting tesser strategy config",
    )
    args = parser.parse_args()

    close, volume = load_series(args.data)
    return_periods = parse_range_int(args.return_periods)
    volume_periods = parse_range_int(args.volume_periods)
    vol_thresholds = parse_range_float(args.volume_z_thresholds)
    entry_thresholds = parse_range_float(args.entry_thresholds)
    exit_thresholds = parse_range_float(args.exit_thresholds)

    grid = [
        PviParams(rp, vp, vz, en, ex)
        for rp, vp, vz, en, ex in product(
            return_periods,
            volume_periods,
            vol_thresholds,
            entry_thresholds,
            exit_thresholds,
        )
        if rp > 0 and vp > 0 and ex > 0 and en > 0 and ex < en
    ]
    if not grid:
        raise ValueError("Parameter grid is empty (check your ranges)")

    results = walk_forward(
        close,
        volume,
        train_window=args.train_window,
        test_window=args.test_window,
        grid=grid,
        fee_bps=args.fee_bps,
    )
    if not results:
        raise RuntimeError("Walk-forward run produced no valid windows")

    if args.summary_csv:
        args.summary_csv.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(results).to_csv(args.summary_csv, index=False)

    best = aggregate_best_params(results)
    config = {
        "strategy_name": "PriceVolumeImpulseTrend",
        "params": {
            "symbol": args.symbol,
            "return_period": best.return_period,
            "volume_period": best.volume_period,
            "min_samples": max(best.return_period, best.volume_period) + 16,
            "volume_z_threshold": best.volume_z_threshold,
            "return_z_entry": best.entry_threshold,
            "return_z_exit": best.exit_threshold,
            "atr_period": 14,
            "stop_loss_atr_multiplier": 2.0,
        },
    }
    if args.config_output:
        args.config_output.parent.mkdir(parents=True, exist_ok=True)
        args.config_output.write_text(toml.dumps(config))

    avg_test = np.mean([row["test_score"] for row in results])
    print(f"Completed {len(results)} walk-forward windows")
    print(f"Average test score: {avg_test:.4f}")
    print(f"Selected params -> {best}")
    if args.config_output:
        print(f"Config written to {args.config_output}")
    if args.summary_csv:
        print(f"Summary CSV written to {args.summary_csv}")


if __name__ == "__main__":
    main()

