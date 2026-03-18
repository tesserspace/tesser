# RFC 0001: On-chain Metrics Stream (REV / Fees / Staking) for tesser

## Summary

Add a first-class market event type that carries on-chain metrics (e.g. Solana REV, priority fees, MEV tips, staking rate) so strategies can consume them the same way they consume `Candle`, `Tick`, and `OrderBook`.

This enables “true SOL on-chain factors” inside the tesser engine instead of relying on proxies like exchange volume.

## Motivation

Today, `tesser-strategy::StrategyContext` exposes:

- recent candles (`Candle`)
- recent ticks (`Tick`)
- recent order books (`OrderBook`)
- positions

But it does not expose on-chain time series such as:

- REV (base fees + priority fees + tips)
- fee market variables (priority fee distribution, Jito tips, etc.)
- staking participation / unlock schedules
- active addresses / DEX volume / TVL (if desired)

As a result, strategies that want to trade “network revenue / activity” must either:

1. approximate with exchange-derived variables (portable but imperfect), or
2. fork the engine and glue an external feature store.

## Goals

- Allow strategies to subscribe to metric streams by `(symbol, metric_id)`.
- Store and replay metrics in Parquet for backtesting, aligned with candle timestamps.
- Keep the API composable: metrics should look like “just another event”.

## Non-goals

- Specifying a single canonical provider (Glassnode/Santiment/Helius/etc.). Multiple sources are expected.
- Shipping a full metrics catalog initially; start with a minimal set.

## Proposed Design

### 1) `tesser-core`: new metric type

Introduce:

- `OnChainMetric` (struct):
  - `symbol: Symbol`
  - `metric: String` (metric id, e.g. `sol.priority_fees`)
  - `value: Decimal`
  - `timestamp: NanoTime`
  - optional `source: String`

Note: we do **not** require adding a `MarketEvent::Metric` variant for backtesting. The backtester can ingest an independent metric stream and inject observations into `StrategyContext` at the correct time.

### 2) `tesser-data`: Parquet schema + readers

Add canonical Parquet schema for metrics:

- `timestamp` (ns since epoch)
- `symbol`
- `metric`
- `value`
- `source` (optional)

Add a `ParquetMetricStream` analogous to `ParquetMarketStream`.

### 3) `tesser-strategy`: context accessors + history window

Extend `StrategyContext` to hold a bounded history per `(symbol, metric)`:

- `metrics_for(symbol, metric) -> Option<&VecDeque<OnChainMetric>>`
- `latest_metric(symbol, metric) -> Option<&OnChainMetric>`

Metric routing is explicitly opt-in via the backtest harness / live engine wiring.

### 4) `tesser-cli`: backtest wiring

Extend `backtest run` to accept metric inputs:

- `--metric-data /path/to/metrics.parquet` (repeatable)

During backtests, merge candle and metric event streams by timestamp (stable ordering).

### 5) Research workflow support

Add a small `research/scripts/` helper to align metrics to candles (forward-fill or last-observation-carried-forward with explicit lag) and export canonical metric parquet.

## Migration / Compatibility

- Existing strategies remain unaffected.
- Metrics are opt-in: if no metric stream is provided, metric accessors return `None`.

## Status (Implemented on this branch)

- `tesser-core`: `OnChainMetric { symbol, metric, value, timestamp, source }`
- `tesser-data`: `canonical_metric_schema()` + `ParquetMetricStream` + `MergedMetricStream`
- `tesser-strategy`: `StrategyContext::{push_metric, metrics_for, latest_metric_value}`
- `tesser-backtester`: optional metric stream ingestion aligned to candle/tick timestamps
- `tesser-cli`:
  - `backtest run|batch --metric-data ...`
  - `data normalize-metrics --input ... --output ...` (CSV → canonical metric parquet)

## Open Questions

- Do we standardize metric time zones / units (e.g. USD vs token-denominated)?
- How do we represent “per-interval” metrics vs instantaneous gauges (sum vs last)?
- What is the default lag policy to avoid look-ahead when metrics are published late?

### Note on daily metrics

Many provider series are *daily aggregates* labeled by `date=YYYY-MM-DD`. For conservative backtests,
prefer shifting (lagging) the observation timestamp by 1 day so you only trade on a value after it
could have been observed in reality.
