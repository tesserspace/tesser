use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Decimal128Builder, StringBuilder, TimestampNanosecondBuilder};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use rust_decimal::Decimal;
use tempfile::tempdir;

use tesser_backtester::{BacktestConfig, BacktestMode, BacktestStream, Backtester};
use tesser_core::{AssetId, Candle, Instrument, InstrumentKind, Interval, Symbol, Tick, Fill};
use tesser_data::encoding::candles_to_batch;
use tesser_data::metrics::MergedMetricStream;
use tesser_data::schema::{canonical_decimal_type, canonical_metric_schema, CANONICAL_DECIMAL_SCALE_U32};
use tesser_data::parquet::ParquetMarketStream;
use tesser_execution::{ExecutionEngine, FixedOrderSizer, NoopRiskChecker};
use tesser_markets::MarketRegistry;
use tesser_paper::{FeeScheduleConfig, PaperExecutionClient};
use tesser_strategy::{Strategy, StrategyContext, StrategyResult};

fn rescale_decimal(mut value: Decimal) -> i128 {
    value.rescale(CANONICAL_DECIMAL_SCALE_U32);
    value.mantissa()
}

fn write_parquet_file(path: &PathBuf, batch: &arrow::record_batch::RecordBatch) -> Result<()> {
    let file = std::fs::File::create(path)
        .with_context(|| format!("failed to create {}", path.display()))?;
    let props = WriterProperties::builder().build();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close().map(|_| ()).map_err(Into::into)
}

fn metric_batch(rows: &[(DateTime<Utc>, &str, &str, Decimal, Option<&str>)]) -> Result<arrow::record_batch::RecordBatch> {
    let schema = canonical_metric_schema();
    let mut timestamps = TimestampNanosecondBuilder::new();
    let mut symbols = StringBuilder::new();
    let mut metrics = StringBuilder::new();
    let mut values = Decimal128Builder::new().with_data_type(canonical_decimal_type());
    let mut sources = StringBuilder::new();

    for (ts, symbol, metric, value, source) in rows {
        let nanos = ts
            .timestamp_nanos_opt()
            .unwrap_or_else(|| ts.timestamp_micros() * 1_000);
        timestamps.append_value(nanos);
        symbols.append_value(*symbol);
        metrics.append_value(*metric);
        values.append_value(rescale_decimal(*value));
        match source {
            Some(src) => sources.append_value(*src),
            None => sources.append_null(),
        }
    }

    arrow::record_batch::RecordBatch::try_new(
        schema,
        vec![
            Arc::new(timestamps.finish()),
            Arc::new(symbols.finish()),
            Arc::new(metrics.finish()),
            Arc::new(values.finish()),
            Arc::new(sources.finish()),
        ],
    )
    .context("failed to build metric batch")
}

struct MetricAssertingStrategy {
    symbol: Symbol,
    metric: String,
    expected: Vec<Decimal>,
    seen: usize,
}

#[async_trait::async_trait]
impl Strategy for MetricAssertingStrategy {
    fn name(&self) -> &str {
        "metric_asserting"
    }

    fn symbol(&self) -> Symbol {
        self.symbol
    }

    fn configure(&mut self, _params: toml::Value) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, _candle: &Candle) -> StrategyResult<()> {
        let value = ctx
            .latest_metric_value(self.symbol, &self.metric)
            .ok_or_else(|| tesser_strategy::StrategyError::Internal("missing metric".into()))?;
        let expected = self
            .expected
            .get(self.seen)
            .copied()
            .ok_or_else(|| tesser_strategy::StrategyError::Internal("too many candles".into()))?;
        assert_eq!(value, expected);
        self.seen += 1;
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<tesser_core::Signal> {
        Vec::new()
    }
}

#[tokio::test]
async fn backtester_ingests_metrics_before_candles() -> Result<()> {
    let dir = tempdir()?;
    let candle_path = dir.path().join("candles.parquet");
    let metric_path = dir.path().join("metrics.parquet");

    let symbol = Symbol::from("BTCUSDT");
    let t1 = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
    let t2 = DateTime::<Utc>::from_timestamp(1_700_000_060, 0).unwrap();

    let candles = vec![
        Candle {
            symbol,
            interval: Interval::OneMinute,
            open: Decimal::new(100, 0),
            high: Decimal::new(110, 0),
            low: Decimal::new(95, 0),
            close: Decimal::new(105, 0),
            volume: Decimal::new(1, 0),
            timestamp: t1,
        },
        Candle {
            symbol,
            interval: Interval::OneMinute,
            open: Decimal::new(105, 0),
            high: Decimal::new(115, 0),
            low: Decimal::new(100, 0),
            close: Decimal::new(111, 0),
            volume: Decimal::new(1, 0),
            timestamp: t2,
        },
    ];
    let candle_batch = candles_to_batch(&candles)?;
    write_parquet_file(&candle_path, &candle_batch)?;

    let metric_name = "sol.priority_fees";
    write_parquet_file(
        &metric_path,
        &metric_batch(&[
            (t1, "BTCUSDT", metric_name, Decimal::new(1, 0), None),
            (t2, "BTCUSDT", metric_name, Decimal::new(2, 0), None),
        ])?,
    )?;

    let market_registry = Arc::new(MarketRegistry::from_instruments(vec![Instrument {
        symbol,
        base: AssetId::from("BTC"),
        quote: AssetId::from("USDT"),
        kind: InstrumentKind::Spot,
        settlement_currency: AssetId::from("USDT"),
        tick_size: Decimal::new(1, 2),
        lot_size: Decimal::new(1, 6),
    }])?);

    let fee_model = FeeScheduleConfig::flat(Decimal::ZERO).build_model();
    let paper = Arc::new(PaperExecutionClient::with_cash_asset(
        "paper-test".to_string(),
        vec![symbol],
        Decimal::ZERO,
        fee_model,
        AssetId::from("USDT"),
    ));
    paper.initialize_balance(AssetId::from("USDT"), Decimal::new(10_000, 0)).await;

    let execution = ExecutionEngine::new(
        paper,
        Box::new(FixedOrderSizer {
            quantity: Decimal::new(1, 0),
        }),
        Arc::new(NoopRiskChecker),
    );

    let mut cfg = BacktestConfig::new(symbol);
    cfg.mode = BacktestMode::Candle;

    let strategy: Box<dyn Strategy> = Box::new(MetricAssertingStrategy {
        symbol,
        metric: metric_name.to_string(),
        expected: vec![Decimal::new(1, 0), Decimal::new(2, 0)],
        seen: 0,
    });

    let stream: BacktestStream = Box::new(ParquetMarketStream::with_candles(
        vec![symbol],
        vec![candle_path],
    ));
    let metrics = MergedMetricStream::new(vec![metric_path]);

    let report = Backtester::new(
        cfg,
        strategy,
        execution,
        None,
        market_registry,
        Some(stream),
        None,
        Some(metrics),
    )
    .run()
    .await?;

    assert_eq!(report.total_trades, 0);
    Ok(())
}

