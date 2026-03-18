use std::collections::VecDeque;
use std::path::PathBuf;

use anyhow::{anyhow, Context, Result};
use arrow::array::{Array, Decimal128Array, Int64Array, StringArray, TimestampNanosecondArray};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use parquet::arrow::async_reader::ParquetRecordBatchStream;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use rust_decimal::Decimal;
use tokio::fs::File;

use tesser_core::{OnChainMetric, Symbol};

const DEFAULT_BATCH_SIZE: usize = 4_096;

/// Chronological merger for multiple metric parquet inputs.
///
/// This avoids look-ahead when users provide per-metric parquet files that overlap in time.
pub struct MergedMetricStream {
    streams: Vec<ParquetMetricStream>,
    peeks: Vec<Option<OnChainMetric>>,
}

impl MergedMetricStream {
    #[must_use]
    pub fn new(paths: Vec<PathBuf>) -> Self {
        let streams = paths
            .into_iter()
            .map(|path| ParquetMetricStream::new(vec![path]))
            .collect::<Vec<_>>();
        let peeks = vec![None; streams.len()];
        Self { streams, peeks }
    }

    pub async fn next(&mut self) -> Result<Option<OnChainMetric>> {
        for (idx, stream) in self.streams.iter_mut().enumerate() {
            if self.peeks[idx].is_none() {
                self.peeks[idx] = stream.next().await?;
            }
        }

        let mut best_idx: Option<usize> = None;
        for (idx, metric) in self.peeks.iter().enumerate() {
            let Some(metric) = metric.as_ref() else {
                continue;
            };
            best_idx = match best_idx {
                None => Some(idx),
                Some(existing) => {
                    let current = self.peeks[existing].as_ref().expect("peek must exist");
                    if metric.timestamp < current.timestamp {
                        Some(idx)
                    } else {
                        Some(existing)
                    }
                }
            };
        }

        let Some(idx) = best_idx else {
            return Ok(None);
        };
        Ok(self.peeks[idx].take())
    }
}

/// Streaming reader for canonical on-chain metric parquet files.
pub struct ParquetMetricStream {
    loader: MetricBatchLoader,
    columns: Option<MetricColumns>,
}

impl ParquetMetricStream {
    #[must_use]
    pub fn new(paths: Vec<PathBuf>) -> Self {
        Self {
            loader: MetricBatchLoader::new(paths),
            columns: None,
        }
    }

    pub async fn next(&mut self) -> Result<Option<OnChainMetric>> {
        loop {
            if !self.loader.ensure_batch().await? {
                return Ok(None);
            }
            if let Some(schema) = self.loader.take_schema_update() {
                self.columns = Some(MetricColumns::from_schema(&schema)?);
            }
            if let Some((batch, row)) = self.loader.next_row() {
                let columns = self
                    .columns
                    .as_ref()
                    .ok_or_else(|| anyhow!("metric schema not initialized"))?;
                return decode_metric(&batch, row, columns).map(Some);
            }
        }
    }
}

struct MetricColumns {
    timestamp: usize,
    symbol: usize,
    metric: usize,
    value: usize,
    source: Option<usize>,
}

impl MetricColumns {
    fn from_schema(schema: &SchemaRef) -> Result<Self> {
        let timestamp = field_idx(schema, "timestamp")?;
        let symbol = field_idx(schema, "symbol")?;
        let metric = field_idx(schema, "metric")?;
        let value = field_idx(schema, "value")?;
        let source = field_idx_optional(schema, "source");
        Ok(Self {
            timestamp,
            symbol,
            metric,
            value,
            source,
        })
    }
}

fn field_idx(schema: &SchemaRef, name: &str) -> Result<usize> {
    schema
        .index_of(name)
        .map_err(|_| anyhow!("missing required field '{name}'"))
}

fn field_idx_optional(schema: &SchemaRef, name: &str) -> Option<usize> {
    schema.index_of(name).ok()
}

fn decode_metric(batch: &RecordBatch, row: usize, columns: &MetricColumns) -> Result<OnChainMetric> {
    let symbol = symbol_value(batch, columns.symbol, row)?;
    let metric = string_value(batch, columns.metric, row)?;
    let value = decimal_value(batch, columns.value, row)?;
    let timestamp = timestamp_value(batch, columns.timestamp, row)?;
    let source = columns
        .source
        .map(|idx| string_value_optional(batch, idx, row))
        .transpose()?
        .flatten();
    Ok(OnChainMetric {
        symbol,
        metric,
        value,
        timestamp,
        source,
    })
}

fn string_value(batch: &RecordBatch, column: usize, row: usize) -> Result<String> {
    let array = as_array::<StringArray>(batch, column)?;
    if array.is_null(row) {
        return Err(anyhow!("column {column} contains null string"));
    }
    Ok(array.value(row).to_string())
}

fn string_value_optional(batch: &RecordBatch, column: usize, row: usize) -> Result<Option<String>> {
    let array = as_array::<StringArray>(batch, column)?;
    if array.is_null(row) {
        return Ok(None);
    }
    Ok(Some(array.value(row).to_string()))
}

fn symbol_value(batch: &RecordBatch, column: usize, row: usize) -> Result<Symbol> {
    let raw = string_value(batch, column, row)?;
    Ok(Symbol::from(raw.as_str()))
}

fn decimal_value(batch: &RecordBatch, column: usize, row: usize) -> Result<Decimal> {
    let array = as_array::<Decimal128Array>(batch, column)?;
    if array.is_null(row) {
        return Err(anyhow!("column {column} contains null decimal"));
    }
    Ok(Decimal::from_i128_with_scale(
        array.value(row),
        array.scale() as u32,
    ))
}

fn timestamp_value(batch: &RecordBatch, column: usize, row: usize) -> Result<DateTime<Utc>> {
    if let Some(array) = batch
        .column(column)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
    {
        if array.is_null(row) {
            return Err(anyhow!("column {column} contains null timestamp"));
        }
        let nanos = array.value(row);
        let secs = nanos.div_euclid(1_000_000_000);
        let sub = nanos.rem_euclid(1_000_000_000) as u32;
        return DateTime::<Utc>::from_timestamp(secs, sub)
            .ok_or_else(|| anyhow!("timestamp overflow for value {nanos}"));
    }
    if let Some(array) = batch.column(column).as_any().downcast_ref::<Int64Array>() {
        if array.is_null(row) {
            return Err(anyhow!("column {column} contains null timestamp"));
        }
        let nanos = array.value(row);
        let secs = nanos.div_euclid(1_000_000_000);
        let sub = nanos.rem_euclid(1_000_000_000) as u32;
        return DateTime::<Utc>::from_timestamp(secs, sub)
            .ok_or_else(|| anyhow!("timestamp overflow for value {nanos}"));
    }
    Err(anyhow!(
        "column {column} type mismatch; expected timestamp nanoseconds or int64"
    ))
}

fn as_array<T: Array + 'static>(batch: &RecordBatch, column: usize) -> Result<&T> {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| anyhow!("column {column} type mismatch"))
}

struct MetricBatchLoader {
    paths: VecDeque<PathBuf>,
    stream: Option<ParquetRecordBatchStream<File>>,
    schema: Option<SchemaRef>,
    schema_update: Option<SchemaRef>,
    batches: VecDeque<RecordBatch>,
    row: usize,
    batch_size: usize,
}

impl MetricBatchLoader {
    fn new(paths: Vec<PathBuf>) -> Self {
        Self {
            paths: VecDeque::from(paths),
            stream: None,
            schema: None,
            schema_update: None,
            batches: VecDeque::new(),
            row: 0,
            batch_size: DEFAULT_BATCH_SIZE,
        }
    }

    async fn ensure_batch(&mut self) -> Result<bool> {
        loop {
            if self.batches.front().is_some_and(|batch| self.row < batch.num_rows()) {
                return Ok(true);
            }
            self.batches.pop_front();
            self.row = 0;

            if self.batches.is_empty() {
                if let Some(stream) = self.stream.as_mut() {
                    if let Some(batch) = stream.next().await.transpose()? {
                        self.batches.push_back(batch);
                        continue;
                    }
                }

                if !self.open_next_file().await? {
                    return Ok(false);
                }
            }
        }
    }

    fn next_row(&mut self) -> Option<(RecordBatch, usize)> {
        let batch = self.batches.front()?.clone();
        if self.row >= batch.num_rows() {
            return None;
        }
        let row = self.row;
        self.row += 1;
        Some((batch, row))
    }

    fn take_schema_update(&mut self) -> Option<SchemaRef> {
        self.schema_update.take()
    }

    async fn open_next_file(&mut self) -> Result<bool> {
        let Some(path) = self.paths.pop_front() else {
            return Ok(false);
        };
        let file = File::open(&path)
            .await
            .with_context(|| format!("failed to open {}", path.display()))?;
        let builder = ParquetRecordBatchStreamBuilder::new(file)
            .await
            .with_context(|| format!("failed to read parquet {}", path.display()))?
            .with_batch_size(self.batch_size);
        let schema = builder.schema().clone();
        if self.schema.as_ref().is_none_or(|existing| existing != &schema) {
            self.schema_update = Some(schema.clone());
            self.schema = Some(schema);
        }
        self.stream = Some(builder.build()?);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{canonical_decimal_type, canonical_metric_schema, CANONICAL_DECIMAL_SCALE_U32};
    use arrow::array::{Decimal128Builder, StringBuilder, TimestampNanosecondBuilder};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::path::PathBuf;
    use std::sync::Arc;
    use tempfile::tempdir;
    use tesser_core::to_nanos;

    fn rescale_decimal(mut value: Decimal) -> i128 {
        value.rescale(CANONICAL_DECIMAL_SCALE_U32);
        value.mantissa()
    }

    fn write_parquet_file(path: &PathBuf, batch: &RecordBatch) -> Result<()> {
        let file = std::fs::File::create(path)
            .with_context(|| format!("failed to create {}", path.display()))?;
        let props = WriterProperties::builder().build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
        writer.write(batch)?;
        writer.close().map(|_| ()).map_err(Into::into)
    }

    fn metric_batch(rows: &[(DateTime<Utc>, &str, &str, Decimal, Option<&str>)]) -> Result<RecordBatch> {
        let schema = canonical_metric_schema();
        let mut timestamps = TimestampNanosecondBuilder::new();
        let mut symbols = StringBuilder::new();
        let mut metrics = StringBuilder::new();
        let mut values = Decimal128Builder::new().with_data_type(canonical_decimal_type());
        let mut sources = StringBuilder::new();

        for (ts, symbol, metric, value, source) in rows {
            timestamps.append_value(to_nanos(ts));
            symbols.append_value(*symbol);
            metrics.append_value(*metric);
            values.append_value(rescale_decimal(*value));
            match source {
                Some(src) => sources.append_value(*src),
                None => sources.append_null(),
            }
        }

        RecordBatch::try_new(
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

    #[tokio::test]
    async fn reads_metrics_in_order() -> Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("metrics.parquet");
        let t1 = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let t2 = DateTime::<Utc>::from_timestamp(1_700_000_060, 0).unwrap();
        let batch = metric_batch(&[
            (t1, "BTCUSDT", "sol.priority_fees", Decimal::new(1, 0), Some("test")),
            (t2, "BTCUSDT", "sol.priority_fees", Decimal::new(2, 0), None),
        ])?;
        write_parquet_file(&path, &batch)?;

        let mut stream = ParquetMetricStream::new(vec![path]);
        let first = stream.next().await?.expect("expected first metric");
        assert_eq!(first.metric, "sol.priority_fees");
        assert_eq!(first.value, Decimal::new(1, 0));
        assert_eq!(first.source.as_deref(), Some("test"));
        assert_eq!(first.timestamp, t1);

        let second = stream.next().await?.expect("expected second metric");
        assert_eq!(second.value, Decimal::new(2, 0));
        assert!(second.source.is_none());
        assert_eq!(second.timestamp, t2);

        assert!(stream.next().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn merges_multiple_files_chronologically() -> Result<()> {
        let dir = tempdir()?;
        let a = dir.path().join("a.parquet");
        let b = dir.path().join("b.parquet");
        let t1 = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let t2 = DateTime::<Utc>::from_timestamp(1_700_000_060, 0).unwrap();

        write_parquet_file(
            &a,
            &metric_batch(&[(t2, "BTCUSDT", "sol.rev_total", Decimal::new(2, 0), None)])?,
        )?;
        write_parquet_file(
            &b,
            &metric_batch(&[(t1, "BTCUSDT", "sol.rev_total", Decimal::new(1, 0), None)])?,
        )?;

        let mut merged = MergedMetricStream::new(vec![a, b]);
        let first = merged.next().await?.expect("expected first metric");
        let second = merged.next().await?.expect("expected second metric");
        assert_eq!(first.timestamp, t1);
        assert_eq!(second.timestamp, t2);
        assert!(merged.next().await?.is_none());
        Ok(())
    }
}
