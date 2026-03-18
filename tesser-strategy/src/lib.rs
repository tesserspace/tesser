//! Strategy trait definitions, shared context, and a portfolio of reference strategies.

extern crate self as tesser_strategy;

use async_trait::async_trait;
pub use tesser_strategy_macros::register_strategy;
pub use toml::Value;

use chrono::{DateTime, Duration, Utc};
use once_cell::sync::Lazy;
use rust_decimal::MathematicalOps;
use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use tesser_core::{
    Candle, ExecutionHint, ExitStrategy, Fill, OrderBook, Position, Quantity, Signal, SignalKind,
    Symbol, Tick, OnChainMetric, NanoTime,
};
use tesser_cortex::{CortexConfig, CortexDevice, CortexEngine, FeatureBuffer};
use tesser_indicators::{
    indicators::{Atr, BollingerBands, Ichimoku, IchimokuOutput, Macd, PriceVolumeImpulse, Rsi, Sma},
    indicators::RollingZScore,
    Indicator,
};
use tesser_markets::MarketRegistry;
use thiserror::Error;
use uuid::Uuid;

/// Result alias used within strategy implementations.
pub type StrategyResult<T> = Result<T, StrategyError>;

/// Failure variants surfaced by strategies.
#[derive(Debug, Error)]
pub enum StrategyError {
    /// Raised when a strategy's configuration cannot be parsed or is invalid.
    #[error("configuration is invalid: {0}")]
    InvalidConfig(String),
    /// Raised when the strategy lacks sufficient historical data to proceed.
    #[error("not enough historical data to compute indicators")]
    NotEnoughData,
    /// Used for all other errors that should bubble up to the caller.
    #[error("an internal strategy error occurred: {0}")]
    Internal(String),
}

/// Immutable view of recent market data and portfolio state shared with strategies.
pub struct StrategyContext {
    recent_candles: VecDeque<Candle>,
    recent_ticks: VecDeque<Tick>,
    recent_order_books: VecDeque<OrderBook>,
    recent_metrics: VecDeque<OnChainMetric>,
    positions: Vec<Position>,
    candle_index: HashMap<Symbol, VecDeque<Candle>>,
    tick_index: HashMap<Symbol, VecDeque<Tick>>,
    order_book_index: HashMap<Symbol, VecDeque<OrderBook>>,
    metric_index: HashMap<(Symbol, String), VecDeque<OnChainMetric>>,
    position_index: HashMap<Symbol, Position>,
    max_history: usize,
    market_registry: Option<Arc<MarketRegistry>>,
}

impl StrategyContext {
    /// Create a new context keeping up to `max_history` events in memory.
    pub fn new(max_history: usize) -> Self {
        let capacity = max_history.max(1);
        Self {
            recent_candles: VecDeque::with_capacity(capacity),
            recent_ticks: VecDeque::with_capacity(capacity),
            recent_order_books: VecDeque::with_capacity(capacity),
            recent_metrics: VecDeque::with_capacity(capacity),
            positions: Vec::new(),
            candle_index: HashMap::new(),
            tick_index: HashMap::new(),
            order_book_index: HashMap::new(),
            metric_index: HashMap::new(),
            position_index: HashMap::new(),
            max_history: capacity,
            market_registry: None,
        }
    }

    fn push_with_capacity<T>(buffer: &mut VecDeque<T>, item: T, limit: usize) {
        if buffer.len() >= limit {
            buffer.pop_front();
        }
        buffer.push_back(item);
    }

    /// Push a candle while respecting the configured history size.
    pub fn push_candle(&mut self, candle: Candle) {
        let symbol = candle.symbol;
        Self::push_with_capacity(&mut self.recent_candles, candle.clone(), self.max_history);
        let entry = self
            .candle_index
            .entry(symbol)
            .or_insert_with(|| VecDeque::with_capacity(self.max_history));
        Self::push_with_capacity(entry, candle, self.max_history);
    }

    /// Push a tick while respecting the configured history size.
    pub fn push_tick(&mut self, tick: Tick) {
        let symbol = tick.symbol;
        Self::push_with_capacity(&mut self.recent_ticks, tick.clone(), self.max_history);
        let entry = self
            .tick_index
            .entry(symbol)
            .or_insert_with(|| VecDeque::with_capacity(self.max_history));
        Self::push_with_capacity(entry, tick, self.max_history);
    }

    /// Push an order book snapshot while respecting the configured history size.
    pub fn push_order_book(&mut self, book: OrderBook) {
        let symbol = book.symbol;
        Self::push_with_capacity(&mut self.recent_order_books, book.clone(), self.max_history);
        let entry = self
            .order_book_index
            .entry(symbol)
            .or_insert_with(|| VecDeque::with_capacity(self.max_history));
        Self::push_with_capacity(entry, book, self.max_history);
    }

    /// Push an on-chain metric point while respecting the configured history size.
    pub fn push_metric(&mut self, metric: OnChainMetric) {
        let symbol = metric.symbol;
        let key = (symbol, metric.metric.clone());
        Self::push_with_capacity(&mut self.recent_metrics, metric.clone(), self.max_history);
        let entry = self
            .metric_index
            .entry(key)
            .or_insert_with(|| VecDeque::with_capacity(self.max_history));
        Self::push_with_capacity(entry, metric, self.max_history);
    }

    /// Replace the in-memory position snapshot.
    pub fn update_positions(&mut self, positions: Vec<Position>) {
        self.positions = positions;
        self.position_index.clear();
        for position in &self.positions {
            self.position_index
                .insert(position.symbol, position.clone());
        }
    }

    /// Access recently observed candles.
    #[must_use]
    pub fn candles(&self) -> &VecDeque<Candle> {
        &self.recent_candles
    }

    /// Access recent candles for a specific symbol.
    #[must_use]
    pub fn candles_for(&self, symbol: impl Into<Symbol>) -> Option<&VecDeque<Candle>> {
        let symbol = symbol.into();
        self.candle_index.get(&symbol)
    }

    /// Access recently observed ticks.
    #[must_use]
    pub fn ticks(&self) -> &VecDeque<Tick> {
        &self.recent_ticks
    }

    /// Access recent ticks for a specific symbol.
    #[must_use]
    pub fn ticks_for(&self, symbol: impl Into<Symbol>) -> Option<&VecDeque<Tick>> {
        let symbol = symbol.into();
        self.tick_index.get(&symbol)
    }

    /// Access recently observed order books.
    #[must_use]
    pub fn order_books(&self) -> &VecDeque<OrderBook> {
        &self.recent_order_books
    }

    /// Access order book history for a specific symbol.
    #[must_use]
    pub fn order_books_for(&self, symbol: impl Into<Symbol>) -> Option<&VecDeque<OrderBook>> {
        let symbol = symbol.into();
        self.order_book_index.get(&symbol)
    }

    /// Access recently observed on-chain metrics.
    #[must_use]
    pub fn metrics(&self) -> &VecDeque<OnChainMetric> {
        &self.recent_metrics
    }

    /// Access metric history for a specific `(symbol, metric)` pair.
    #[must_use]
    pub fn metrics_for(
        &self,
        symbol: impl Into<Symbol>,
        metric: &str,
    ) -> Option<&VecDeque<OnChainMetric>> {
        let symbol = symbol.into();
        self.metric_index.get(&(symbol, metric.to_string()))
    }

    /// Returns the latest metric value for a `(symbol, metric)` pair.
    #[must_use]
    pub fn latest_metric_value(
        &self,
        symbol: impl Into<Symbol>,
        metric: &str,
    ) -> Option<Decimal> {
        self.metrics_for(symbol, metric)
            .and_then(|values| values.back())
            .map(|m| m.value)
    }

    /// Access all tracked positions.
    #[must_use]
    pub fn positions(&self) -> &Vec<Position> {
        &self.positions
    }

    /// Find the position for a specific symbol, if any.
    #[must_use]
    pub fn position(&self, symbol: impl Into<Symbol>) -> Option<&Position> {
        let symbol = symbol.into();
        self.position_index.get(&symbol)
    }

    /// Returns the latest order book snapshot for the specified symbol.
    #[must_use]
    pub fn order_book(&self, symbol: impl Into<Symbol>) -> Option<&OrderBook> {
        let symbol = symbol.into();
        self.order_book_index
            .get(&symbol)
            .and_then(|books| books.back())
    }

    /// Attach a market registry so strategies can query instrument metadata.
    pub fn attach_market_registry(&mut self, registry: Arc<MarketRegistry>) {
        self.market_registry = Some(registry);
    }

    /// Normalize a target quantity to the coarsest lot size shared by two venues.
    #[must_use]
    pub fn normalize_pair_quantity(
        &self,
        first: Symbol,
        second: Symbol,
        quantity: Quantity,
    ) -> Option<Quantity> {
        self.market_registry
            .as_ref()
            .and_then(|registry| registry.normalize_pair_quantity(first, second, quantity))
    }
}

impl Default for StrategyContext {
    fn default() -> Self {
        Self::new(512)
    }
}

/// Strategy lifecycle hooks used by engines that drive market data and fills.
#[async_trait]
pub trait Strategy: Send + Sync + Any {
    /// Human-friendly identifier used in logs and telemetry.
    fn name(&self) -> &str;

    /// The primary symbol operated on by the strategy.
    fn symbol(&self) -> Symbol;

    /// Return the set of symbols that should be routed to this strategy (defaults to the primary).
    fn subscriptions(&self) -> Vec<Symbol> {
        vec![self.symbol()]
    }

    /// Called once before the strategy is registered, allowing it to parse parameters.
    fn configure(&mut self, params: toml::Value) -> StrategyResult<()>;

    /// Called whenever the data pipeline emits a new tick.
    async fn on_tick(&mut self, ctx: &StrategyContext, tick: &Tick) -> StrategyResult<()>;

    /// Called whenever a candle is produced or replayed.
    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()>;

    /// Called whenever one of the strategy's orders is filled.
    async fn on_fill(&mut self, ctx: &StrategyContext, fill: &Fill) -> StrategyResult<()>;

    /// Called whenever an order book snapshot is received. Default implementation is a no-op.
    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        _book: &OrderBook,
    ) -> StrategyResult<()> {
        Ok(())
    }

    /// Allows the strategy to emit one or more signals after processing events.
    fn drain_signals(&mut self) -> Vec<Signal>;

    /// Returns a JSON snapshot of the strategy's internal state for persistence.
    fn snapshot(&self) -> StrategyResult<serde_json::Value> {
        Ok(serde_json::Value::Null)
    }

    /// Restores the strategy's internal state from a JSON snapshot.
    fn restore(&mut self, _state: serde_json::Value) -> StrategyResult<()> {
        Ok(())
    }
}

// -------------------------------------------------------------------------------------------------
// Strategy registry
// -------------------------------------------------------------------------------------------------

static STRATEGY_REGISTRY: Lazy<StrategyRegistry> = Lazy::new(StrategyRegistry::new);

/// Returns a handle to the global registry.
pub fn strategy_registry() -> &'static StrategyRegistry {
    &STRATEGY_REGISTRY
}

/// Registers a strategy factory with the global registry.
pub fn register_strategy_factory(factory: Arc<dyn StrategyFactory>) {
    strategy_registry().register(factory);
}

/// Builds a strategy by name using the registered factories.
pub fn load_strategy(name: &str, params: Value) -> StrategyResult<Box<dyn Strategy>> {
    strategy_registry().build(name, params)
}

/// Returns the list of built-in strategy identifiers in sorted order.
pub fn builtin_strategy_names() -> Vec<&'static str> {
    strategy_registry().names()
}

/// Factory contract used to construct strategies from configuration.
pub trait StrategyFactory: Send + Sync {
    /// Canonical, user-facing identifier for the strategy (e.g. "SmaCross").
    fn canonical_name(&self) -> &'static str;

    /// Additional aliases that should resolve to the same strategy.
    fn aliases(&self) -> &'static [&'static str] {
        &[]
    }

    /// Builds and configures a strategy instance with the provided parameters.
    fn build(&self, params: Value) -> StrategyResult<Box<dyn Strategy>>;
}

#[derive(Default)]
struct RegistryInner {
    by_canonical: HashMap<&'static str, Arc<dyn StrategyFactory>>,
    by_alias: HashMap<String, Arc<dyn StrategyFactory>>,
}

/// Thread-safe registry used to manage available strategies.
pub struct StrategyRegistry {
    inner: RwLock<RegistryInner>,
}

impl StrategyRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(RegistryInner::default()),
        }
    }

    fn register(&self, factory: Arc<dyn StrategyFactory>) {
        let mut inner = self.inner.write().expect("registry poisoned");
        let canonical = factory.canonical_name();
        if inner
            .by_canonical
            .insert(canonical, factory.clone())
            .is_some()
        {
            tracing::warn!(
                strategy = canonical,
                "duplicate strategy registration detected; overriding previous factory"
            );
        }
        inner
            .by_alias
            .insert(normalize_name(canonical), factory.clone());
        for alias in factory.aliases() {
            self.insert_alias(&mut inner.by_alias, alias, factory.clone(), canonical);
        }
    }

    fn insert_alias(
        &self,
        aliases: &mut HashMap<String, Arc<dyn StrategyFactory>>,
        alias: &str,
        factory: Arc<dyn StrategyFactory>,
        canonical: &'static str,
    ) {
        let normalized = normalize_name(alias);
        if let Some(existing) = aliases.get(&normalized) {
            if !Arc::ptr_eq(existing, &factory) {
                tracing::warn!(
                    alias = alias,
                    strategy = canonical,
                    "alias already registered for another strategy; overriding"
                );
            }
        }
        aliases.insert(normalized, factory);
    }

    fn build(&self, name: &str, params: Value) -> StrategyResult<Box<dyn Strategy>> {
        let factory = self
            .get(name)
            .ok_or_else(|| StrategyError::InvalidConfig(format!("unknown strategy: {name}")))?;
        factory.build(params)
    }

    fn get(&self, name: &str) -> Option<Arc<dyn StrategyFactory>> {
        let inner = self.inner.read().expect("registry poisoned");
        inner.by_alias.get(&normalize_name(name)).cloned()
    }

    fn names(&self) -> Vec<&'static str> {
        let inner = self.inner.read().expect("registry poisoned");
        let mut names: Vec<&'static str> = inner.by_canonical.keys().copied().collect();
        names.sort_unstable();
        names
    }
}

impl Default for StrategyRegistry {
    fn default() -> Self {
        Self::new()
    }
}

fn normalize_name(name: &str) -> String {
    name.trim().to_ascii_lowercase()
}

// -------------------------------------------------------------------------------------------------
// Helpers
// -------------------------------------------------------------------------------------------------

fn collect_symbol_closes(ctx: &StrategyContext, symbol: Symbol, limit: usize) -> Vec<Decimal> {
    let Some(entries) = ctx.candles_for(symbol) else {
        return Vec::new();
    };
    let mut values: Vec<Decimal> = entries.iter().rev().take(limit).map(|c| c.close).collect();
    values.reverse();
    values
}

fn z_score(values: &[Decimal]) -> Option<Decimal> {
    if values.is_empty() {
        return None;
    }
    let len = Decimal::from_usize(values.len())?;
    let mean = values.iter().copied().sum::<Decimal>() / len;
    let variance = values
        .iter()
        .map(|value| {
            let diff = *value - mean;
            diff * diff
        })
        .sum::<Decimal>()
        / len;
    let std = variance.sqrt()?;
    if std.is_zero() {
        return None;
    }
    let last = *values.last()?;
    Some((last - mean) / std)
}

// -------------------------------------------------------------------------------------------------
// Baseline Strategies
// -------------------------------------------------------------------------------------------------

/// Double moving-average crossover strategy.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct SmaCrossConfig {
    pub symbol: Symbol,
    pub fast_period: usize,
    pub slow_period: usize,
    pub min_samples: usize,
    pub vwap_duration_secs: Option<i64>,
    pub vwap_participation: Option<Decimal>,
}

impl Default for SmaCrossConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            fast_period: 5,
            slow_period: 20,
            min_samples: 25,
            vwap_duration_secs: None,
            vwap_participation: None,
        }
    }
}

impl TryFrom<toml::Value> for SmaCrossConfig {
    type Error = StrategyError;

    fn try_from(value: toml::Value) -> Result<Self, Self::Error> {
        value.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse SmaCross config: {err}"))
        })
    }
}

/// Very small reference implementation that can be expanded later.
pub struct SmaCross {
    cfg: SmaCrossConfig,
    signals: Vec<Signal>,
    fast_ma: Sma,
    slow_ma: Sma,
    fast_prev: Option<Decimal>,
    fast_last: Option<Decimal>,
    slow_prev: Option<Decimal>,
    slow_last: Option<Decimal>,
    samples: usize,
}

impl Default for SmaCross {
    fn default() -> Self {
        Self::new(SmaCrossConfig::default())
    }
}

impl SmaCross {
    /// Instantiate the strategy with the provided configuration.
    pub fn new(cfg: SmaCrossConfig) -> Self {
        let fast_ma = Sma::new(cfg.fast_period).expect("fast period must be positive");
        let slow_ma = Sma::new(cfg.slow_period).expect("slow period must be positive");
        Self {
            cfg,
            signals: Vec::new(),
            fast_ma,
            slow_ma,
            fast_prev: None,
            fast_last: None,
            slow_prev: None,
            slow_last: None,
            samples: 0,
        }
    }

    fn rebuild_indicators(&mut self) -> StrategyResult<()> {
        self.fast_ma = Sma::new(self.cfg.fast_period)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.slow_ma = Sma::new(self.cfg.slow_period)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.fast_prev = None;
        self.fast_last = None;
        self.slow_prev = None;
        self.slow_last = None;
        self.samples = 0;
        Ok(())
    }

    fn maybe_emit_signal(&mut self, candle: &Candle) -> StrategyResult<()> {
        if let Some(value) = self.fast_ma.next(candle.close) {
            self.fast_prev = self.fast_last.replace(value);
        }
        if let Some(value) = self.slow_ma.next(candle.close) {
            self.slow_prev = self.slow_last.replace(value);
        }
        self.samples += 1;
        if self.samples < self.cfg.min_samples {
            return Ok(());
        }
        if let (Some(fast_prev), Some(fast_curr), Some(slow_prev), Some(slow_curr)) = (
            self.fast_prev,
            self.fast_last,
            self.slow_prev,
            self.slow_last,
        ) {
            if fast_prev <= slow_prev && fast_curr > slow_curr {
                let mut signal = Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.75);
                let stop_loss_factor = Decimal::new(98, 2); // 0.98
                signal.stop_loss = Some(candle.low * stop_loss_factor);
                if let Some(duration_secs) = self.cfg.vwap_duration_secs.filter(|v| *v > 0) {
                    let duration = Duration::seconds(duration_secs);
                    let participation = self
                        .cfg
                        .vwap_participation
                        .map(|value| value.max(Decimal::ZERO).min(Decimal::ONE));
                    signal.execution_hint = Some(ExecutionHint::Vwap {
                        duration,
                        participation_rate: participation,
                    });
                }
                self.signals.push(signal);
            } else if fast_prev >= slow_prev && fast_curr < slow_curr {
                self.signals
                    .push(Signal::new(self.cfg.symbol, SignalKind::ExitLong, 0.75));
            }
        }

        Ok(())
    }
}

#[async_trait]
impl Strategy for SmaCross {
    fn name(&self) -> &str {
        "sma-cross"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg = SmaCrossConfig::try_from(params)?;
        if cfg.fast_period == 0 || cfg.slow_period == 0 {
            return Err(StrategyError::InvalidConfig(
                "period values must be greater than zero".into(),
            ));
        }
        self.cfg = cfg;
        self.rebuild_indicators()
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        self.maybe_emit_signal(candle)
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(SmaCross, "SmaCross");

/// Relative Strength Index mean-reversion strategy.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct RsiReversionConfig {
    pub symbol: Symbol,
    pub period: usize,
    pub oversold: Decimal,
    pub overbought: Decimal,
    pub lookback: usize,
}

impl Default for RsiReversionConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            period: 14,
            oversold: Decimal::from(30),
            overbought: Decimal::from(70),
            lookback: 200,
        }
    }
}

pub struct RsiReversion {
    cfg: RsiReversionConfig,
    signals: Vec<Signal>,
    rsi: Rsi,
    oversold_level: Decimal,
    overbought_level: Decimal,
    samples: usize,
}

impl Default for RsiReversion {
    fn default() -> Self {
        Self::new(RsiReversionConfig::default())
    }
}

impl RsiReversion {
    /// Instantiate the strategy with the provided configuration.
    pub fn new(cfg: RsiReversionConfig) -> Self {
        let rsi = Rsi::new(cfg.period).expect("period must be positive");
        let oversold_level = cfg.oversold;
        let overbought_level = cfg.overbought;
        Self {
            cfg,
            signals: Vec::new(),
            rsi,
            oversold_level,
            overbought_level,
            samples: 0,
        }
    }

    fn rebuild_indicator(&mut self) -> StrategyResult<()> {
        self.rsi = Rsi::new(self.cfg.period)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.oversold_level = self.cfg.oversold;
        self.overbought_level = self.cfg.overbought;
        self.samples = 0;
        Ok(())
    }

    fn maybe_emit_signal(&mut self, candle: &Candle) -> StrategyResult<()> {
        let value = self.rsi.next(candle.close);
        self.samples += 1;
        if self.samples < self.cfg.lookback {
            return Ok(());
        }
        if let Some(rsi_value) = value {
            if rsi_value <= self.oversold_level {
                self.signals
                    .push(Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.8));
            } else if rsi_value >= self.overbought_level {
                self.signals
                    .push(Signal::new(self.cfg.symbol, SignalKind::ExitLong, 0.8));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Strategy for RsiReversion {
    fn name(&self) -> &str {
        "rsi-reversion"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: RsiReversionConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse RsiReversion config: {err}"))
        })?;
        if cfg.period == 0 {
            return Err(StrategyError::InvalidConfig(
                "period must be greater than zero".into(),
            ));
        }
        self.cfg = cfg;
        self.rebuild_indicator()
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        self.maybe_emit_signal(candle)
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(RsiReversion, "RsiReversion");

/// Bollinger band breakout strategy.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct BollingerBreakoutConfig {
    pub symbol: Symbol,
    pub period: usize,
    pub std_multiplier: Decimal,
    pub lookback: usize,
}

impl Default for BollingerBreakoutConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            period: 20,
            std_multiplier: Decimal::from(2),
            lookback: 200,
        }
    }
}

pub struct BollingerBreakout {
    cfg: BollingerBreakoutConfig,
    signals: Vec<Signal>,
    bands: BollingerBands,
    std_multiplier: Decimal,
    neutral_band: Decimal,
    samples: usize,
}

impl Default for BollingerBreakout {
    fn default() -> Self {
        Self::new(BollingerBreakoutConfig::default())
    }
}

impl BollingerBreakout {
    /// Instantiate the strategy with the provided configuration.
    pub fn new(cfg: BollingerBreakoutConfig) -> Self {
        let std_multiplier = cfg.std_multiplier;
        let neutral_band = std_multiplier * Decimal::new(25, 2); // 0.25
        let bands = BollingerBands::new(cfg.period, std_multiplier)
            .expect("period and multiplier must be valid");
        Self {
            cfg,
            signals: Vec::new(),
            bands,
            std_multiplier,
            neutral_band,
            samples: 0,
        }
    }

    fn rebuild_indicator(&mut self) -> StrategyResult<()> {
        self.std_multiplier = self.cfg.std_multiplier;
        self.neutral_band = self.std_multiplier * Decimal::new(25, 2);
        self.bands = BollingerBands::new(self.cfg.period, self.std_multiplier)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.samples = 0;
        Ok(())
    }

    fn maybe_emit_signal(&mut self, candle: &Candle) -> StrategyResult<()> {
        let bands = match self.bands.next(candle.close) {
            Some(value) => value,
            None => {
                self.samples += 1;
                return Ok(());
            }
        };
        self.samples += 1;
        if self.samples < self.cfg.lookback {
            return Ok(());
        }
        let price = candle.close;
        if price > bands.upper {
            self.signals
                .push(Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.7));
        } else if price < bands.lower {
            self.signals
                .push(Signal::new(self.cfg.symbol, SignalKind::EnterShort, 0.7));
        } else if (price - bands.middle).abs() <= self.neutral_band {
            self.signals
                .push(Signal::new(self.cfg.symbol, SignalKind::Flatten, 0.6));
        }
        Ok(())
    }
}

#[async_trait]
impl Strategy for BollingerBreakout {
    fn name(&self) -> &str {
        "bollinger-breakout"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: BollingerBreakoutConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse BollingerBreakout config: {err}"))
        })?;
        if cfg.period == 0 {
            return Err(StrategyError::InvalidConfig(
                "period must be greater than zero".into(),
            ));
        }
        self.cfg = cfg;
        self.rebuild_indicator()
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        self.maybe_emit_signal(candle)
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(BollingerBreakout, "BollingerBreakout");

/// Simple buy-and-hold baseline (enters long once and never exits).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct AlwaysLongConfig {
    pub symbol: Symbol,
    pub min_samples: usize,
}

impl Default for AlwaysLongConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            min_samples: 1,
        }
    }
}

pub struct AlwaysLong {
    cfg: AlwaysLongConfig,
    signals: Vec<Signal>,
    entered: bool,
    samples: usize,
}

impl Default for AlwaysLong {
    fn default() -> Self {
        Self {
            cfg: AlwaysLongConfig::default(),
            signals: Vec::new(),
            entered: false,
            samples: 0,
        }
    }
}

#[async_trait]
impl Strategy for AlwaysLong {
    fn name(&self) -> &str {
        "always-long"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: AlwaysLongConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse AlwaysLong config: {err}"))
        })?;
        self.cfg = cfg;
        self.signals.clear();
        self.entered = false;
        self.samples = 0;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        self.samples += 1;
        if self.samples < self.cfg.min_samples {
            return Ok(());
        }
        if self.entered || ctx.position(self.cfg.symbol).and_then(|pos| pos.side).is_some() {
            return Ok(());
        }
        self.signals
            .push(Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.5));
        self.entered = true;
        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        _book: &OrderBook,
    ) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(AlwaysLong, "AlwaysLong");

/// Deterministic random baseline strategy (coin-flip entry/exit).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CoinFlipConfig {
    pub symbol: Symbol,
    pub min_samples: usize,
    pub decision_interval: usize,
    pub exit_prob: f64,
    pub seed: u64,
}

impl Default for CoinFlipConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            min_samples: 64,
            decision_interval: 10,
            exit_prob: 0.25,
            seed: 1,
        }
    }
}

pub struct CoinFlip {
    cfg: CoinFlipConfig,
    signals: Vec<Signal>,
    samples: usize,
    rng_state: u64,
    synthetic_side: Option<tesser_core::Side>,
}

impl Default for CoinFlip {
    fn default() -> Self {
        let cfg = CoinFlipConfig::default();
        Self {
            rng_state: cfg.seed,
            cfg,
            signals: Vec::new(),
            samples: 0,
            synthetic_side: None,
        }
    }
}

impl CoinFlip {
    fn rebuild(&mut self) {
        self.signals.clear();
        self.samples = 0;
        self.rng_state = self.cfg.seed;
        self.synthetic_side = None;
    }

    fn next_u64(&mut self) -> u64 {
        // PCG-style LCG (deterministic, no extra deps)
        self.rng_state = self
            .rng_state
            .wrapping_mul(6364136223846793005_u64)
            .wrapping_add(1);
        self.rng_state
    }

    fn next_f64(&mut self) -> f64 {
        // Take top 53 bits to form a f64 in [0, 1)
        let value = self.next_u64() >> 11;
        (value as f64) / ((1_u64 << 53) as f64)
    }

    fn current_side(&self, ctx: &StrategyContext) -> Option<tesser_core::Side> {
        ctx.position(self.cfg.symbol)
            .and_then(|position| position.side)
            .or(self.synthetic_side)
    }
}

#[async_trait]
impl Strategy for CoinFlip {
    fn name(&self) -> &str {
        "coin-flip"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: CoinFlipConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse CoinFlip config: {err}"))
        })?;
        if cfg.decision_interval == 0 {
            return Err(StrategyError::InvalidConfig(
                "decision_interval must be greater than zero".into(),
            ));
        }
        if !(0.0..=1.0).contains(&cfg.exit_prob) {
            return Err(StrategyError::InvalidConfig(
                "exit_prob must be within [0, 1]".into(),
            ));
        }
        self.cfg = cfg;
        self.rebuild();
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        self.samples += 1;
        if self.samples < self.cfg.min_samples {
            return Ok(());
        }
        if self.samples % self.cfg.decision_interval != 0 {
            return Ok(());
        }

        let u = self.next_f64();
        match self.current_side(ctx) {
            None => {
                if u < 0.5 {
                    self.signals.push(Signal::new(
                        self.cfg.symbol,
                        SignalKind::EnterLong,
                        0.5,
                    ));
                    self.synthetic_side = Some(tesser_core::Side::Buy);
                } else {
                    self.signals.push(Signal::new(
                        self.cfg.symbol,
                        SignalKind::EnterShort,
                        0.5,
                    ));
                    self.synthetic_side = Some(tesser_core::Side::Sell);
                }
            }
            Some(tesser_core::Side::Buy) => {
                if u < self.cfg.exit_prob {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitLong, 0.5));
                    self.synthetic_side = None;
                }
            }
            Some(tesser_core::Side::Sell) => {
                if u < self.cfg.exit_prob {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitShort, 0.5));
                    self.synthetic_side = None;
                }
            }
        }

        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        _book: &OrderBook,
    ) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(CoinFlip, "CoinFlip", aliases = ["Random", "Coinflip"]);

/// Volume-confirmed momentum strategy based on the `PriceVolumeImpulse` factor.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct PriceVolumeImpulseTrendConfig {
    pub symbol: Symbol,
    pub return_period: usize,
    pub volume_period: usize,
    pub min_samples: usize,
    pub volume_z_threshold: Decimal,
    pub return_z_entry: Decimal,
    pub return_z_exit: Decimal,
    pub atr_period: Option<usize>,
    pub stop_loss_atr_multiplier: Option<Decimal>,
}

impl Default for PriceVolumeImpulseTrendConfig {
    fn default() -> Self {
        Self {
            symbol: "SOLUSDT".into(),
            return_period: 48,
            volume_period: 48,
            min_samples: 64,
            volume_z_threshold: Decimal::ONE,
            return_z_entry: Decimal::ONE,
            return_z_exit: Decimal::new(25, 2), // 0.25
            atr_period: Some(14),
            stop_loss_atr_multiplier: Some(Decimal::from(2)),
        }
    }
}

pub struct PriceVolumeImpulseTrend {
    cfg: PriceVolumeImpulseTrendConfig,
    signals: Vec<Signal>,
    factor: PriceVolumeImpulse,
    atr: Option<Atr>,
    last_atr: Option<Decimal>,
    synthetic_side: Option<tesser_core::Side>,
    samples: usize,
}

impl Default for PriceVolumeImpulseTrend {
    fn default() -> Self {
        Self::new(PriceVolumeImpulseTrendConfig::default())
    }
}

impl PriceVolumeImpulseTrend {
    pub fn new(cfg: PriceVolumeImpulseTrendConfig) -> Self {
        let factor = PriceVolumeImpulse::new(cfg.return_period, cfg.volume_period)
            .expect("valid factor windows");
        let atr = cfg
            .atr_period
            .filter(|period| *period > 0)
            .map(|period| Atr::new(period).expect("valid ATR period"));
        Self {
            cfg,
            signals: Vec::new(),
            factor,
            atr,
            last_atr: None,
            synthetic_side: None,
            samples: 0,
        }
    }

    fn rebuild_indicators(&mut self) -> StrategyResult<()> {
        if self.cfg.return_period == 0 {
            return Err(StrategyError::InvalidConfig(
                "return_period must be greater than zero".into(),
            ));
        }
        if self.cfg.volume_period == 0 {
            return Err(StrategyError::InvalidConfig(
                "volume_period must be greater than zero".into(),
            ));
        }
        self.factor = PriceVolumeImpulse::new(self.cfg.return_period, self.cfg.volume_period)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.atr = self
            .cfg
            .atr_period
            .filter(|period| *period > 0)
            .map(|period| {
                Atr::new(period).map_err(|err| StrategyError::InvalidConfig(err.to_string()))
            })
            .transpose()?;
        self.last_atr = None;
        self.synthetic_side = None;
        self.samples = 0;
        Ok(())
    }

    fn current_side(&self, ctx: &StrategyContext) -> Option<tesser_core::Side> {
        ctx.position(self.cfg.symbol)
            .and_then(|position| position.side)
            .or(self.synthetic_side)
    }

    fn maybe_stop_loss(&self, candle: &Candle, direction: SignalKind) -> Option<Decimal> {
        let atr = self.last_atr?;
        let mult = self.stop_loss_multiplier()?;
        let offset = atr * mult;
        match direction {
            SignalKind::EnterLong => Some((candle.close - offset).max(Decimal::ZERO)),
            SignalKind::EnterShort => Some(candle.close + offset),
            _ => None,
        }
    }

    fn stop_loss_multiplier(&self) -> Option<Decimal> {
        self.cfg
            .stop_loss_atr_multiplier
            .map(|value| value.max(Decimal::ZERO))
            .filter(|value| !value.is_zero())
    }
}

#[async_trait]
impl Strategy for PriceVolumeImpulseTrend {
    fn name(&self) -> &str {
        "price-volume-impulse-trend"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: PriceVolumeImpulseTrendConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!(
                "failed to parse PriceVolumeImpulseTrend config: {err}"
            ))
        })?;
        self.cfg = cfg;
        self.rebuild_indicators()
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }

        if let Some(atr) = self.atr.as_mut().and_then(|atr| atr.next(candle.clone())) {
            self.last_atr = Some(atr.max(Decimal::ZERO));
        }

        self.samples += 1;
        if self.samples < self.cfg.min_samples {
            let _ = self.factor.next(candle.clone());
            return Ok(());
        }

        let Some(factor) = self.factor.next(candle.clone()) else {
            return Ok(());
        };

        let side = self.current_side(ctx);
        let vol_ok = factor.z_volume >= self.cfg.volume_z_threshold;

        if !vol_ok {
            match side {
                Some(tesser_core::Side::Buy) => {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitLong, 0.55));
                    self.synthetic_side = None;
                }
                Some(tesser_core::Side::Sell) => {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitShort, 0.55));
                    self.synthetic_side = None;
                }
                None => {}
            }
            return Ok(());
        }

        match side {
            None => {
                if factor.z_return >= self.cfg.return_z_entry {
                    let mut signal = Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.75);
                    signal.stop_loss = self.maybe_stop_loss(candle, SignalKind::EnterLong);
                    self.signals.push(signal);
                    self.synthetic_side = Some(tesser_core::Side::Buy);
                } else if factor.z_return <= -self.cfg.return_z_entry {
                    let mut signal = Signal::new(self.cfg.symbol, SignalKind::EnterShort, 0.75);
                    signal.stop_loss = self.maybe_stop_loss(candle, SignalKind::EnterShort);
                    self.signals.push(signal);
                    self.synthetic_side = Some(tesser_core::Side::Sell);
                }
            }
            Some(tesser_core::Side::Buy) => {
                if factor.z_return <= -self.cfg.return_z_exit {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitLong, 0.65));
                    self.synthetic_side = None;
                }
            }
            Some(tesser_core::Side::Sell) => {
                if factor.z_return >= self.cfg.return_z_exit {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitShort, 0.65));
                    self.synthetic_side = None;
                }
            }
        }

        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        _book: &OrderBook,
    ) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(
    PriceVolumeImpulseTrend,
    "PriceVolumeImpulseTrend",
    aliases = ["PVI"]
);

/// Trend-following strategy gated by a rolling Z-score of an on-chain metric (e.g. priority fees).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct MetricTrendFilterConfig {
    pub symbol: Symbol,
    /// Metric identifier (e.g. "sol.priority_fees", "sol.rev_total").
    pub metric: String,
    /// Rolling window size (in metric observations) for Z-score.
    pub metric_period: usize,
    /// Minimum absolute metric Z-score to allow entries.
    pub metric_z_entry: Decimal,
    /// Metric Z-score threshold to force exits when crossed against the position.
    pub metric_z_exit: Decimal,
    pub fast_ma: usize,
    pub slow_ma: usize,
    pub allow_short: bool,
}

impl Default for MetricTrendFilterConfig {
    fn default() -> Self {
        Self {
            symbol: "SOLUSDT".into(),
            metric: "sol.priority_fees".to_string(),
            metric_period: 30,
            metric_z_entry: Decimal::new(15, 1), // 1.5
            metric_z_exit: Decimal::new(5, 1),   // 0.5
            fast_ma: 20,
            slow_ma: 50,
            allow_short: false,
        }
    }
}

pub struct MetricTrendFilter {
    cfg: MetricTrendFilterConfig,
    fast: Sma<Candle>,
    slow: Sma<Candle>,
    metric_z: RollingZScore<Decimal>,
    last_metric_ts: Option<NanoTime>,
    current_metric_z: Option<Decimal>,
    signals: Vec<Signal>,
}

impl Default for MetricTrendFilter {
    fn default() -> Self {
        let cfg = MetricTrendFilterConfig::default();
        Self::new(cfg)
    }
}

impl MetricTrendFilter {
    pub fn new(cfg: MetricTrendFilterConfig) -> Self {
        let fast = Sma::new(cfg.fast_ma.max(1)).unwrap_or_else(|_| Sma::new(1).expect("SMA(1)"));
        let slow = Sma::new(cfg.slow_ma.max(1)).unwrap_or_else(|_| Sma::new(1).expect("SMA(1)"));
        let metric_z = RollingZScore::new(cfg.metric_period.max(1))
            .unwrap_or_else(|_| RollingZScore::new(1).expect("RollingZScore(1)"));
        Self {
            cfg,
            fast,
            slow,
            metric_z,
            last_metric_ts: None,
            current_metric_z: None,
            signals: Vec::new(),
        }
    }

    fn rebuild_indicators(&mut self) -> StrategyResult<()> {
        self.fast = Sma::new(self.cfg.fast_ma).map_err(|err| {
            StrategyError::InvalidConfig(format!("failed to build fast SMA: {err}"))
        })?;
        self.slow = Sma::new(self.cfg.slow_ma).map_err(|err| {
            StrategyError::InvalidConfig(format!("failed to build slow SMA: {err}"))
        })?;
        self.metric_z = RollingZScore::new(self.cfg.metric_period).map_err(|err| {
            StrategyError::InvalidConfig(format!("failed to build RollingZScore: {err}"))
        })?;
        Ok(())
    }

    fn current_side(&self, ctx: &StrategyContext) -> Option<tesser_core::Side> {
        ctx.position(self.cfg.symbol).and_then(|pos| pos.side)
    }
}

#[async_trait]
impl Strategy for MetricTrendFilter {
    fn name(&self) -> &str {
        "metric-trend-filter"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: MetricTrendFilterConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse MetricTrendFilter config: {err}"))
        })?;
        if cfg.metric.trim().is_empty() {
            return Err(StrategyError::InvalidConfig(
                "metric must be a non-empty string".into(),
            ));
        }
        if cfg.metric_period == 0 {
            return Err(StrategyError::InvalidConfig(
                "metric_period must be greater than zero".into(),
            ));
        }
        if cfg.fast_ma == 0 || cfg.slow_ma == 0 {
            return Err(StrategyError::InvalidConfig(
                "fast_ma and slow_ma must be greater than zero".into(),
            ));
        }
        self.cfg = cfg;
        self.signals.clear();
        self.last_metric_ts = None;
        self.current_metric_z = None;
        self.rebuild_indicators()?;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }

        let fast = self.fast.next(candle.clone());
        let slow = self.slow.next(candle.clone());

        if let Some(history) = ctx.metrics_for(self.cfg.symbol, &self.cfg.metric) {
            if let Some(latest) = history.back() {
                if self
                    .last_metric_ts
                    .as_ref()
                    .is_none_or(|prev| *prev != latest.timestamp)
                {
                    self.last_metric_ts = Some(latest.timestamp);
                    self.current_metric_z = self.metric_z.next(latest.value);
                }
            }
        }

        let Some((fast, slow, metric_z)) = fast.zip(slow).zip(self.current_metric_z).map(
            |((fast, slow), metric_z)| (fast, slow, metric_z),
        ) else {
            return Ok(());
        };

        let side = self.current_side(ctx);
        match side {
            None => {
                if metric_z >= self.cfg.metric_z_entry && fast > slow {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.75));
                } else if self.cfg.allow_short
                    && metric_z <= -self.cfg.metric_z_entry
                    && fast < slow
                {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::EnterShort, 0.75));
                }
            }
            Some(tesser_core::Side::Buy) => {
                if fast < slow || metric_z <= -self.cfg.metric_z_exit {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitLong, 0.65));
                }
            }
            Some(tesser_core::Side::Sell) => {
                if fast > slow || metric_z >= self.cfg.metric_z_exit {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::ExitShort, 0.65));
                }
            }
        }

        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(MetricTrendFilter, "MetricTrendFilter", aliases = ["MetricFilter"]);

// -------------------------------------------------------------------------------------------------
// Modern Strategies
// -------------------------------------------------------------------------------------------------

/// Simple linear model used by the ML classifier placeholder.
#[derive(Debug, Deserialize)]
struct LinearModelArtifact {
    bias: f64,
    weights: Vec<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct MlClassifierConfig {
    pub symbol: Symbol,
    pub model_path: String,
    pub lookback: usize,
    pub threshold_long: f64,
    pub threshold_short: f64,
}

impl Default for MlClassifierConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            model_path: "./model.toml".to_string(),
            lookback: 20,
            threshold_long: 0.25,
            threshold_short: -0.25,
        }
    }
}

#[derive(Default)]
pub struct MlClassifier {
    cfg: MlClassifierConfig,
    model: Option<LinearModelArtifact>,
    signals: Vec<Signal>,
}

impl MlClassifier {
    fn score(&self, ctx: &StrategyContext) -> Option<f64> {
        let model = self.model.as_ref()?;
        let raw_closes = collect_symbol_closes(ctx, self.cfg.symbol, self.cfg.lookback + 1);
        if raw_closes.len() < self.cfg.lookback + 1 {
            return None;
        }
        let mut closes = Vec::with_capacity(raw_closes.len());
        for value in raw_closes {
            closes.push(value.to_f64()?);
        }
        let mut features = Vec::with_capacity(self.cfg.lookback);
        for window in closes.windows(2) {
            let prev = window[0];
            let curr = window[1];
            features.push(if prev.abs() < f64::EPSILON {
                0.0
            } else {
                (curr - prev) / prev
            });
        }
        let score = model
            .weights
            .iter()
            .zip(features.iter())
            .map(|(w, f)| w * f)
            .sum::<f64>()
            + model.bias;
        Some(score)
    }
}

#[async_trait]
impl Strategy for MlClassifier {
    fn name(&self) -> &str {
        "ml-classifier"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: MlClassifierConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse MlClassifier config: {err}"))
        })?;
        let contents = fs::read_to_string(&cfg.model_path).map_err(|err| {
            StrategyError::InvalidConfig(format!(
                "failed to read model at {}: {err}",
                cfg.model_path
            ))
        })?;
        let artifact: LinearModelArtifact = toml::from_str(&contents).map_err(|err| {
            StrategyError::InvalidConfig(format!(
                "failed to deserialize model artifact {}: {err}",
                cfg.model_path
            ))
        })?;
        if artifact.weights.is_empty() {
            return Err(StrategyError::InvalidConfig(
                "model artifact must contain at least one weight".into(),
            ));
        }
        self.model = Some(artifact);
        self.cfg = cfg;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        if let Some(score) = self.score(ctx) {
            if score >= self.cfg.threshold_long {
                self.signals
                    .push(Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.85));
            } else if score <= self.cfg.threshold_short {
                self.signals
                    .push(Signal::new(self.cfg.symbol, SignalKind::EnterShort, 0.85));
            }
        }
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(MlClassifier, "MlClassifier");

// -------------------------------------------------------------------------------------------------
// Cortex-powered ML strategy
// -------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct LstmCortexConfig {
    pub symbol: Symbol,
    pub model_path: String,
    pub input_name: String,
    pub window: usize,
    pub feature_dim: usize,
    pub device: CortexDevice,
}

impl Default for LstmCortexConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            model_path: "research/models/lstm_v1.onnx".to_string(),
            input_name: "input".to_string(),
            window: 10,
            feature_dim: 5,
            device: CortexDevice::default(),
        }
    }
}

impl LstmCortexConfig {
    fn to_cortex_config(&self) -> CortexConfig {
        CortexConfig {
            model_path: PathBuf::from(&self.model_path),
            device: self.device.clone(),
            input_shape: vec![1, self.window, self.feature_dim],
            input_name: self.input_name.clone(),
        }
    }
}

pub struct LstmCortex {
    cfg: LstmCortexConfig,
    engine: Option<CortexEngine>,
    features: FeatureBuffer,
    signals: Vec<Signal>,
}

impl Default for LstmCortex {
    fn default() -> Self {
        Self::new(LstmCortexConfig::default())
    }
}

impl LstmCortex {
    pub fn new(cfg: LstmCortexConfig) -> Self {
        Self {
            features: FeatureBuffer::new(cfg.window, cfg.feature_dim),
            cfg,
            engine: None,
            signals: Vec::new(),
        }
    }

    fn ensure_engine(&mut self) -> StrategyResult<()> {
        if self.engine.is_none() {
            let cortex_cfg = self.cfg.to_cortex_config();
            let engine = CortexEngine::new(cortex_cfg).map_err(|err| {
                StrategyError::InvalidConfig(format!("failed to initialize cortex engine: {err}"))
            })?;
            self.engine = Some(engine);
        }
        Ok(())
    }

    fn push_features(&mut self, features: &[f32]) -> StrategyResult<()> {
        self.features
            .push(features)
            .map_err(|err| StrategyError::Internal(err.to_string()))
    }

    fn extract_features(&self, candle: &Candle) -> Vec<f32> {
        let mut feats = vec![0.0; self.cfg.feature_dim];
        if self.cfg.feature_dim >= 5 {
            feats[0] = candle.open.to_f32().unwrap_or_default();
            feats[1] = candle.high.to_f32().unwrap_or_default();
            feats[2] = candle.low.to_f32().unwrap_or_default();
            feats[3] = candle.close.to_f32().unwrap_or_default();
            feats[4] = candle.volume.to_f32().unwrap_or_default();
        }
        feats
    }
}

#[async_trait]
impl Strategy for LstmCortex {
    fn name(&self) -> &str {
        "lstm-cortex"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: LstmCortexConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse LstmCortex config: {err}"))
        })?;
        if cfg.window == 0 || cfg.feature_dim < 5 {
            return Err(StrategyError::InvalidConfig(
                "window must be positive and feature_dim >= 5".into(),
            ));
        }
        self.features = FeatureBuffer::new(cfg.window, cfg.feature_dim);
        self.engine = None;
        self.cfg = cfg;
        self.ensure_engine()
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol != self.cfg.symbol {
            return Ok(());
        }
        self.ensure_engine()?;
        let features = self.extract_features(candle);
        self.push_features(&features)?;
        if let Some(engine) = &mut self.engine {
            match engine.predict(&self.features) {
                Ok(Some(probs)) => {
                    if let Some((idx, probability)) = probs
                        .iter()
                        .enumerate()
                        .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
                    {
                        if *probability >= 0.6 {
                            match idx {
                                0 => self.signals.push(Signal::new(
                                    self.cfg.symbol,
                                    SignalKind::EnterLong,
                                    f64::from(*probability),
                                )),
                                1 => self.signals.push(Signal::new(
                                    self.cfg.symbol,
                                    SignalKind::EnterShort,
                                    f64::from(*probability),
                                )),
                                _ => {}
                            }
                        }
                    }
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::error!("lstm cortex inference error: {err}");
                }
            }
        }
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(LstmCortex, "LstmCortex");

/// Statistical arbitrage pairs-trading strategy.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct PairsTradingConfig {
    pub symbols: [Symbol; 2],
    pub lookback: usize,
    pub entry_z: Decimal,
    pub exit_z: Decimal,
    pub clip_size: Decimal,
    pub default_exit_strategy: Option<ExitStrategy>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum PairTradeDirection {
    ShortFirst,
    LongFirst,
}

impl PairTradeDirection {
    fn entry_kinds(self) -> (SignalKind, SignalKind) {
        match self {
            Self::ShortFirst => (SignalKind::EnterShort, SignalKind::EnterLong),
            Self::LongFirst => (SignalKind::EnterLong, SignalKind::EnterShort),
        }
    }

    fn exit_kinds(self) -> (SignalKind, SignalKind) {
        match self {
            Self::ShortFirst => (SignalKind::ExitShort, SignalKind::ExitLong),
            Self::LongFirst => (SignalKind::ExitLong, SignalKind::ExitShort),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ManagedPairTrade {
    id: Uuid,
    direction: PairTradeDirection,
    entry_timestamp: DateTime<Utc>,
    entry_candle_index: u64,
    entry_z_score: Decimal,
    exit_strategy: ExitStrategy,
    clip: Option<Decimal>,
    symbols: [Symbol; 2],
}

impl ManagedPairTrade {
    fn snapshot(&self, candles_held: u64) -> PairTradeSnapshot {
        PairTradeSnapshot {
            trade_id: self.id,
            direction: self.direction,
            entry_timestamp: self.entry_timestamp,
            entry_z_score: self.entry_z_score,
            exit_strategy: self.exit_strategy.clone(),
            candles_held,
            symbols: self.symbols,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PairsTradingState {
    trades: Vec<ManagedPairTrade>,
    candle_counter: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PairTradeSnapshot {
    pub trade_id: Uuid,
    pub direction: PairTradeDirection,
    pub entry_timestamp: DateTime<Utc>,
    pub entry_z_score: Decimal,
    pub exit_strategy: ExitStrategy,
    pub candles_held: u64,
    pub symbols: [Symbol; 2],
}

impl Default for PairsTradingConfig {
    fn default() -> Self {
        Self {
            symbols: ["binance_perp:BTCUSDT".into(), "binance_perp:ETHUSDT".into()],
            lookback: 200,
            entry_z: Decimal::from(2),
            exit_z: Decimal::new(5, 1),
            clip_size: Decimal::ZERO,
            default_exit_strategy: None,
        }
    }
}

pub struct PairsTradingArbitrage {
    cfg: PairsTradingConfig,
    signals: Vec<Signal>,
    entry_z_level: Decimal,
    default_exit_strategy: ExitStrategy,
    active_trades: HashMap<Uuid, ManagedPairTrade>,
    candle_counter: u64,
}

impl Default for PairsTradingArbitrage {
    fn default() -> Self {
        Self::from_config(PairsTradingConfig::default())
            .expect("default pairs trading config should be valid")
    }
}

impl PairsTradingArbitrage {
    fn from_config(cfg: PairsTradingConfig) -> StrategyResult<Self> {
        Self::validate_symbols(&cfg)?;
        let mut strategy = Self {
            cfg,
            signals: Vec::new(),
            entry_z_level: Decimal::ZERO,
            default_exit_strategy: ExitStrategy::StandardZScore {
                exit_z: Decimal::new(5, 1),
            },
            active_trades: HashMap::new(),
            candle_counter: 0,
        };
        strategy.rebuild_thresholds()?;
        Ok(strategy)
    }

    fn validate_symbols(cfg: &PairsTradingConfig) -> StrategyResult<()> {
        if cfg.symbols[0] == cfg.symbols[1] {
            return Err(StrategyError::InvalidConfig(
                "`symbols` entries must be distinct".into(),
            ));
        }
        for symbol in cfg.symbols {
            if !symbol.exchange.is_specified() {
                return Err(StrategyError::InvalidConfig(
                    "symbols must include an exchange prefix (e.g., binance_perp:BTCUSDT)".into(),
                ));
            }
        }
        Ok(())
    }

    fn rebuild_thresholds(&mut self) -> StrategyResult<()> {
        self.entry_z_level = self.cfg.entry_z;
        let exit = self
            .cfg
            .default_exit_strategy
            .clone()
            .unwrap_or(ExitStrategy::StandardZScore {
                exit_z: self.cfg.exit_z,
            });
        if self.entry_z_level <= Decimal::ZERO {
            return Err(StrategyError::InvalidConfig(
                "`entry_z` must be positive".into(),
            ));
        }
        match &exit {
            ExitStrategy::StandardZScore { exit_z } => {
                if self.entry_z_level <= *exit_z {
                    return Err(StrategyError::InvalidConfig(
                        "`entry_z` must be greater than `exit_z` for z-score exits".into(),
                    ));
                }
            }
            ExitStrategy::DecayingThreshold { initial_exit_z, .. } => {
                if self.entry_z_level <= *initial_exit_z {
                    return Err(StrategyError::InvalidConfig(
                        "`entry_z` must start above the decaying threshold".into(),
                    ));
                }
            }
            ExitStrategy::HalfLifeTimeStop {
                half_life_candles,
                multiplier,
            } => {
                if *half_life_candles == 0 {
                    return Err(StrategyError::InvalidConfig(
                        "`half_life_candles` must be greater than zero".into(),
                    ));
                }
                if multiplier <= &Decimal::ZERO {
                    return Err(StrategyError::InvalidConfig(
                        "`multiplier` must be positive for half-life exits".into(),
                    ));
                }
            }
            ExitStrategy::HardTimeStop { max_duration_secs } => {
                if *max_duration_secs == 0 {
                    return Err(StrategyError::InvalidConfig(
                        "`max_duration_secs` must be greater than zero".into(),
                    ));
                }
            }
        }
        self.default_exit_strategy = exit;
        Ok(())
    }

    fn spreads(&self, ctx: &StrategyContext) -> Option<Vec<Decimal>> {
        let closes_a = collect_symbol_closes(ctx, self.cfg.symbols[0], self.cfg.lookback);
        let closes_b = collect_symbol_closes(ctx, self.cfg.symbols[1], self.cfg.lookback);
        if closes_a.len() < self.cfg.lookback || closes_b.len() < self.cfg.lookback {
            return None;
        }
        let mut spreads = Vec::with_capacity(self.cfg.lookback);
        for (a, b) in closes_a.iter().zip(closes_b.iter()) {
            if b.is_zero() {
                return None;
            }
            spreads.push((*a / *b).ln());
        }
        Some(spreads)
    }

    fn manual_clip(&self, ctx: &StrategyContext) -> Option<Decimal> {
        if self.cfg.clip_size <= Decimal::ZERO {
            return None;
        }
        ctx.normalize_pair_quantity(self.cfg.symbols[0], self.cfg.symbols[1], self.cfg.clip_size)
            .or(Some(self.cfg.clip_size))
    }

    fn push_signal_with_clip(
        &mut self,
        symbol: Symbol,
        kind: SignalKind,
        confidence: f64,
        clip: Option<Decimal>,
        group_id: Option<Uuid>,
    ) {
        let mut signal = Signal::new(symbol, kind, confidence);
        if let Some(qty) = clip {
            signal = signal.with_quantity(qty);
        }
        if let Some(id) = group_id {
            signal = signal.with_group(id);
        }
        self.signals.push(signal);
    }

    fn should_exit_trade(&self, trade: &ManagedPairTrade, z: Decimal, now: DateTime<Utc>) -> bool {
        match &trade.exit_strategy {
            ExitStrategy::StandardZScore { exit_z } => z.abs() <= *exit_z,
            ExitStrategy::HardTimeStop { max_duration_secs } => {
                let elapsed = now
                    .signed_duration_since(trade.entry_timestamp)
                    .num_seconds()
                    .max(0);
                (elapsed as u64) >= *max_duration_secs
            }
            ExitStrategy::HalfLifeTimeStop {
                half_life_candles,
                multiplier,
            } => {
                let elapsed = self.candle_counter.saturating_sub(trade.entry_candle_index);
                let multiple =
                    Decimal::from_u32(*half_life_candles).unwrap_or(Decimal::ZERO) * *multiplier;
                let threshold = multiple.ceil().to_u64().unwrap_or(u64::MAX).max(1);
                elapsed >= threshold
            }
            ExitStrategy::DecayingThreshold {
                initial_exit_z,
                decay_rate_per_hour,
            } => {
                let elapsed_ms = now
                    .signed_duration_since(trade.entry_timestamp)
                    .num_milliseconds()
                    .max(0);
                let elapsed_decimal = Decimal::from_i64(elapsed_ms).unwrap_or(Decimal::ZERO)
                    / Decimal::new(3_600_000, 0);
                let threshold =
                    *initial_exit_z + (*decay_rate_per_hour * elapsed_decimal.max(Decimal::ZERO));
                if threshold <= Decimal::ZERO {
                    true
                } else {
                    z.abs() <= threshold
                }
            }
        }
    }

    fn evaluate_trades(&mut self, ctx: &StrategyContext, z: Decimal, now: DateTime<Utc>) {
        let mut completed = Vec::new();
        for trade in self.active_trades.values() {
            if self.should_exit_trade(trade, z, now) {
                completed.push(trade.id);
            }
        }
        for trade_id in completed {
            if let Some(trade) = self.active_trades.remove(&trade_id) {
                let group_id = Some(trade.id);
                let clip = trade.clip.or_else(|| self.manual_clip(ctx));
                let (first_kind, second_kind) = trade.direction.exit_kinds();
                self.push_signal_with_clip(self.cfg.symbols[0], first_kind, 0.6, clip, group_id);
                self.push_signal_with_clip(self.cfg.symbols[1], second_kind, 0.6, clip, group_id);
            }
        }
    }

    fn should_open_short(&self, z: Decimal) -> bool {
        self.active_trades.is_empty() && z >= self.entry_z_level
    }

    fn should_open_long(&self, z: Decimal) -> bool {
        self.active_trades.is_empty() && z <= -self.entry_z_level
    }

    fn open_trade(
        &mut self,
        ctx: &StrategyContext,
        z: Decimal,
        now: DateTime<Utc>,
        direction: PairTradeDirection,
    ) {
        let group_id = Uuid::new_v4();
        let clip = self.manual_clip(ctx);
        let (first_kind, second_kind) = direction.entry_kinds();
        self.push_signal_with_clip(self.cfg.symbols[0], first_kind, 0.8, clip, Some(group_id));
        self.push_signal_with_clip(self.cfg.symbols[1], second_kind, 0.8, clip, Some(group_id));
        let trade = ManagedPairTrade {
            id: group_id,
            direction,
            entry_timestamp: now,
            entry_candle_index: self.candle_counter,
            entry_z_score: z,
            exit_strategy: self.default_exit_strategy.clone(),
            clip,
            symbols: self.cfg.symbols,
        };
        self.active_trades.insert(group_id, trade);
    }

    pub fn managed_trades(&self) -> Vec<PairTradeSnapshot> {
        self.active_trades
            .values()
            .map(|trade| {
                let candles_held = self.candle_counter.saturating_sub(trade.entry_candle_index);
                trade.snapshot(candles_held)
            })
            .collect()
    }

    pub fn update_trade_exit_strategy(
        &mut self,
        trade_id: Uuid,
        new_strategy: ExitStrategy,
    ) -> StrategyResult<()> {
        let trade = self.active_trades.get_mut(&trade_id).ok_or_else(|| {
            StrategyError::InvalidConfig(format!("unknown managed trade: {trade_id}"))
        })?;
        trade.exit_strategy = new_strategy;
        Ok(())
    }
}

#[async_trait]
impl Strategy for PairsTradingArbitrage {
    fn name(&self) -> &str {
        "pairs-trading"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbols[0]
    }

    fn subscriptions(&self) -> Vec<Symbol> {
        self.cfg.symbols.to_vec()
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: PairsTradingConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!(
                "failed to parse PairsTradingArbitrage config: {err}"
            ))
        })?;
        if cfg.lookback < 2 {
            return Err(StrategyError::InvalidConfig(
                "lookback must be at least 2".into(),
            ));
        }
        Self::validate_symbols(&cfg)?;
        self.cfg = cfg;
        self.rebuild_thresholds()?;
        self.active_trades.clear();
        self.candle_counter = 0;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if !self.cfg.symbols.contains(&candle.symbol) {
            return Ok(());
        }
        self.candle_counter = self.candle_counter.saturating_add(1);
        if let Some(spreads) = self.spreads(ctx) {
            if let Some(z) = z_score(&spreads) {
                tracing::info!(target: "strategy", %z, "pairs-trading z-score");
                let now = candle.timestamp;
                self.evaluate_trades(ctx, z, now);
                if self.should_open_short(z) {
                    self.open_trade(ctx, z, now, PairTradeDirection::ShortFirst);
                } else if self.should_open_long(z) {
                    self.open_trade(ctx, z, now, PairTradeDirection::LongFirst);
                }
            }
        }
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }

    fn snapshot(&self) -> StrategyResult<serde_json::Value> {
        let state = PairsTradingState {
            trades: self.active_trades.values().cloned().collect(),
            candle_counter: self.candle_counter,
        };
        serde_json::to_value(state).map_err(|err| {
            StrategyError::Internal(format!("failed to serialize pairs trading state: {err}"))
        })
    }

    fn restore(&mut self, state: serde_json::Value) -> StrategyResult<()> {
        if state.is_null() {
            return Ok(());
        }
        let restored: PairsTradingState = serde_json::from_value(state).map_err(|err| {
            StrategyError::Internal(format!("failed to restore pairs trading state: {err}"))
        })?;
        self.active_trades = restored
            .trades
            .into_iter()
            .map(|trade| (trade.id, trade))
            .collect();
        self.candle_counter = restored.candle_counter;
        Ok(())
    }
}

register_strategy!(
    PairsTradingArbitrage,
    "PairsTradingArbitrage",
    aliases = ["PairsTrading", "Pairs"]
);

/// Order book imbalance strategy operating on depth snapshots.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct OrderBookImbalanceConfig {
    pub symbol: Symbol,
    pub depth: usize,
    pub long_threshold: f64,
    pub short_threshold: f64,
    pub neutral_zone: f64,
}

impl Default for OrderBookImbalanceConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            depth: 5,
            long_threshold: 0.2,
            short_threshold: -0.2,
            neutral_zone: 0.05,
        }
    }
}

#[derive(Default)]
pub struct OrderBookImbalance {
    cfg: OrderBookImbalanceConfig,
    signals: Vec<Signal>,
}

#[async_trait]
impl Strategy for OrderBookImbalance {
    fn name(&self) -> &str {
        "orderbook-imbalance"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: OrderBookImbalanceConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!(
                "failed to parse OrderBookImbalance config: {err}"
            ))
        })?;
        if cfg.depth == 0 {
            return Err(StrategyError::InvalidConfig(
                "depth must be greater than zero".into(),
            ));
        }
        self.cfg = cfg;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, _candle: &Candle) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        book: &OrderBook,
    ) -> StrategyResult<()> {
        if book.symbol != self.cfg.symbol {
            return Ok(());
        }
        if let Some(imbalance) = book.imbalance(self.cfg.depth) {
            if let Some(imbalance_f64) = imbalance.to_f64() {
                if imbalance_f64 >= self.cfg.long_threshold {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::EnterLong, 0.9));
                } else if imbalance_f64 <= self.cfg.short_threshold {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::EnterShort, 0.9));
                } else if imbalance_f64.abs() <= self.cfg.neutral_zone {
                    self.signals
                        .push(Signal::new(self.cfg.symbol, SignalKind::Flatten, 0.6));
                }
            }
        }
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(OrderBookImbalance, "OrderBookImbalance", aliases = ["OBI"]);

// -------------------------------------------------------------------------------------------------
// Advanced Strategies
// -------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct OrderBookScalperConfig {
    pub symbol: Symbol,
    pub depth: usize,
    pub imbalance_threshold: f64,
    pub neutral_zone: f64,
    pub peg_offset_bps: Decimal,
    pub clip_size: Decimal,
    pub refresh_secs: u64,
    pub macd_fast: usize,
    pub macd_slow: usize,
    pub macd_signal: usize,
    pub min_tick_size: Decimal,
}

impl Default for OrderBookScalperConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".into(),
            depth: 10,
            imbalance_threshold: 0.25,
            neutral_zone: 0.05,
            peg_offset_bps: Decimal::new(5, 1),
            clip_size: Decimal::from(5),
            refresh_secs: 1,
            macd_fast: 12,
            macd_slow: 26,
            macd_signal: 9,
            min_tick_size: Decimal::ONE,
        }
    }
}

pub struct OrderBookScalper {
    cfg: OrderBookScalperConfig,
    signals: Vec<Signal>,
    macd: Macd,
    last_tick_size: Decimal,
    last_histogram: Option<Decimal>,
}

impl Default for OrderBookScalper {
    fn default() -> Self {
        Self::new(OrderBookScalperConfig::default())
    }
}

impl OrderBookScalper {
    pub fn new(cfg: OrderBookScalperConfig) -> Self {
        let macd =
            Macd::new(cfg.macd_fast, cfg.macd_slow, cfg.macd_signal).expect("valid MACD periods");
        Self {
            cfg,
            signals: Vec::new(),
            macd,
            last_tick_size: Decimal::ZERO,
            last_histogram: None,
        }
    }

    fn imbalance_supports_entry(&self, imbalance: f64, histogram: Decimal) -> SignalKind {
        if imbalance >= self.cfg.imbalance_threshold && histogram > Decimal::ZERO {
            SignalKind::EnterLong
        } else if imbalance <= -self.cfg.imbalance_threshold && histogram < Decimal::ZERO {
            SignalKind::EnterShort
        } else {
            SignalKind::Flatten
        }
    }
}

#[async_trait]
impl Strategy for OrderBookScalper {
    fn name(&self) -> &str {
        "orderbook-scalper"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: OrderBookScalperConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse OrderBookScalper config: {err}"))
        })?;
        if cfg.depth == 0 {
            return Err(StrategyError::InvalidConfig(
                "depth must be greater than zero".into(),
            ));
        }
        self.macd = Macd::new(cfg.macd_fast, cfg.macd_slow, cfg.macd_signal)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.cfg = cfg;
        self.last_histogram = None;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, tick: &Tick) -> StrategyResult<()> {
        if tick.symbol == self.cfg.symbol {
            self.last_tick_size = tick.size.abs();
        }
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol == self.cfg.symbol {
            if let Some(output) = self.macd.next(candle.close) {
                self.last_histogram = Some(output.histogram);
            }
        }
        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        book: &OrderBook,
    ) -> StrategyResult<()> {
        if book.symbol != self.cfg.symbol {
            return Ok(());
        }
        if self.last_tick_size < self.cfg.min_tick_size {
            return Ok(());
        }
        let macd = match self.last_histogram {
            Some(value) => value,
            None => return Ok(()),
        };
        if let Some(balance) = book.imbalance(self.cfg.depth) {
            if let Some(im) = balance.to_f64() {
                let kind = self.imbalance_supports_entry(im, macd);
                if !matches!(kind, SignalKind::Flatten) || im.abs() <= self.cfg.neutral_zone {
                    let mut signal = Signal::new(self.cfg.symbol, kind, 0.9);
                    signal.execution_hint = Some(ExecutionHint::PeggedBest {
                        offset_bps: self.cfg.peg_offset_bps,
                        clip_size: Some(self.cfg.clip_size.max(Decimal::ONE)),
                        refresh_secs: Some(self.cfg.refresh_secs),
                        min_chase_distance: None,
                    });
                    self.signals.push(signal);
                }
            }
        }
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(OrderBookScalper, "OrderBookScalper");

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CrossExchangeArbConfig {
    pub symbol_a: Symbol,
    pub symbol_b: Symbol,
    pub spread_bps: Decimal,
    pub exit_bps: Decimal,
    pub ichimoku_conversion: usize,
    pub ichimoku_base: usize,
    pub ichimoku_span_b: usize,
}

impl Default for CrossExchangeArbConfig {
    fn default() -> Self {
        Self {
            symbol_a: "BTCUSDT".into(),
            symbol_b: "BTCUSDC".into(),
            spread_bps: Decimal::new(50, 2),
            exit_bps: Decimal::new(10, 2),
            ichimoku_conversion: 9,
            ichimoku_base: 26,
            ichimoku_span_b: 52,
        }
    }
}

pub struct CrossExchangeArb {
    cfg: CrossExchangeArbConfig,
    signals: Vec<Signal>,
    last_price_a: Option<Decimal>,
    last_price_b: Option<Decimal>,
    ichimoku: Ichimoku,
    last_cloud: Option<IchimokuOutput>,
}

impl Default for CrossExchangeArb {
    fn default() -> Self {
        Self::new(CrossExchangeArbConfig::default())
    }
}

impl CrossExchangeArb {
    pub fn new(cfg: CrossExchangeArbConfig) -> Self {
        let ichimoku = Ichimoku::new(
            cfg.ichimoku_conversion,
            cfg.ichimoku_base,
            cfg.ichimoku_span_b,
        )
        .expect("valid ichimoku periods");
        Self {
            cfg,
            signals: Vec::new(),
            last_price_a: None,
            last_price_b: None,
            ichimoku,
            last_cloud: None,
        }
    }

    fn emit_pair_trade(&mut self, long_a: bool) {
        let duration = Duration::seconds(30);
        let mut signal_a = Signal::new(
            self.cfg.symbol_a,
            if long_a {
                SignalKind::EnterLong
            } else {
                SignalKind::EnterShort
            },
            0.85,
        );
        signal_a.execution_hint = Some(ExecutionHint::Twap { duration });
        let mut signal_b = Signal::new(
            self.cfg.symbol_b,
            if long_a {
                SignalKind::EnterShort
            } else {
                SignalKind::EnterLong
            },
            0.85,
        );
        signal_b.execution_hint = Some(ExecutionHint::Twap { duration });
        self.signals.push(signal_a);
        self.signals.push(signal_b);
    }
}

#[async_trait]
impl Strategy for CrossExchangeArb {
    fn name(&self) -> &str {
        "cross-exchange-arb"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.symbol_a
    }

    fn subscriptions(&self) -> Vec<Symbol> {
        vec![self.cfg.symbol_a, self.cfg.symbol_b]
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: CrossExchangeArbConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse CrossExchangeArb config: {err}"))
        })?;
        self.ichimoku = Ichimoku::new(
            cfg.ichimoku_conversion,
            cfg.ichimoku_base,
            cfg.ichimoku_span_b,
        )
        .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.cfg = cfg;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol == self.cfg.symbol_a {
            self.last_price_a = Some(candle.close);
            if let Some(cloud) = self.ichimoku.next(candle.clone()) {
                self.last_cloud = Some(cloud);
            }
        } else if candle.symbol == self.cfg.symbol_b {
            self.last_price_b = Some(candle.close);
        }
        if let (Some(a), Some(b)) = (self.last_price_a, self.last_price_b) {
            if b.is_zero() {
                return Ok(());
            }
            let spread = (a - b) / b;
            let is_trending = self
                .last_cloud
                .map(|cloud| (cloud.conversion_line - cloud.base_line).abs() > Decimal::new(5, 2))
                .unwrap_or(false);
            if is_trending {
                return Ok(());
            }
            if spread >= self.cfg.spread_bps / Decimal::from(10_000) {
                self.emit_pair_trade(false);
            } else if spread <= -(self.cfg.spread_bps / Decimal::from(10_000)) {
                self.emit_pair_trade(true);
            } else if spread.abs() <= self.cfg.exit_bps / Decimal::from(10_000) {
                self.signals
                    .push(Signal::new(self.cfg.symbol_a, SignalKind::Flatten, 0.6));
                self.signals
                    .push(Signal::new(self.cfg.symbol_b, SignalKind::Flatten, 0.6));
            }
        }
        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        _book: &OrderBook,
    ) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(CrossExchangeArb, "CrossExchangeArb");

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct VolatilitySkewConfig {
    pub underlying: Symbol,
    pub vol_symbol: Symbol,
    pub atr_period: usize,
    pub implied_premium: Decimal,
    pub realized_multiplier: Decimal,
    pub sniper_timeout_secs: u64,
}

impl Default for VolatilitySkewConfig {
    fn default() -> Self {
        Self {
            underlying: "BTCUSDT".into(),
            vol_symbol: "BVOLUSDT".into(),
            atr_period: 14,
            implied_premium: Decimal::new(15, 2),
            realized_multiplier: Decimal::ONE,
            sniper_timeout_secs: 300,
        }
    }
}

pub struct VolatilitySkew {
    cfg: VolatilitySkewConfig,
    signals: Vec<Signal>,
    atr: Atr,
    last_implied_vol: Option<Decimal>,
}

impl Default for VolatilitySkew {
    fn default() -> Self {
        Self::new(VolatilitySkewConfig::default())
    }
}

impl VolatilitySkew {
    pub fn new(cfg: VolatilitySkewConfig) -> Self {
        let atr = Atr::new(cfg.atr_period).expect("valid ATR");
        Self {
            cfg,
            signals: Vec::new(),
            atr,
            last_implied_vol: None,
        }
    }
}

#[async_trait]
impl Strategy for VolatilitySkew {
    fn name(&self) -> &str {
        "volatility-skew"
    }

    fn symbol(&self) -> Symbol {
        self.cfg.underlying
    }

    fn subscriptions(&self) -> Vec<Symbol> {
        vec![self.cfg.underlying, self.cfg.vol_symbol]
    }

    fn configure(&mut self, params: toml::Value) -> StrategyResult<()> {
        let cfg: VolatilitySkewConfig = params.try_into().map_err(|err: toml::de::Error| {
            StrategyError::InvalidConfig(format!("failed to parse VolatilitySkew config: {err}"))
        })?;
        self.atr = Atr::new(cfg.atr_period)
            .map_err(|err| StrategyError::InvalidConfig(err.to_string()))?;
        self.cfg = cfg;
        Ok(())
    }

    async fn on_tick(&mut self, _ctx: &StrategyContext, _tick: &Tick) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_candle(&mut self, _ctx: &StrategyContext, candle: &Candle) -> StrategyResult<()> {
        if candle.symbol == self.cfg.vol_symbol {
            self.last_implied_vol = Some(candle.close.max(Decimal::ZERO));
            return Ok(());
        }
        if candle.symbol != self.cfg.underlying {
            return Ok(());
        }
        if let Some(realized) = self.atr.next(candle.clone()) {
            if let Some(implied) = self.last_implied_vol {
                if candle.close.is_zero() {
                    return Ok(());
                }
                let realized_vol = realized / candle.close.max(Decimal::ONE);
                let threshold = realized_vol * self.cfg.realized_multiplier;
                let premium =
                    threshold * (Decimal::ONE + self.cfg.implied_premium / Decimal::from(100));
                let discount =
                    threshold * (Decimal::ONE - self.cfg.implied_premium / Decimal::from(100));
                let timeout = Some(Duration::seconds(self.cfg.sniper_timeout_secs as i64));
                if implied >= premium {
                    let mut signal = Signal::new(self.cfg.underlying, SignalKind::EnterShort, 0.8);
                    signal.execution_hint = Some(ExecutionHint::Sniper {
                        trigger_price: candle.close,
                        timeout,
                    });
                    self.signals.push(signal);
                } else if implied <= discount {
                    let mut signal = Signal::new(self.cfg.underlying, SignalKind::EnterLong, 0.8);
                    signal.execution_hint = Some(ExecutionHint::Sniper {
                        trigger_price: candle.close,
                        timeout,
                    });
                    self.signals.push(signal);
                }
            }
        }
        Ok(())
    }

    async fn on_order_book(
        &mut self,
        _ctx: &StrategyContext,
        _book: &OrderBook,
    ) -> StrategyResult<()> {
        Ok(())
    }

    async fn on_fill(&mut self, _ctx: &StrategyContext, _fill: &Fill) -> StrategyResult<()> {
        Ok(())
    }

    fn drain_signals(&mut self) -> Vec<Signal> {
        std::mem::take(&mut self.signals)
    }
}

register_strategy!(VolatilitySkew, "VolatilitySkew");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rsi_handles_constant_input() {
        let mut rsi = Rsi::new(14).unwrap();
        for _ in 0..=14 {
            rsi.next(1.0);
        }
        assert_eq!(rsi.next(1.0), Some(Decimal::from(100)));
    }

    #[test]
    fn bollinger_band_width_decreases_with_low_vol() {
        let mut high_vol = BollingerBands::new(20, Decimal::from(2)).unwrap();
        let mut high_band = None;
        for price in (0..30).map(|i| 100.0 + (i as f64 % 3.0)) {
            high_band = high_vol.next(price);
        }
        let (lower_high, upper_high) = {
            let bands = high_band.expect("high volatility bands present");
            (bands.lower, bands.upper)
        };

        let mut low_vol = BollingerBands::new(20, Decimal::from(2)).unwrap();
        let mut low_band = None;
        for _ in 0..30 {
            low_band = low_vol.next(100.0);
        }
        let (lower_low, upper_low) = {
            let bands = low_band.expect("low volatility bands present");
            (bands.lower, bands.upper)
        };

        assert!((upper_low - lower_low) < (upper_high - lower_high));
    }
}
