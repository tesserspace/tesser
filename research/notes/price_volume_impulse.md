# Price-Volume Impulse（PVI）因子：从研究到 tesser 落地的完整流程

本笔记给出一个**可移植**的 SOL 策略因子研究流程：在缺少链上 REV / Priority Fee / 质押等数据流的情况下，先用**交易所 OHLCV 的成交量**做“活跃度/REV 代理”，完成**因子有效性验证**、**参数寻优**、以及在 tesser 内的**回测与上线**。

> 适用标的：SOL/USDT 为主，也可直接迁移到 BTC/ETH 等（只要有 OHLCV）。

---

## 1. 数据准备（tesser-cli → canonical parquet）

PVI 需要至少三列：`timestamp`、`close`、`volume`（OHLCV 标准 K 线即可）。

### 1.1 已有 parquet（推荐）

先确认数据是 tesser 的 canonical schema：

```bash
cargo run -p tesser-cli -- data inspect-parquet /path/to/SOLUSDT.parquet
```

应能看到列：`timestamp,symbol,interval,open,high,low,close,volume`。

### 1.2 从 CSV 归一化（示例）

如果你有 CSV（字段类似：`symbol,timestamp,open,high,low,close,volume`），可以用示例映射配置：

- `configs/etl/sample_iso_csv.toml`

执行归一化（注意 `--symbol` 会写入 canonical set 的 `symbol` 列）：

```bash
cargo run -p tesser-cli -- data normalize \
  --source "/path/to/raw/*.csv" \
  --output /tmp/tesser-canonical/SOLUSDT \
  --config configs/etl/sample_iso_csv.toml \
  --symbol SOLUSDT
```

---

## 2. 因子定义（PVI）

对每根 K 线（以收盘时刻为准）：

- 简单收益：`r_t = (close_t - close_{t-1}) / close_{t-1}`
- Z-score：`z_r(t)=Z(r_t;W_r)`，`z_v(t)=Z(volume_t;W_v)`
- 冲击强度：`impulse_t = z_r(t) * max(z_v(t), 0)`

直觉：只有在**异常放量**时，收益的异常波动才更可能来自真实的参与（相对“空波动”），趋势延续概率更高。

Rust 实现：

- 指标：`tesser-indicators/src/indicators/price_volume_impulse.rs`
- 依赖：`tesser-indicators/src/indicators/zscore.rs`

---

## 3. 因子有效性验证（统计）

目标：验证 `impulse_t` 对未来收益 `r_{t→t+h}` 是否有预测性。

建议输出：

1. **IC / RankIC**：`corr(impulse_t, fwd_return_{t,h})`
2. **分位数组合收益**：按 `impulse` 分位（如 5/10 分位）分组，比较 Top-Bottom 的平均前向收益
3. **稳健性检查**：不同周期（1m/5m/1h）、不同窗口（W_r/W_v）、不同市场阶段（牛/熊/横盘）

脚本：

```bash
cd research
uv run python scripts/pvi_factor_study.py --data /path/to/SOLUSDT.parquet --horizons 1,3,5,10,30
```

---

## 4. 从因子到策略（与 tesser 对齐的信号映射）

为了贴近 `tesser-strategy` 的执行模式（收盘计算→下一根执行），使用如下离散规则：

- 过滤：`z_volume >= volume_z_threshold` 才允许开仓/持仓，否则强制退出（把“活跃度阈值”写死在逻辑里）
- 入场：
  - `z_return >= return_z_entry` → 做多
  - `z_return <= -return_z_entry` → 做空
- 出场：
  - 多头：`z_return <= -return_z_exit` → 平多
  - 空头：`z_return >= return_z_exit` → 平空

脚本（walk-forward 寻优并输出 tesser 策略 TOML）：

```bash
cd research
uv run python scripts/walk_forward_pvi.py \
  --data /path/to/SOLUSDT.parquet \
  --symbol SOLUSDT \
  --train-window 20000 \
  --test-window 5000 \
  --return-periods 24,48,96 \
  --volume-periods 24,48,96 \
  --volume-z-thresholds 0.5,1.0,1.5 \
  --entry-thresholds 0.8,1.0,1.2 \
  --exit-thresholds 0.2,0.25,0.3 \
  --summary-csv summaries/pvi_walk_forward.csv \
  --config-output strategies/pvi_walk_forward.toml
```

---

## 5. tesser 回测（canonical parquet → backtest run/batch）

单策略回测（例）：

```bash
cargo run -p tesser-cli -- backtest run \
  --strategy-config research/strategies/price_volume_impulse_sol.toml \
  --data /path/to/SOLUSDT.parquet \
  --candles 20000 \
  --slippage-bps 2 \
  --fee-bps 2
```

仓库内置样例数据（BTC 1m parquet）可直接跑通：

```bash
cargo run -p tesser-cli -- backtest run \
  --strategy-config research/strategies/price_volume_impulse_btc_sample.toml \
  --data examples/data/btcusdt_1m_sample.parquet \
  --slippage-bps 2 \
  --fee-bps 2
```

### 5.1 和基准/随机策略对比（推荐先做）

单次回测的收益数字很容易被样本长度和随机性误导，因此建议先用 batch 对比：

```bash
cargo run -p tesser-cli -- backtest batch \
  --config 'research/strategies/*btc_sample.toml' \
  --data examples/data/btcusdt_1m_sample.parquet \
  --slippage-bps 2 \
  --fee-bps 2 \
  --output /tmp/btc_sample_suite.csv
```

其中：

- `research/strategies/price_volume_impulse_btc_sample.toml`：PVI 策略
- `research/strategies/coinflip_btc_sample.toml`：可复现“随机买卖”基准（`CoinFlip`）
- `research/strategies/always_long_btc_sample.toml`：Buy&Hold 基准（`AlwaysLong`）

如果 PVI 在这类基准上没有持续优势（尤其在更长周期与多阶段数据上），就应该把它视为“无效代理”，转向：

- 更长样本与更严谨的 walk-forward（见本笔记第 4 节脚本），或
- 引入链上指标（REV/priority fee/staking）作为真正的 SOL 因子（见 RFC 0001）。

批量回测（将 `walk_forward_pvi.py` 生成的多个 TOML 放到同一目录）：

```bash
cargo run -p tesser-cli -- backtest batch \
  --config research/strategies/generated/pvi_grid \
  --data /path/to/SOLUSDT.parquet \
  --output reports/pvi_grid.csv
```

---

## 6. 可移植性与扩展

### 6.1 可移植性（跨标的/跨周期）

同一套 PVI 逻辑可以直接迁移到 BTC/ETH：

- 只要输入是 OHLCV（尤其是 `close/volume`）
- 通过 walk-forward 找到每个标的更合适的窗口与阈值

### 6.2 需要链上数据时（RFC 方向）

当你希望落地“真实 REV 因子”（Base Fee / Priority Fee / Tips）时，建议给 tesser 增加一类 `OnChainMetric` 事件流（详见 `RESEARCH.tmp.md` 里的 RFC 建议段落）。
