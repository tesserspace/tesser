# SOL on-chain 因子在 tesser 中的落地（Priority Fees → Staking → REV）

目标：把 SOL 的链上指标作为 **可回测、可迁移** 的策略输入，避免只能用 OHLCV 代理（如 PVI）的问题。

## 1) Canonical 指标数据格式（Parquet）

本仓库定义了统一的 on-chain metric parquet schema：

- `timestamp`：UTC 时间戳（ns）
- `symbol`：例如 `SOLUSDT`（建议用 `unspecified:SOLUSDT` 也可）
- `metric`：字符串 ID（例如 `sol.priority_fees` / `sol.stake_ratio` / `sol.rev_total`）
- `value`：`decimal128(38, 18)`
- `source`：可选数据源标签（例如 `blockworks` / `solana-rpc`）

策略在回测时通过 `StrategyContext` 读取：

- `ctx.metrics_for(symbol, metric)`
- `ctx.latest_metric_value(symbol, metric)`

## 2) tesser-cli 回测如何加载 metric 数据

`tesser-cli backtest run` / `batch` 支持追加 `--metric-data`：

建议使用 exchange-specific 的 `Symbol`（例如 `bybit_linear:SOLUSDT`），并配套提供对应的 markets 文件（本仓库提供 `research/markets.sol.toml`），避免回测时出现 `unknown symbol: unspecified:SOLUSDT` 之类的告警。

```bash
cargo run -p tesser-cli -- backtest run \
  --strategy-config research/strategies/metric_trend_filter_sol.toml \
  --data /path/to/SOLUSDT_candles.parquet \
  --metric-data /path/to/sol_priority_fees.parquet \
  --markets-file research/markets.sol.toml \
  --fee-bps 2 --slippage-bps 2
```

## 3) Priority Fees：数据源建议（优先落地）

优先级费用（Priority Fees）是 Solana REV 里最“交易相关”的分量之一，常用于做 **趋势过滤 / 市场拥堵 regime**。

可选数据源（按“历史可回测优先”排序）：

1. **Blockworks Research API（历史序列，推荐）**
   - 覆盖 REV 及分解项（含 priority fees / base fees 等）与质押等指标
   - 通常需要 API Key
   - 参考：`https://docs.blockworksresearch.com/api-reference/metrics`
2. **Solana RPC `getRecentPrioritizationFees`（无需 Key，但只覆盖最近窗口）**
   - 适合“近实时监控/短窗研究”，不适合多年回测
   - 参考：`https://solana.com/docs/rpc/http/getrecentprioritizationfees`
3. **Dune / Flipside / 自建索引（SQL → CSV → parquet）**
   - 可完全复现，但工程量更大

### Blockworks 指标接口（已验证文档）

Blockworks 文档给出的 base URL 与 auth header：

- Base: `https://api.blockworks.com`
- Auth: `x-api-key: YOUR_API_KEY`

SOL 优先级费用（daily）：

- `GET /v1/metrics/transaction-priority-fee-total-native?project=solana`
  - 单位：SOL
  - 返回：`{"solana":[{"date":"YYYY-MM-DD","value":...}, ...]}`

（可选）REV（daily）：

- `GET /v1/metrics/rev-native?project=solana`
  - 单位：SOL

落地建议：

- 先把你能获得的 priority fees 历史序列导出成 CSV（至少包含 `timestamp,value`）。
- 用脚本 `research/scripts/metric_csv_to_parquet.py` 转成 canonical parquet，再跑回测。

### 防止日频指标“前瞻”（强烈建议）

Blockworks 这类指标通常是 **按日聚合**（例如 `date=2026-02-19` 对应当日整天发生的费用/REV），在真实交易中你往往只能在 **收盘后/次日** 获得完整值。

为了让回测更保守、可复现，建议在转换 metric parquet 时统一加 lag：

- 日频：`--lag-seconds 86400`（把 2026-02-19 的值推迟到 2026-02-20 才“可用”）

## 4) CSV → Parquet 转换（metric_csv_to_parquet.py）

输入 CSV 约定：

- 必须列：`timestamp`, `value`
- 可选列：`symbol`, `metric`, `source`
- 如果 CSV 没有 `symbol/metric/source` 列，用命令行默认值补上

示例：

```bash
python3 research/scripts/metric_csv_to_parquet.py \
  --input /path/to/priority_fees.csv \
  --output /path/to/priority_fees.parquet \
  --symbol SOLUSDT \
  --metric sol.priority_fees \
  --source blockworks
```

如果你更偏好纯 Rust 工作流，也可以用 `tesser-cli` 直接转换（同样要求列名为 `timestamp,value[,symbol,metric,source]`）：

```bash
cargo run -p tesser-cli -- data normalize-metrics \
  --input /path/to/priority_fees.csv \
  --output /path/to/priority_fees.parquet \
  --symbol bybit_linear:SOLUSDT \
  --metric sol.priority_fees \
  --source blockworks \
  --lag-seconds 86400
```

## 5) Staking participation：下一步（第二顺位）

常见研究口径：

- `sol.stake_ratio = staked_supply / circulating_supply`
- 或直接用 “token supply staked” 等已汇总指标

数据源通常也可从 Blockworks / Dune / Flipside 获得。若走 RPC，自行计算需要额外处理 supply 定义与时间对齐。

### Blockworks 上的 staking 口径提示

Blockworks 提供的 `token-supply-staked` 在文档口径中是 **USD 计价** 的 staked value（daily）：

- `GET /v1/metrics/token-supply-staked?project=solana`

如果你需要“质押参与率（token 数量口径）”，可以用以下方式近似得到：

- staked_tokens ≈ token_supply_staked_usd / token_price_usd
  - `GET /v1/metrics/token-price-usd?project=solana`
- stake_ratio ≈ staked_tokens / token_supply
  - `GET /v1/metrics/token-supply?project=solana`

### 推荐落地流程（Blockworks → stake_ratio.parquet）

1) 拉三条原始 series（CSV）

```bash
export BW_KEY=...
python3 research/scripts/blockworks_fetch_metric.py --metric token-supply --project solana --output /tmp/sol_token_supply.csv
python3 research/scripts/blockworks_fetch_metric.py --metric token-price-usd --project solana --output /tmp/sol_token_price_usd.csv
python3 research/scripts/blockworks_fetch_metric.py --metric token-supply-staked --project solana --output /tmp/sol_token_supply_staked_usd.csv
```

2) 生成 stake_ratio（CSV）

```bash
python3 research/scripts/derive_stake_ratio.py \
  --token-supply /tmp/sol_token_supply.csv \
  --token-price-usd /tmp/sol_token_price_usd.csv \
  --token-supply-staked-usd /tmp/sol_token_supply_staked_usd.csv \
  --output /tmp/sol_stake_ratio.csv
```

3) normalize 成 parquet（建议 lag）

```bash
cargo run -p tesser-cli -- data normalize-metrics \
  --input /tmp/sol_stake_ratio.csv \
  --output /tmp/sol_stake_ratio.parquet \
  --symbol bybit_linear:SOLUSDT \
  --metric sol.stake_ratio \
  --source blockworks_derived \
  --lag-seconds 86400
```

## 6) REV：第三顺位

建议把 REV 做成多条 metric（方便拆解/组合）：

- `sol.rev_total`
- `sol.rev_base_fees`
- `sol.rev_priority_fees`
- `sol.rev_tips`（如你的数据源有）

同时保留 `source`，方便日后对齐不同提供方口径。

### 推荐落地流程（Blockworks → rev_total.parquet）

```bash
export BW_KEY=...
python3 research/scripts/blockworks_fetch_metric.py --metric rev-native --project solana --output /tmp/sol_rev_native.csv

cargo run -p tesser-cli -- data normalize-metrics \
  --input /tmp/sol_rev_native.csv \
  --output /tmp/sol_rev_total.parquet \
  --symbol bybit_linear:SOLUSDT \
  --metric sol.rev_total \
  --source blockworks \
  --lag-seconds 86400
```

---

附：策略示例

- `research/strategies/metric_trend_filter_sol.toml`：`MetricTrendFilter`，用 `sol.priority_fees` 的 rolling Z-score 作为趋势策略开仓过滤。
- `research/strategies/metric_trend_filter_sol_rev.toml`：同策略，换成 `sol.rev_total`。
- `research/strategies/metric_trend_filter_sol_stake_ratio.toml`：同策略，换成 `sol.stake_ratio`。
- `research/strategies/always_long_sol.toml`：基线（buy & hold）。
- `research/strategies/coinflip_sol.toml`：基线（随机买卖，确定性 seed）。
