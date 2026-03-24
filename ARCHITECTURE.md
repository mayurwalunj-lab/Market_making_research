# Production-Grade Crypto Market Making System Architecture

> Reference blueprint for building a low-latency, event-driven market making platform
> supporting CEX + DEX, multi-exchange arbitrage, and on-chain execution.

---

## Table of Contents

1. [High-Level Architecture](#1-high-level-architecture)
2. [Component Breakdown](#2-component-breakdown)
3. [Data Flow](#3-data-flow)
4. [Communication Patterns](#4-communication-patterns)
5. [Tech Stack](#5-tech-stack)
6. [Data Storage Design](#6-data-storage-design)
7. [Strategy Engine Deep Dive](#7-strategy-engine-deep-dive)
8. [Risk Management Engine](#8-risk-management-engine)
9. [Execution Engine](#9-execution-engine)
10. [On-Chain Execution (DEX)](#10-on-chain-execution-dex)
11. [Multi-Exchange Arbitrage](#11-multi-exchange-arbitrage)
12. [Latency Optimization](#12-latency-optimization)
13. [Fault Tolerance & Failover](#13-fault-tolerance--failover)
14. [Horizontal Scaling](#14-horizontal-scaling)
15. [Backtesting & Simulation](#15-backtesting--simulation)
16. [Monitoring, Logging & Alerting](#16-monitoring-logging--alerting)
17. [Security](#17-security)
18. [Strategy Execution Loop (Pseudo-Code)](#18-strategy-execution-loop-pseudo-code)
19. [Step-by-Step Implementation Roadmap](#19-step-by-step-implementation-roadmap)
20. [Migration from Current System](#20-migration-from-current-system)

---

## 1. High-Level Architecture

```
                                    CONTROL PLANE
                    ┌──────────────────────────────────────────┐
                    │  Dashboard / Admin UI (React + Grafana)  │
                    │  Config Manager  │  Kill Switch  │  PnL  │
                    └──────────┬───────────────────┬───────────┘
                               │ gRPC/REST         │ WebSocket
                    ┌──────────▼───────────────────▼───────────┐
                    │            API GATEWAY (Kong/Envoy)       │
                    │    Auth │ Rate Limit │ Circuit Breaker    │
                    └──────────┬───────────────────┬───────────┘
                               │                   │
          ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┼ ─ ─ DATA PLANE ─ ┼ ─ ─ ─ ─ ─ ─ ─ ─ ─
                               │                   │
    ┌──────────────────────────▼───────────────────▼──────────────────┐
    │                     EVENT BUS (Kafka / NATS)                    │
    │                                                                 │
    │  Topics: market.{exchange}.{pair}.book                          │
    │          market.{exchange}.{pair}.trades                        │
    │          market.{exchange}.{pair}.funding                       │
    │          signals.strategy.{id}                                  │
    │          orders.placement  │  orders.fills  │  orders.cancel    │
    │          risk.alerts  │  risk.breaches                          │
    │          inventory.snapshots                                    │
    └──┬──────────┬──────────┬──────────┬──────────┬──────────┬──────┘
       │          │          │          │          │          │
       ▼          ▼          ▼          ▼          ▼          ▼
  ┌─────────┐┌─────────┐┌─────────┐┌─────────┐┌─────────┐┌──────────┐
  │ MARKET  ││STRATEGY ││  RISK   ││EXECUTION││INVENTORY││ON-CHAIN  │
  │  DATA   ││ ENGINE  ││ ENGINE  ││ ENGINE  ││ MANAGER ││ ENGINE   │
  │INGESTION││         ││         ││         ││         ││(DEX/RPC) │
  └────┬────┘└────┬────┘└────┬────┘└────┬────┘└────┬────┘└────┬─────┘
       │          │          │          │          │          │
       ▼          ▼          ▼          ▼          ▼          ▼
  ┌───────────────────────────────────────────────────────────────────┐
  │                      EXCHANGE CONNECTORS                         │
  │                                                                  │
  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────────────────┐│
  │  │ Binance  │ │ BitMart  │ │  LBank   │ │   DEX Connectors     ││
  │  │Connector │ │Connector │ │Connector │ │ (Uniswap/Vertex/     ││
  │  │(WS+REST) │ │(WS+REST) │ │(WS+REST) │ │  Jupiter/Hyperliquid)││
  │  └──────────┘ └──────────┘ └──────────┘ └──────────────────────┘│
  └───────────────────────────────────────────────────────────────────┘
       │          │          │          │
       ▼          ▼          ▼          ▼
  ┌───────────────────────────────────────────────────────────────────┐
  │                      STORAGE LAYER                               │
  │                                                                  │
  │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐            │
  │  │ Redis    │ │TimescaleDB│ │ClickHouse│ │ S3/Minio │            │
  │  │(Hot State│ │(Time-     │ │(Analytics│ │(Snapshots│            │
  │  │ Cache)   │ │ Series)   │ │  OLAP)   │ │ Archive) │            │
  │  └──────────┘ └──────────┘ └──────────┘ └──────────┘            │
  └───────────────────────────────────────────────────────────────────┘
       │
       ▼
  ┌───────────────────────────────────────────────────────────────────┐
  │                   OBSERVABILITY                                  │
  │  Prometheus + Grafana │ Loki (Logs) │ PagerDuty │ Sentry         │
  └───────────────────────────────────────────────────────────────────┘
```

---

## 2. Component Breakdown

### 2.1 Market Data Ingestion Service

**Responsibility:** Normalize and distribute real-time market data from all exchanges.

```
Inputs:  WebSocket streams (order books, trades, funding rates, liquidations)
Outputs: Normalized events on Kafka topics
```

| Sub-Component | What It Does |
|---|---|
| WebSocket Manager | Maintains persistent connections per exchange; auto-reconnect with exponential backoff |
| Order Book Builder | Builds and maintains local L2/L3 order book from deltas; detects sequence gaps |
| Normalizer | Converts exchange-specific formats to unified internal schema |
| Funding Rate Tracker | Polls/streams funding rates for perps; calculates annualized rates |
| Heartbeat Monitor | Detects stale data (>500ms without update = stale flag) |

**Internal Schema (Order Book Update):**
```
{
  exchange: "bitmart",
  pair: "L1X/USDT",
  timestamp_us: 1711234567890123,   // microsecond precision
  sequence: 48291,
  bids: [[8.50, 1200], [8.49, 3400]],
  asks: [[8.51, 800], [8.52, 2100]],
  mid_price: 8.505,
  spread_bps: 11.76,
  is_snapshot: false
}
```

### 2.2 Strategy Engine

**Responsibility:** Compute optimal quotes (bid/ask prices and sizes) based on market state, inventory, and volatility.

| Sub-Component | What It Does |
|---|---|
| Spread Calculator | Base spread from volatility + inventory skew + adverse selection |
| Inventory Skew | Shifts quotes to reduce directional exposure |
| Volatility Estimator | Realized vol (Parkinson, Yang-Zhang), implied vol from options if available |
| Signal Aggregator | Combines signals: momentum, mean reversion, funding rate arb, cross-exchange signals |
| Quote Generator | Produces final bid/ask prices and sizes; respects tick size and lot size |
| Strategy Selector | Routes to correct strategy (pure MM, arb, grid) based on config |

### 2.3 Risk Management Engine

**Responsibility:** Enforce position limits, exposure caps, and circuit breakers. This is the **single gatekeeper** — no order reaches an exchange without risk approval.

| Sub-Component | What It Does |
|---|---|
| Pre-Trade Validator | Checks every order against limits BEFORE submission |
| Position Monitor | Real-time position tracking across all exchanges |
| Exposure Calculator | Net exposure in USD across all pairs and exchanges |
| Circuit Breaker | Halts trading on: max drawdown, unusual fills, exchange errors, latency spike |
| PnL Tracker | Real-time realized + unrealized PnL per strategy, per exchange |
| Rate Limiter | Per-exchange API rate limit tracking and throttling |

**Risk Parameters:**
```
max_position_per_pair:     50000 USD
max_position_total:        200000 USD
max_open_orders:           100
max_loss_per_hour:         500 USD
max_loss_per_day:          2000 USD
max_inventory_age:         300 seconds
circuit_breaker_cooldown:  60 seconds
max_latency_ms:            2000
kill_switch_enabled:       true
```

### 2.4 Execution Engine

**Responsibility:** Place, amend, and cancel orders with minimum latency and maximum reliability.

| Sub-Component | What It Does |
|---|---|
| Order Router | Selects optimal exchange/venue based on fees, liquidity, latency |
| Order Manager | Tracks order lifecycle: NEW → PARTIALLY_FILLED → FILLED / CANCELLED |
| Smart Retry | Exponential backoff with jitter; distinguishes transient vs permanent failures |
| Fill Tracker | Matches fills to orders; handles partial fills; detects missed fills |
| Cancel Manager | Bulk cancel on kill switch; cancel-replace for quote updates |
| Nonce Manager | Atomic nonce generation for DEX transactions |

**Order Lifecycle:**
```
PENDING → SUBMITTED → ACKNOWLEDGED → PARTIALLY_FILLED → FILLED
                   ↘ REJECTED                         ↗
                   ↘ CANCELLED ←──────────────────────
                   ↘ EXPIRED
```

### 2.5 Inventory Manager

**Responsibility:** Track real-time balances and positions across all venues; trigger rebalancing.

| Sub-Component | What It Does |
|---|---|
| Balance Tracker | Real-time balance per exchange, per asset (includes locked/available) |
| Position Aggregator | Net position across all exchanges |
| Rebalancer | Triggers cross-exchange transfers when imbalance exceeds threshold |
| Settlement Monitor | Tracks pending deposits/withdrawals |

### 2.6 On-Chain Engine (DEX)

**Responsibility:** Execute trades on DEXs with MEV protection and gas optimization.

| Sub-Component | What It Does |
|---|---|
| RPC Manager | Load-balanced connections to multiple RPC endpoints (Alchemy, QuickNode, own node) |
| Mempool Monitor | Watches pending transactions for front-running detection |
| Gas Estimator | Dynamic gas pricing: base fee + priority fee optimization |
| MEV Protection | Flashbots/MEV Blocker for private transaction submission |
| Smart Contract Caller | ABI-encoded calls to DEX routers (Uniswap, Vertex, Jupiter) |
| Transaction Monitor | Tracks tx from submission → inclusion → confirmation |

### 2.7 Exchange Connectors

**Responsibility:** Abstract exchange-specific APIs into a unified interface.

```typescript
interface ExchangeConnector {
  // Market Data
  subscribeOrderBook(pair: string): AsyncIterator<OrderBookUpdate>
  subscribeTrades(pair: string): AsyncIterator<Trade>

  // Trading
  placeOrder(order: OrderRequest): Promise<OrderResponse>
  cancelOrder(orderId: string): Promise<CancelResponse>
  cancelAllOrders(pair?: string): Promise<void>
  amendOrder(orderId: string, changes: AmendRequest): Promise<OrderResponse>

  // Account
  getBalances(): Promise<Balance[]>
  getOpenOrders(pair?: string): Promise<Order[]>
  getPositions(): Promise<Position[]>

  // Meta
  getExchangeInfo(): Promise<ExchangeInfo>
  getLatency(): number
}
```

---

## 3. Data Flow

### 3.1 Market Making Flow (Hot Path — <5ms target)

```
Exchange WS ──→ Market Data Ingestion ──→ Strategy Engine ──→ Risk Engine ──→ Execution Engine ──→ Exchange API
    │                   │                       │                  │                  │
    │              [Kafka topic]           [in-process]       [in-process]      [Kafka topic]
    │           market.book.update      direct function      direct function    orders.placed
    │                                      call                 call
    ▼                                                                               │
 Normalized                                                                         ▼
 Book State                                                                   Fill received
 (Redis)                                                                    from exchange WS
                                                                                    │
                                                                                    ▼
                                                                           Inventory update
                                                                           PnL recalculation
                                                                         Strategy re-evaluation
```

**Critical insight:** The hot path (market data → quote → risk check → order) MUST be in-process (same binary, shared memory). Do NOT put Kafka in the hot path. Kafka is for fan-out to other services (dashboard, logging, analytics).

### 3.2 Cross-Exchange Arbitrage Flow

```
Exchange A Book ──┐
                  ├──→ Arb Detector ──→ Risk Check ──→ Simultaneous Execution
Exchange B Book ──┘       │                                  │         │
                     [price diff                        Exchange A  Exchange B
                      > threshold]                      (sell leg)  (buy leg)
                                                             │         │
                                                             └────┬────┘
                                                                  ▼
                                                          Arb P&L Logged
                                                          Position Netted
```

### 3.3 On-Chain (DEX) Flow

```
RPC Node ──→ Block/Mempool Monitor ──→ Price Discovery ──→ Strategy Engine
                                                                │
                                                                ▼
                                                          Build Transaction
                                                                │
                                                                ▼
                                                          Simulate (eth_call)
                                                                │
                                                                ▼
                                                     MEV Protection (Flashbots)
                                                                │
                                                                ▼
                                                      Submit via Private Pool
                                                                │
                                                                ▼
                                                      Monitor Inclusion (3 blocks)
```

---

## 4. Communication Patterns

| Path | Pattern | Why |
|---|---|---|
| Market Data → Strategy (hot path) | **Shared memory / in-process** | <1ms latency requirement |
| Strategy → Risk → Execution (hot path) | **Direct function call** | Zero serialization overhead |
| Fills → Analytics | **Kafka** | Durable, replayable, fan-out to multiple consumers |
| Dashboard ↔ Backend | **WebSocket + REST** | Real-time updates + config changes |
| Service ↔ Service (warm path) | **gRPC** | Type-safe, low-overhead, streaming support |
| Alerts | **Kafka → PagerDuty/Slack webhook** | Reliable delivery |
| Config changes | **etcd / Consul watch** | Distributed config with change notification |
| DEX transactions | **JSON-RPC over HTTP/WS** | Standard Ethereum RPC |

---

## 5. Tech Stack

### 5.1 Core Engine (Hot Path)

| Component | Technology | Rationale |
|---|---|---|
| Strategy + Risk + Execution | **Rust** | Zero-cost abstractions, no GC pauses, ~100ns function calls |
| Exchange Connectors | **Rust** (tokio async) | Native async, zero-copy WebSocket parsing |
| Serialization | **FlatBuffers / Cap'n Proto** | Zero-copy deserialization for internal messages |
| In-process messaging | **Disruptor pattern** (ring buffer) | Lock-free, <100ns producer-consumer |

### 5.2 Supporting Services (Warm Path)

| Component | Technology | Rationale |
|---|---|---|
| API Gateway | **Envoy Proxy** | gRPC + HTTP, circuit breaking, rate limiting |
| Event Bus | **Kafka** (Redpanda for lower latency) | Durable event streaming, exactly-once semantics |
| Config Store | **etcd** | Distributed consensus, watch API |
| Task Queue | **NATS JetStream** | Lightweight, low-latency pub/sub |

### 5.3 Data Storage

| Store | Technology | Use Case |
|---|---|---|
| Hot State Cache | **Redis 7** (cluster mode) | Current positions, order state, book snapshots; <1ms reads |
| Time-Series | **TimescaleDB** | Trade history, OHLCV, inventory snapshots; SQL + hypertables |
| Analytics OLAP | **ClickHouse** | PnL reports, volume analysis, slippage metrics; columnar compression |
| Archive | **S3 + Parquet** | Full order book snapshots, raw tick data for backtesting |
| Secrets | **HashiCorp Vault** | API keys, private keys, certificates |

### 5.4 Infrastructure

| Component | Technology |
|---|---|
| Container Runtime | **Docker + Kubernetes** |
| CI/CD | **GitHub Actions + ArgoCD** |
| Monitoring | **Prometheus + Grafana** |
| Logging | **Loki + Promtail** (or Vector + ClickHouse) |
| Alerting | **Alertmanager + PagerDuty + Slack** |
| Tracing | **Jaeger / Tempo** |

### 5.5 Practical Starter Stack (Small Team)

For a 2-4 person team starting out, use this simplified stack before graduating to Rust:

| Component | Technology | Migrate To |
|---|---|---|
| Core Engine | **TypeScript (Bun runtime)** | Rust |
| Exchange Connectors | **TypeScript + ccxt** | Custom Rust connectors |
| Event Bus | **Redis Streams** | Kafka/Redpanda |
| Database | **PostgreSQL + TimescaleDB** | + ClickHouse |
| Cache | **Redis** | Redis Cluster |
| Dashboard | **React + TailwindCSS** | Same |
| Infra | **Docker Compose** | Kubernetes |

---

## 6. Data Storage Design

### 6.1 Schema: Orders

```sql
CREATE TABLE orders (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    exchange        TEXT NOT NULL,           -- 'bitmart', 'lbank', 'uniswap_v3'
    pair            TEXT NOT NULL,           -- 'L1X/USDT'
    strategy_id     TEXT NOT NULL,           -- 'mm_bitmart_l1x', 'arb_cross_l1x'
    side            TEXT NOT NULL,           -- 'buy', 'sell'
    order_type      TEXT NOT NULL,           -- 'limit', 'market', 'post_only'
    price           DECIMAL(20,8) NOT NULL,
    quantity        DECIMAL(20,8) NOT NULL,
    filled_qty      DECIMAL(20,8) DEFAULT 0,
    avg_fill_price  DECIMAL(20,8),
    status          TEXT NOT NULL,           -- 'pending','open','partial','filled','cancelled','rejected'
    exchange_oid    TEXT,                    -- exchange-side order ID
    client_oid      TEXT NOT NULL,           -- our client order ID
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    filled_at       TIMESTAMPTZ,
    latency_us      BIGINT,                 -- submission to ack latency in microseconds
    fees_usd        DECIMAL(20,8),
    is_maker        BOOLEAN,
    meta            JSONB                   -- strategy-specific metadata
);

-- Hypertable for TimescaleDB
SELECT create_hypertable('orders', 'created_at');
CREATE INDEX idx_orders_exchange_pair ON orders (exchange, pair, created_at DESC);
CREATE INDEX idx_orders_strategy ON orders (strategy_id, created_at DESC);
CREATE INDEX idx_orders_status ON orders (status) WHERE status IN ('pending', 'open', 'partial');
```

### 6.2 Schema: Inventory Snapshots

```sql
CREATE TABLE inventory_snapshots (
    time            TIMESTAMPTZ NOT NULL,
    exchange        TEXT NOT NULL,
    asset           TEXT NOT NULL,
    available       DECIMAL(20,8) NOT NULL,
    locked          DECIMAL(20,8) NOT NULL,
    total           DECIMAL(20,8) GENERATED ALWAYS AS (available + locked) STORED,
    usd_value       DECIMAL(20,8) NOT NULL,
    strategy_id     TEXT
);

SELECT create_hypertable('inventory_snapshots', 'time');
```

### 6.3 Schema: Market Data (for Backtesting)

```sql
CREATE TABLE orderbook_snapshots (
    time            TIMESTAMPTZ NOT NULL,
    exchange        TEXT NOT NULL,
    pair            TEXT NOT NULL,
    bids            JSONB NOT NULL,          -- top 20 levels
    asks            JSONB NOT NULL,
    mid_price       DECIMAL(20,8) NOT NULL,
    spread_bps      DECIMAL(10,4) NOT NULL,
    bid_depth_usd   DECIMAL(20,2),           -- total bid liquidity within 1%
    ask_depth_usd   DECIMAL(20,2)
);

SELECT create_hypertable('orderbook_snapshots', 'time');
-- Compress chunks older than 7 days
SELECT add_compression_policy('orderbook_snapshots', INTERVAL '7 days');
```

### 6.4 Schema: PnL

```sql
CREATE TABLE pnl_snapshots (
    time            TIMESTAMPTZ NOT NULL,
    strategy_id     TEXT NOT NULL,
    exchange        TEXT NOT NULL,
    pair            TEXT NOT NULL,
    realized_pnl    DECIMAL(20,8) NOT NULL,
    unrealized_pnl  DECIMAL(20,8) NOT NULL,
    total_pnl       DECIMAL(20,8) GENERATED ALWAYS AS (realized_pnl + unrealized_pnl) STORED,
    fees_paid       DECIMAL(20,8) NOT NULL,
    net_pnl         DECIMAL(20,8) GENERATED ALWAYS AS (realized_pnl + unrealized_pnl - fees_paid) STORED,
    volume_usd      DECIMAL(20,2),
    num_trades      INTEGER,
    inventory_qty   DECIMAL(20,8),
    inventory_usd   DECIMAL(20,8)
);

SELECT create_hypertable('pnl_snapshots', 'time');
```

### 6.5 Redis Key Structure (Hot State)

```
# Current positions
pos:{exchange}:{pair}           → { qty, avg_price, usd_value, last_updated }

# Open orders
orders:open:{exchange}:{pair}   → Sorted Set (score = price, value = order_id)
order:{order_id}                → Hash (full order object)

# Order book cache
book:{exchange}:{pair}          → { bids, asks, mid, spread, updated_us }

# Rate limit counters
ratelimit:{exchange}:orders     → Counter with TTL
ratelimit:{exchange}:cancels    → Counter with TTL

# Circuit breaker state
circuit:{exchange}:{pair}       → { state, tripped_at, reason, cooldown_until }

# Strategy state
strategy:{strategy_id}:state    → Hash (current spread, skew, vol estimate, etc.)
```

---

## 7. Strategy Engine Deep Dive

### 7.1 Avellaneda-Stoikov Market Making Model

The core quoting logic follows the Avellaneda-Stoikov framework adapted for crypto:

```
reservation_price = mid_price - inventory * gamma * volatility^2 * time_remaining
optimal_spread   = gamma * volatility^2 * time_remaining + (2/gamma) * ln(1 + gamma/k)

bid_price = reservation_price - optimal_spread / 2
ask_price = reservation_price + optimal_spread / 2
```

Where:
- `gamma` = risk aversion parameter (higher = wider spreads)
- `volatility` = estimated short-term vol
- `inventory` = current position (positive = long)
- `time_remaining` = fraction of trading session remaining
- `k` = order arrival intensity parameter

### 7.2 Spread Components

```
final_spread = base_spread + inventory_adjustment + volatility_premium + adverse_selection

Where:
  base_spread        = max(min_spread, fee_tier * 2 + min_profit_bps)
  inventory_adj      = skew_factor * (position / max_position) * base_spread
  volatility_premium = vol_multiplier * realized_vol_5m / avg_vol_1h
  adverse_selection  = toxicity_score * base_spread
```

### 7.3 Order Sizing

```
base_size     = daily_volume_target / (seconds_in_day / avg_interval) / mid_price
skewed_size   = base_size * (1 + side_bias)    // larger on reducing side
capped_size   = min(skewed_size, max_order_size, available_balance * 0.95)
final_size    = round_to_lot(max(capped_size, min_order_size))
```

### 7.4 Volatility Estimation

```
# Parkinson estimator (uses high/low, more efficient than close-close)
parkinson_vol = sqrt(1 / (4 * N * ln(2)) * sum((ln(high/low))^2))

# Exponentially weighted moving vol
ewma_vol = sqrt(lambda * prev_vol^2 + (1 - lambda) * return^2)
           where lambda = 0.94 (RiskMetrics standard)

# Use the max of multiple estimators for safety
vol_estimate = max(parkinson_5m, ewma_1m, realized_30s) * annualization_factor
```

---

## 8. Risk Management Engine

### 8.1 Pre-Trade Checks (Every Order)

```
function validateOrder(order, state):
    // 1. Position limit
    new_position = state.position + (order.side == 'buy' ? order.qty : -order.qty)
    REJECT if abs(new_position * mid_price) > MAX_POSITION_USD

    // 2. Open order limit
    REJECT if state.open_orders_count >= MAX_OPEN_ORDERS

    // 3. Rate limit
    REJECT if state.orders_last_second >= EXCHANGE_RATE_LIMIT * 0.8

    // 4. Price sanity
    deviation = abs(order.price - mid_price) / mid_price
    REJECT if deviation > MAX_PRICE_DEVIATION_PCT    // e.g., 5%

    // 5. Balance check
    required = order.side == 'buy' ? order.price * order.qty : order.qty
    REJECT if required > state.available_balance * 0.95

    // 6. Circuit breaker
    REJECT if circuit_breaker.is_tripped(order.exchange, order.pair)

    // 7. Max drawdown
    REJECT if state.session_pnl < -MAX_LOSS_PER_SESSION

    // 8. Stale data check
    REJECT if state.book_age_ms > MAX_BOOK_STALENESS_MS

    APPROVE
```

### 8.2 Circuit Breaker Triggers

| Trigger | Threshold | Action |
|---|---|---|
| Rapid loss | > $500 in 60 seconds | Cancel all, pause 60s |
| Consecutive fills on same side | > 5 buys or 5 sells in a row | Widen spread 3x, alert |
| Latency spike | > 2000ms exchange RTT | Cancel all, switch to passive |
| Exchange error rate | > 20% failed orders in 30s | Cancel all, pause 120s |
| Stale market data | > 3s without update | Cancel all, reconnect |
| Flash crash/spike | > 5% price move in 10s | Cancel all, pause 300s |
| Inventory age | Position held > 5 min | Force reduce at market |

### 8.3 Kill Switch

The kill switch is a **hardware-level safety mechanism**:

```
Kill Switch Activation:
  1. Cancel ALL open orders on ALL exchanges (parallel)
  2. Set all strategies to HALTED
  3. Persist halt state to Redis + disk
  4. Send PagerDuty critical alert
  5. Require manual restart with 2FA confirmation

Kill Switch Triggers:
  - Manual button on dashboard
  - API call with auth token
  - Automated: daily loss > MAX_DAILY_LOSS
  - Automated: total exposure > MAX_TOTAL_EXPOSURE
  - Watchdog: if heartbeat missed for > 30 seconds
```

---

## 9. Execution Engine

### 9.1 Order Placement Flow

```
Strategy Decision
       │
       ▼
Pre-Trade Risk Check ──── REJECT → Log + Alert
       │
       │ PASS
       ▼
Generate Client Order ID (UUID v7 — time-sortable)
       │
       ▼
Record in Order Manager (status: PENDING)
       │
       ▼
Exchange Connector: Submit Order
       │
       ├── Success → status: OPEN, record exchange_oid
       │
       ├── Timeout → Retry (max 2x) with new client_oid
       │                │
       │                └── Still timeout → Cancel original, alert
       │
       ├── Rate Limited → Queue with backoff, retry in 100ms
       │
       └── Rejected → Log reason, notify strategy to recalculate
```

### 9.2 Quote Update Strategy

```
On every book update (or every 100ms, whichever is slower):
  1. Strategy calculates new bid/ask
  2. Compare with existing open orders
  3. If price delta > tick_size:
       - CEX with amend support: AMEND existing order
       - CEX without amend: CANCEL + NEW (atomic if possible)
       - DEX: Build new transaction only if gas-justified
  4. If price delta <= tick_size:
       - Skip (avoid unnecessary API calls)
```

### 9.3 Smart Retry Logic

```
retry_config = {
    max_retries:         3,
    base_delay_ms:       50,
    max_delay_ms:        2000,
    backoff_multiplier:  2.0,
    jitter_factor:       0.3,     // +/- 30% randomization

    // Retry only transient errors
    retryable_errors: [
        'TIMEOUT',
        'RATE_LIMITED',
        'INTERNAL_ERROR',
        'SERVICE_UNAVAILABLE'
    ],

    // Never retry these
    non_retryable_errors: [
        'INSUFFICIENT_BALANCE',
        'INVALID_PRICE',
        'PAIR_SUSPENDED',
        'ACCOUNT_FROZEN'
    ]
}
```

---

## 10. On-Chain Execution (DEX)

### 10.1 Architecture

```
┌──────────────────────────────────────────────────────┐
│                  ON-CHAIN ENGINE                     │
│                                                      │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────┐  │
│  │ RPC Pool    │  │ Tx Builder   │  │ Mempool    │  │
│  │             │  │              │  │ Monitor    │  │
│  │ Alchemy ×2  │  │ ABI Encoder  │  │            │  │
│  │ QuickNode×2 │  │ Gas Estimator│  │ Pending Tx │  │
│  │ Own Node ×1 │  │ Nonce Mgr    │  │ Analysis   │  │
│  └──────┬──────┘  └──────┬───────┘  └─────┬──────┘  │
│         │                │                │          │
│         ▼                ▼                ▼          │
│  ┌────────────────────────────────────────────────┐  │
│  │            MEV Protection Layer                │  │
│  │                                                │  │
│  │  Flashbots Protect  │  MEV Blocker  │  Private │  │
│  │  (Ethereum)         │  (Multi-chain) │  Mempool│  │
│  └────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────┘
```

### 10.2 Gas Optimization

```
gas_strategy:
  // EIP-1559 (Ethereum, Polygon, etc.)
  max_fee_per_gas:       base_fee * 1.25 + priority_fee
  max_priority_fee:      percentile_70(recent_tips)       // not too aggressive
  gas_limit:             simulated_gas * 1.15              // 15% buffer

  // Time-sensitive trades (arb)
  max_fee_per_gas:       base_fee * 2.0 + priority_fee_99th
  max_priority_fee:      priority_fee_99th_percentile

  // Abort conditions
  abort_if_gas_usd > expected_profit * 0.5
  abort_if_base_fee > 200 gwei                            // congestion too high
```

### 10.3 DEX-Specific Patterns

```
Uniswap V3/V4:
  - Use exactInputSingle for simple swaps
  - Set slippage tolerance: 0.3% for stable pairs, 1% for volatile
  - Use Permit2 for gasless approvals
  - Monitor pool liquidity depth before sizing

Vertex Protocol:
  - Use slow-mode orders for non-urgent
  - Use fast-mode for time-sensitive (higher fee)
  - Track sequencer health

Jupiter (Solana):
  - Use versioned transactions
  - Priority fees via compute budget instruction
  - Jito bundles for MEV protection on Solana
```

---

## 11. Multi-Exchange Arbitrage

### 11.1 Detection Logic

```
function detectArbitrage(books: Map<Exchange, OrderBook>):
    for each pair of exchanges (A, B):
        // Can we buy on A and sell on B?
        buy_price  = books[A].best_ask
        sell_price = books[B].best_bid

        gross_profit_bps = (sell_price - buy_price) / buy_price * 10000

        // Account for fees
        net_profit_bps = gross_profit_bps - fee_A_taker_bps - fee_B_taker_bps

        // Account for estimated slippage
        net_profit_bps -= estimated_slippage_bps(size, books[A], books[B])

        if net_profit_bps > MIN_ARB_PROFIT_BPS:     // e.g., 5 bps
            return ArbSignal(
                buy_exchange: A,
                sell_exchange: B,
                size: calculate_optimal_size(books[A], books[B]),
                expected_profit: net_profit_bps
            )

    // Check reverse direction too
    // ...
```

### 11.2 Execution Strategy

```
Simultaneous Leg Execution:
  1. Pre-validate both legs pass risk checks
  2. Submit BOTH orders concurrently (Promise.all / tokio::join)
  3. Wait for fills with timeout (5 seconds)
  4. Handle partial fills:
     - Both filled → book profit
     - One filled, one missed → immediately market-close the open leg
     - Neither filled → no action needed
  5. Log arb result with actual vs expected profit
```

---

## 12. Latency Optimization

### 12.1 Network Level

```
Technique                          Expected Impact
──────────────────────────────────────────────────────
Co-locate servers near exchange    -20 to -50ms RTT
  (AWS Tokyo for BitMart,
   AWS Singapore for LBank)
Use kernel bypass (DPDK/io_uring)  -0.5ms per syscall
TCP tuning (TCP_NODELAY,           -1 to -5ms
  SO_KEEPALIVE, buffer sizes)
Persistent WebSocket connections   -50ms (no TLS handshake)
DNS pre-resolution + caching       -5 to -20ms
HTTP/2 multiplexing for REST       -10 to -30ms
Pre-warmed connection pools        -30ms (no TCP handshake)
```

### 12.2 Application Level

```
Technique                          Expected Impact
──────────────────────────────────────────────────────
In-process hot path (no IPC)       -1 to -5ms
Lock-free data structures          -0.1ms per contention
Pre-allocated memory pools         -0.05ms (no malloc)
Zero-copy serialization            -0.1ms per message
CPU pinning (isolcpus + taskset)   -0.5ms jitter reduction
Avoid GC pauses (Rust/C++)         -10ms spikes eliminated
Batch Redis operations (pipeline)  -2ms per batch
Pre-computed order templates       -0.1ms per order
```

### 12.3 Latency Budget (Target)

```
Component                    Budget
────────────────────────────────────
Book update → Strategy:      < 0.1ms
Strategy computation:        < 0.5ms
Risk check:                  < 0.1ms
Order serialization:         < 0.1ms
Network to exchange:         < 5ms (co-located)
Exchange processing:         < 5ms (external)
────────────────────────────────────
Total (internal):            < 1ms
Total (end-to-end):          < 10ms
```

---

## 13. Fault Tolerance & Failover

### 13.1 Failure Modes & Recovery

```
┌──────────────────────┬─────────────────────────────────────────────────────┐
│ Failure              │ Recovery Strategy                                   │
├──────────────────────┼─────────────────────────────────────────────────────┤
│ Exchange WS drop     │ Auto-reconnect (exp backoff); stale flag on book;  │
│                      │ cancel orders if stale > 3s                        │
│                      │                                                     │
│ Exchange REST fail   │ Retry transient errors; circuit breaker on 5+      │
│                      │ consecutive failures; switch to backup endpoint    │
│                      │                                                     │
│ Database down        │ Queue writes in-memory (bounded buffer 10K items); │
│                      │ critical state in Redis; flush queue on reconnect  │
│                      │                                                     │
│ Redis down           │ Fall back to local in-memory cache; refuse new     │
│                      │ orders until Redis recovers (position uncertain)   │
│                      │                                                     │
│ Strategy crash       │ Watchdog process restarts within 2s;               │
│                      │ orphaned orders cancelled on startup               │
│                      │                                                     │
│ Full process crash   │ Systemd/K8s restarts; startup procedure:           │
│                      │ 1. Cancel all open orders                          │
│                      │ 2. Reconcile positions from exchange               │
│                      │ 3. Resume only after clean state confirmed         │
│                      │                                                     │
│ Network partition    │ Detect via heartbeat; safe mode (cancel all);      │
│                      │ do NOT assume anything about position              │
│                      │                                                     │
│ RPC node down (DEX)  │ Automatic failover to next RPC in pool;           │
│                      │ health check every 10s; remove unhealthy nodes    │
└──────────────────────┴─────────────────────────────────────────────────────┘
```

### 13.2 Startup Reconciliation

```
On startup / restart:
  1. Connect to ALL exchanges
  2. Fetch open orders → cancel ALL (clean slate)
  3. Fetch balances → update Redis position state
  4. Fetch recent fills (last 5 min) → reconcile with local DB
  5. Compare exchange position vs local state → alert if mismatch
  6. ONLY after reconciliation passes → enable strategy
```

### 13.3 Watchdog Process

```
Separate process (not in main engine):
  - Pings main engine heartbeat every 5s
  - If 3 consecutive misses:
      1. Kill main process
      2. Cancel all orders via exchange API directly
      3. Alert team
      4. Restart main process
  - Also monitors: CPU > 90%, Memory > 80%, Disk > 90%
```

---

## 14. Horizontal Scaling

### 14.1 Scaling Model

```
                    ┌─────────────────────────┐
                    │     Load Balancer        │
                    │   (Strategy Router)      │
                    └─────┬─────┬─────┬───────┘
                          │     │     │
               ┌──────────┘     │     └──────────┐
               │                │                │
        ┌──────▼──────┐ ┌──────▼──────┐ ┌───────▼─────┐
        │ Instance 1  │ │ Instance 2  │ │ Instance 3  │
        │ BitMart     │ │ LBank       │ │ DEX Pool    │
        │ L1X/USDT    │ │ L1X/USDT    │ │ L1X/USDT    │
        │ BTC/USDT    │ │ BTC/USDT    │ │ ETH/USDT    │
        └─────────────┘ └─────────────┘ └─────────────┘
```

**Scaling axes:**
1. **By exchange** — one instance per exchange (simplest, start here)
2. **By pair** — one instance per trading pair per exchange
3. **By strategy** — separate MM, arb, grid into independent processes

**Shared state (Redis) ensures:**
- Cross-instance position aggregation
- Global risk limits enforced
- No double-counting exposure

### 14.2 Partition Strategy

```
Rule: One pair+exchange = exactly one writer (no split-brain)

Assignment via:
  - Static config (simplest, good for <20 pairs)
  - Consul/etcd leader election (for dynamic scaling)
  - Never: multiple writers for same pair+exchange
```

---

## 15. Backtesting & Simulation

### 15.1 Architecture

```
┌──────────────────────────────────────────────────────────┐
│                 BACKTESTING FRAMEWORK                    │
│                                                          │
│  ┌───────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │ Data      │  │ Simulation   │  │ Analysis         │  │
│  │ Replayer  │  │ Engine       │  │ Engine           │  │
│  │           │  │              │  │                  │  │
│  │ Parquet   │  │ Fake         │  │ PnL curves       │  │
│  │ → Event   │  │ Exchange     │  │ Sharpe ratio     │  │
│  │ Stream    │  │ (order       │  │ Max drawdown     │  │
│  │           │  │  matching,   │  │ Fill rate        │  │
│  │ Preserves │  │  latency     │  │ Inventory stats  │  │
│  │ timestamp │  │  simulation) │  │ Slippage analysis│  │
│  │ ordering  │  │              │  │                  │  │
│  └───────────┘  └──────────────┘  └──────────────────┘  │
└──────────────────────────────────────────────────────────┘
```

### 15.2 Simulation Exchange

The backtester uses a `FakeExchange` that implements the same `ExchangeConnector` interface:

```
FakeExchange:
  - Maintains simulated order book (replayed from data)
  - Matches limit orders when price crosses
  - Simulates latency (configurable: 0ms for fast, 50ms for realistic)
  - Simulates partial fills (probability-based)
  - Simulates queue position (time priority)
  - Tracks simulated balances and positions
  - Returns same response types as real exchange
```

### 15.3 Key Backtesting Metrics

```
Core Metrics:
  - Net PnL (after fees)
  - Sharpe Ratio (annualized)
  - Max Drawdown (peak-to-trough)
  - Calmar Ratio (annualized return / max drawdown)
  - Win Rate (% of profitable trades)
  - Average Trade PnL
  - Inventory Half-Life (how fast inventory mean-reverts)
  - Fill Rate (% of quotes that get filled)
  - Adverse Selection (avg price move against us after fill)

Data Requirements (minimum 30 days):
  - L2 order book snapshots (100ms intervals)
  - Trade ticks (every trade)
  - Funding rates (8h for perps)
```

---

## 16. Monitoring, Logging & Alerting

### 16.1 Metrics to Track

```
Trading Metrics (Prometheus gauges/counters):
  mm_position_qty{exchange, pair}
  mm_position_usd{exchange, pair}
  mm_pnl_realized_usd{exchange, pair, strategy}
  mm_pnl_unrealized_usd{exchange, pair, strategy}
  mm_spread_bps{exchange, pair}
  mm_volume_usd_total{exchange, pair, side}
  mm_order_count_total{exchange, pair, status}
  mm_fill_rate{exchange, pair}

Latency Metrics (histograms):
  mm_order_latency_ms{exchange, quantile}           // p50, p95, p99
  mm_book_update_latency_ms{exchange}
  mm_strategy_compute_latency_us{}
  mm_ws_message_latency_ms{exchange}

System Metrics:
  mm_ws_reconnect_count{exchange}
  mm_api_error_rate{exchange, endpoint}
  mm_redis_latency_ms{}
  mm_db_write_queue_size{}
  mm_circuit_breaker_state{exchange, pair}           // 0=closed, 1=open
```

### 16.2 Alert Rules

```yaml
# alerts.yml
groups:
  - name: market_making_critical
    rules:
      - alert: HighDrawdown
        expr: mm_pnl_realized_usd + mm_pnl_unrealized_usd < -1000
        for: 1m
        labels: { severity: critical }
        annotations:
          summary: "Drawdown exceeds $1000"

      - alert: PositionLimitBreach
        expr: abs(mm_position_usd) > 40000
        for: 30s
        labels: { severity: critical }

      - alert: ExchangeDisconnected
        expr: mm_ws_reconnect_count > 3
        for: 2m
        labels: { severity: warning }

      - alert: HighLatency
        expr: histogram_quantile(0.99, mm_order_latency_ms) > 2000
        for: 1m
        labels: { severity: warning }

      - alert: CircuitBreakerOpen
        expr: mm_circuit_breaker_state == 1
        for: 0s
        labels: { severity: critical }

      - alert: StaleOrderBook
        expr: time() - mm_last_book_update_timestamp > 5
        for: 0s
        labels: { severity: critical }
```

### 16.3 Grafana Dashboard Layout

```
Row 1: Overview
  [Total PnL (24h)] [Net Position] [Active Orders] [Circuit Breaker Status]

Row 2: PnL
  [PnL Curve (time series)] [PnL by Exchange (bar)] [PnL by Strategy (pie)]

Row 3: Trading Activity
  [Volume (stacked bar: buy/sell)] [Trade Count] [Fill Rate %] [Spread (bps)]

Row 4: Risk
  [Position vs Limit] [Drawdown Chart] [Inventory Age Heatmap]

Row 5: Latency
  [Order Latency p50/p95/p99] [Book Update Latency] [WS Reconnect Events]

Row 6: System
  [CPU/Memory] [Redis Latency] [DB Write Queue] [API Error Rate]
```

---

## 17. Security

### 17.1 API Key Management

```
NEVER:
  - Hardcode API keys in source code
  - Store keys in environment variables on shared machines
  - Log API keys or secrets
  - Store keys in plain text config files
  - Commit keys to git (even in .env files)

DO:
  - Use HashiCorp Vault (or AWS Secrets Manager) for all secrets
  - Rotate keys on a schedule (every 30 days minimum)
  - Use IP whitelisting on ALL exchange API keys
  - Enable withdrawal whitelist on ALL exchange accounts
  - Use sub-accounts with minimum required permissions
  - Separate read-only keys (market data) from trade-enabled keys
```

### 17.2 Key Permission Matrix

```
┌─────────────────────┬──────┬───────┬──────────┬──────────┐
│ Component           │ Read │ Trade │ Withdraw │ Transfer │
├─────────────────────┼──────┼───────┼──────────┼──────────┤
│ Market Data Service │  Y   │   N   │    N     │    N     │
│ Strategy Engine     │  Y   │   N   │    N     │    N     │
│ Execution Engine    │  Y   │   Y   │    N     │    N     │
│ Rebalancer          │  Y   │   N   │    N     │    Y     │
│ Dashboard           │  Y   │   N   │    N     │    N     │
│ NOTHING automated   │  -   │   -   │    N     │    -     │
└─────────────────────┴──────┴───────┴──────────┴──────────┘

Withdrawals = ALWAYS manual, ALWAYS with 2FA
```

### 17.3 Smart Contract Security (DEX)

```
- Approve exact amounts (never unlimited approval)
- Use Permit2 pattern where supported
- Verify contract addresses against a hardcoded whitelist
- Simulate every transaction before submission (eth_call)
- Set strict slippage limits
- Monitor for contract upgrades/proxy changes
- Never interact with unverified contracts
- Use multisig for large value operations
```

### 17.4 Infrastructure Security

```
- All inter-service communication over mTLS
- Network segmentation: trading engine in private subnet
- No SSH access to production; use bastion host with MFA
- Immutable deployments (no manual changes to running containers)
- Audit log for all config changes
- Encrypt data at rest (database, S3)
- Regular penetration testing
```

---

## 18. Strategy Execution Loop (Pseudo-Code)

```python
# ═══════════════════════════════════════════════════════════════
# MAIN STRATEGY LOOP — This is the core of the market maker
# ═══════════════════════════════════════════════════════════════

class MarketMaker:
    def __init__(self, config, exchange, risk_engine, executor):
        self.config = config
        self.exchange = exchange
        self.risk = risk_engine
        self.executor = executor

        # State
        self.position = 0.0
        self.open_orders = {}          # client_oid -> Order
        self.last_book = None
        self.vol_estimator = EWMAVolatility(lambda_=0.94)
        self.pnl = PnLTracker()

    # ─── EVENT: Order Book Update ────────────────────────────
    async def on_book_update(self, book: OrderBook):
        self.last_book = book

        # Skip if book is crossed (exchange issue)
        if book.best_bid >= book.best_ask:
            log.warn("Crossed book detected, skipping")
            return

        # Update volatility estimate
        self.vol_estimator.update(book.mid_price)

        # Generate new quotes
        quotes = self.calculate_quotes(book)

        # Risk check
        approved_quotes = []
        for quote in quotes:
            decision = self.risk.validate(quote, self.position)
            if decision.approved:
                approved_quotes.append(quote)
            else:
                log.info(f"Risk rejected: {decision.reason}")

        # Execute: update orders on exchange
        await self.update_orders(approved_quotes)

    # ─── CORE: Quote Calculation ─────────────────────────────
    def calculate_quotes(self, book: OrderBook) -> list[Quote]:
        mid = book.mid_price
        vol = self.vol_estimator.current()
        inv = self.position
        max_inv = self.config.max_position_qty

        # ── Reservation Price (Avellaneda-Stoikov) ──
        gamma = self.config.risk_aversion            # e.g., 0.1
        T = self.config.time_horizon_seconds          # e.g., 300
        reservation = mid - inv * gamma * (vol ** 2) * T

        # ── Optimal Spread ──
        k = self.config.order_intensity               # e.g., 1.5
        base_spread = gamma * (vol ** 2) * T + (2 / gamma) * math.log(1 + gamma / k)

        # ── Inventory Skew ──
        # Shift quotes to reduce inventory
        inventory_ratio = inv / max_inv               # -1 to +1
        skew = inventory_ratio * self.config.skew_factor * base_spread

        # ── Floor Spread ──
        min_spread = self.config.min_spread_bps / 10000 * mid
        fee_spread = 2 * self.config.taker_fee_bps / 10000 * mid
        effective_spread = max(base_spread, min_spread, fee_spread)

        # ── Final Prices ──
        bid_price = reservation - effective_spread / 2 - skew
        ask_price = reservation + effective_spread / 2 - skew

        # ── Snap to tick size ──
        bid_price = floor_to_tick(bid_price, self.config.tick_size)
        ask_price = ceil_to_tick(ask_price, self.config.tick_size)

        # ── Order Sizing ──
        base_size = self.config.base_order_size
        bid_size = base_size * (1 + max(0, -inventory_ratio))  # larger bid when short
        ask_size = base_size * (1 + max(0, inventory_ratio))   # larger ask when long

        bid_size = clamp(bid_size, self.config.min_size, self.config.max_size)
        ask_size = clamp(ask_size, self.config.min_size, self.config.max_size)

        # ── Hard Limits ──
        bid_price = max(bid_price, self.config.hard_floor)
        ask_price = min(ask_price, self.config.hard_ceiling)

        # Don't quote if we'd breach position limits
        quotes = []
        if abs(inv + bid_size) * mid <= self.config.max_position_usd:
            quotes.append(Quote(side='buy', price=bid_price, size=bid_size))
        if abs(inv - ask_size) * mid <= self.config.max_position_usd:
            quotes.append(Quote(side='sell', price=ask_price, size=ask_size))

        return quotes

    # ─── EXECUTION: Update Orders ────────────────────────────
    async def update_orders(self, target_quotes: list[Quote]):
        current_bids = {oid: o for oid, o in self.open_orders.items() if o.side == 'buy'}
        current_asks = {oid: o for oid, o in self.open_orders.items() if o.side == 'sell'}

        target_bid = next((q for q in target_quotes if q.side == 'buy'), None)
        target_ask = next((q for q in target_quotes if q.side == 'sell'), None)

        tasks = []

        # Update or place bid
        if target_bid:
            existing_bid = next(iter(current_bids.values()), None)
            if existing_bid and abs(existing_bid.price - target_bid.price) > self.config.tick_size:
                tasks.append(self.executor.amend_or_replace(existing_bid, target_bid))
            elif not existing_bid:
                tasks.append(self.executor.place(target_bid))
        else:
            # Cancel all bids (risk doesn't allow)
            for oid in current_bids:
                tasks.append(self.executor.cancel(oid))

        # Update or place ask (same logic)
        if target_ask:
            existing_ask = next(iter(current_asks.values()), None)
            if existing_ask and abs(existing_ask.price - target_ask.price) > self.config.tick_size:
                tasks.append(self.executor.amend_or_replace(existing_ask, target_ask))
            elif not existing_ask:
                tasks.append(self.executor.place(target_ask))
        else:
            for oid in current_asks:
                tasks.append(self.executor.cancel(oid))

        # Execute all order operations concurrently
        await asyncio.gather(*tasks, return_exceptions=True)

    # ─── EVENT: Fill Received ────────────────────────────────
    async def on_fill(self, fill: Fill):
        # Update position
        delta = fill.qty if fill.side == 'buy' else -fill.qty
        self.position += delta

        # Update PnL
        self.pnl.record_fill(fill)

        # Remove filled order from tracking
        if fill.client_oid in self.open_orders:
            del self.open_orders[fill.client_oid]

        # Log
        log.info(
            f"FILL {fill.side} {fill.qty} @ {fill.price} | "
            f"Position: {self.position} | PnL: {self.pnl.net():.2f}"
        )

        # Immediately recalculate quotes (position changed)
        if self.last_book:
            await self.on_book_update(self.last_book)

        # Publish to Kafka for analytics
        await kafka.publish('orders.fills', fill.to_dict())


# ═══════════════════════════════════════════════════════════════
# ARBITRAGE STRATEGY
# ═══════════════════════════════════════════════════════════════

class CrossExchangeArbitrage:
    def __init__(self, exchange_a, exchange_b, risk_engine, config):
        self.ex_a = exchange_a
        self.ex_b = exchange_b
        self.risk = risk_engine
        self.config = config
        self.books = {}  # exchange -> OrderBook

    async def on_book_update(self, exchange: str, book: OrderBook):
        self.books[exchange] = book

        if len(self.books) < 2:
            return  # Need both books

        await self.check_arbitrage()

    async def check_arbitrage(self):
        book_a = self.books[self.ex_a.name]
        book_b = self.books[self.ex_b.name]

        # Direction 1: Buy A, Sell B
        spread_ab = (book_b.best_bid - book_a.best_ask) / book_a.best_ask * 10000  # bps
        # Direction 2: Buy B, Sell A
        spread_ba = (book_a.best_bid - book_b.best_ask) / book_b.best_ask * 10000

        fee_cost = self.config.fee_a_bps + self.config.fee_b_bps  # total round-trip fees

        # Check Direction 1
        if spread_ab > fee_cost + self.config.min_profit_bps:
            size = self.calculate_arb_size(book_a.asks, book_b.bids)
            if self.risk.validate_arb(size, self.ex_a, self.ex_b):
                await self.execute_arb(
                    buy_exchange=self.ex_a, buy_price=book_a.best_ask,
                    sell_exchange=self.ex_b, sell_price=book_b.best_bid,
                    size=size, expected_profit_bps=spread_ab - fee_cost
                )

        # Check Direction 2
        elif spread_ba > fee_cost + self.config.min_profit_bps:
            size = self.calculate_arb_size(book_b.asks, book_a.bids)
            if self.risk.validate_arb(size, self.ex_b, self.ex_a):
                await self.execute_arb(
                    buy_exchange=self.ex_b, buy_price=book_b.best_ask,
                    sell_exchange=self.ex_a, sell_price=book_a.best_bid,
                    size=size, expected_profit_bps=spread_ba - fee_cost
                )

    async def execute_arb(self, buy_exchange, buy_price, sell_exchange, sell_price, size, expected_profit_bps):
        log.info(f"ARB DETECTED: buy {buy_exchange.name} @ {buy_price}, "
                 f"sell {sell_exchange.name} @ {sell_price}, "
                 f"size={size}, expected={expected_profit_bps:.1f}bps")

        # Execute BOTH legs simultaneously
        buy_task = buy_exchange.place_order(
            side='buy', price=buy_price, size=size, type='limit'
        )
        sell_task = sell_exchange.place_order(
            side='sell', price=sell_price, size=size, type='limit'
        )

        results = await asyncio.gather(buy_task, sell_task, return_exceptions=True)

        # Handle results (partial fills, failures, etc.)
        await self.reconcile_arb_legs(results, buy_exchange, sell_exchange, size)
```

---

## 19. Step-by-Step Implementation Roadmap

### Phase 0: Foundation (Week 1-2)

```
Goal: Project setup, clean architecture, CI/CD

Tasks:
  [x] Initialize monorepo with proper structure (see below)
  [x] Set up TypeScript + Bun (or Node 20+)
  [x] Set up PostgreSQL + TimescaleDB (Docker)
  [x] Set up Redis (Docker)
  [x] Set up basic CI (lint, typecheck, test on push)
  [x] Set up .env management (dotenv + validation)
  [x] Define unified interfaces (ExchangeConnector, OrderBook, Order, etc.)
  [x] Write config schema with validation (Zod)

Monorepo Structure:
  market-maker/
  ├── packages/
  │   ├── core/              # Shared types, interfaces, utilities
  │   │   ├── src/
  │   │   │   ├── types/     # OrderBook, Order, Position, Fill, etc.
  │   │   │   ├── utils/     # Math helpers, time utils, logging
  │   │   │   └── config/    # Config schema + validation
  │   │   └── package.json
  │   │
  │   ├── connectors/        # Exchange connectors
  │   │   ├── src/
  │   │   │   ├── base.ts    # Abstract ExchangeConnector
  │   │   │   ├── bitmart/
  │   │   │   ├── lbank/
  │   │   │   ├── binance/
  │   │   │   └── dex/
  │   │   └── package.json
  │   │
  │   ├── strategy/          # Strategy engine
  │   │   ├── src/
  │   │   │   ├── market-maker.ts
  │   │   │   ├── arbitrage.ts
  │   │   │   ├── grid.ts
  │   │   │   ├── volatility.ts
  │   │   │   └── spread.ts
  │   │   └── package.json
  │   │
  │   ├── risk/              # Risk management
  │   │   ├── src/
  │   │   │   ├── validator.ts
  │   │   │   ├── circuit-breaker.ts
  │   │   │   ├── position-monitor.ts
  │   │   │   └── pnl-tracker.ts
  │   │   └── package.json
  │   │
  │   ├── execution/         # Execution engine
  │   │   ├── src/
  │   │   │   ├── order-manager.ts
  │   │   │   ├── fill-tracker.ts
  │   │   │   └── retry.ts
  │   │   └── package.json
  │   │
  │   ├── data/              # Market data ingestion
  │   │   ├── src/
  │   │   │   ├── ws-manager.ts
  │   │   │   ├── book-builder.ts
  │   │   │   └── normalizer.ts
  │   │   └── package.json
  │   │
  │   ├── storage/           # Database + Redis layer
  │   │   ├── src/
  │   │   │   ├── postgres.ts
  │   │   │   ├── redis.ts
  │   │   │   ├── migrations/
  │   │   │   └── repositories/
  │   │   └── package.json
  │   │
  │   ├── dashboard/         # React dashboard
  │   │   └── ...
  │   │
  │   └── backtester/        # Backtesting framework
  │       └── ...
  │
  ├── apps/
  │   ├── bot/               # Main trading bot entrypoint
  │   │   └── src/main.ts
  │   ├── api/               # Dashboard API server
  │   │   └── src/main.ts
  │   └── data-recorder/     # Market data recording for backtesting
  │       └── src/main.ts
  │
  ├── docker-compose.yml
  ├── turbo.json             # Turborepo config
  ├── package.json
  └── tsconfig.base.json
```

### Phase 1: Exchange Connectors + Market Data (Week 3-4)

```
Goal: Reliable data from BitMart and LBank with unified interface

Tasks:
  [ ] Implement ExchangeConnector interface for BitMart
      - WebSocket: order book stream, trade stream
      - REST: place/cancel orders, get balances, get open orders
      - Reconnection with exponential backoff
      - Sequence number tracking for order book integrity
  [ ] Implement ExchangeConnector interface for LBank (same interface)
  [ ] Build OrderBookBuilder (handles snapshots + deltas)
  [ ] Build normalizer (exchange format → internal schema)
  [ ] Add heartbeat monitoring (detect stale connections)
  [ ] Write integration tests (connect to testnet / sandbox)
  [ ] Start recording market data to TimescaleDB (for backtesting later)

Deliverable: Can connect to both exchanges, maintain accurate local
order books, and place/cancel orders via unified interface.
```

### Phase 2: Risk Engine + Execution Engine (Week 5-6)

```
Goal: Orders can only be placed through risk-validated execution pipeline

Tasks:
  [ ] Build pre-trade validator (position limits, balance checks, rate limits)
  [ ] Build circuit breaker (loss limits, latency spikes, error rates)
  [ ] Build order manager (lifecycle tracking, fill reconciliation)
  [ ] Build smart retry with backoff
  [ ] Build kill switch (cancel all orders, halt strategies)
  [ ] Implement position tracking in Redis
  [ ] Implement PnL tracker (realized + unrealized)
  [ ] Write unit tests for risk rules
  [ ] Write integration test: order lifecycle from placement to fill

Deliverable: Can place orders through a risk-checked pipeline with
full lifecycle tracking. Kill switch tested and working.
```

### Phase 3: Strategy Engine — Market Making (Week 7-9)

```
Goal: Automated quoting with proper spread calculation and inventory management

Tasks:
  [ ] Implement volatility estimator (EWMA + Parkinson)
  [ ] Implement Avellaneda-Stoikov spread model
  [ ] Implement inventory skew
  [ ] Build quote generator (bid/ask with sizing)
  [ ] Implement quote update logic (amend vs cancel/replace)
  [ ] Implement hard price limits (floor/ceiling)
  [ ] Add volume pacing (target daily volume)
  [ ] Wire everything: book update → strategy → risk → execution
  [ ] Test on exchange sandbox / testnet with small amounts
  [ ] Deploy dry-run mode (log what would happen without real orders)

Deliverable: Bot runs on one exchange, one pair, quoting continuously
with proper risk management. Dry-run validated.
```

### Phase 4: Dashboard + Monitoring (Week 10-11)

```
Goal: Real-time visibility into trading activity and risk metrics

Tasks:
  [ ] Build REST API (replace current Server.js with proper endpoints)
  [ ] Build React dashboard (replace current index.html)
      - Real-time PnL chart
      - Position monitor
      - Order book visualization
      - Trade log
      - Risk dashboard (circuit breaker status, limits)
      - Config editor
      - Kill switch button
  [ ] Set up Prometheus metrics exporter
  [ ] Set up Grafana dashboards
  [ ] Set up alerting (PagerDuty/Slack)
  [ ] Set up structured logging (JSON logs → Loki)

Deliverable: Full observability. Team can monitor and control
the bot from a dashboard.
```

### Phase 5: Grid Strategy + Multi-Strategy (Week 12-13)

```
Goal: Run multiple strategies simultaneously on the same pair

Tasks:
  [ ] Port grid manager logic to new architecture
  [ ] Implement strategy selector / router
  [ ] Ensure risk engine aggregates across strategies
  [ ] Test: MM + Grid running simultaneously without conflict
  [ ] Add per-strategy PnL attribution

Deliverable: Multiple strategies running concurrently with
shared risk management.
```

### Phase 6: Cross-Exchange Arbitrage (Week 14-16)

```
Goal: Detect and execute arbitrage between BitMart and LBank

Tasks:
  [ ] Build arb detector (cross-book spread monitoring)
  [ ] Implement simultaneous execution (both legs at once)
  [ ] Handle partial fills and leg failures
  [ ] Build arb-specific risk checks
  [ ] Implement inventory rebalancing (when one exchange gets heavy)
  [ ] Backtest arb strategy on historical data

Deliverable: Arb strategy running alongside MM, capturing
cross-exchange price discrepancies.
```

### Phase 7: On-Chain / DEX Integration (Week 17-20)

```
Goal: Trade on DEXs with MEV protection

Tasks:
  [ ] Build RPC manager (multi-provider, health checks, failover)
  [ ] Build DEX connector implementing ExchangeConnector interface
  [ ] Implement gas estimation and optimization
  [ ] Implement MEV protection (Flashbots / private mempool)
  [ ] Build transaction monitor (submission → confirmation)
  [ ] Handle nonce management
  [ ] Test on testnet first, then mainnet with small amounts

Deliverable: Can trade on DEXs through the same strategy engine,
with gas-aware sizing and MEV protection.
```

### Phase 8: Backtesting Framework (Week 21-23)

```
Goal: Validate strategies on historical data before deploying

Tasks:
  [ ] Build FakeExchange (implements ExchangeConnector, simulates matching)
  [ ] Build data replayer (reads historical book snapshots, emits events)
  [ ] Build analysis engine (PnL curves, Sharpe, drawdown, fill rate)
  [ ] Backtest current MM strategy on 30+ days of recorded data
  [ ] Compare backtest results with live results
  [ ] Build parameter sweep capability (optimize gamma, spread, sizing)

Deliverable: Can backtest any strategy on historical data and get
comprehensive performance metrics.
```

### Phase 9: Production Hardening (Week 24-26)

```
Goal: Production-ready deployment

Tasks:
  [ ] Kubernetes deployment manifests
  [ ] Health checks and liveness probes
  [ ] Secrets management (Vault integration)
  [ ] Automated failover testing
  [ ] Load testing execution engine
  [ ] Security audit (API key handling, network segmentation)
  [ ] Runbook documentation (common issues + fixes)
  [ ] Disaster recovery procedure (tested)
  [ ] Gradual rollout: shadow mode → 10% capital → 50% → 100%

Deliverable: System running in production with monitoring, alerting,
and documented operational procedures.
```

### Phase 10: Performance Optimization (Ongoing)

```
Goal: Reduce latency, improve fill rates, increase profitability

Tasks:
  [ ] Profile hot path, identify bottlenecks
  [ ] Consider Rust rewrite for strategy + execution (if TS is the bottleneck)
  [ ] Co-locate near exchange servers
  [ ] Optimize WebSocket parsing (custom parser vs library)
  [ ] Implement connection pre-warming
  [ ] A/B test strategy parameters
  [ ] Build automated parameter tuning pipeline

This phase never truly ends — continuous improvement.
```

---

## 20. Migration from Current System

Your existing system has solid foundations. Here's how each file maps to the new architecture:

```
CURRENT FILE                    →  NEW LOCATION
──────────────────────────────────────────────────────────────────
Bitmart_Pattern_Trading.js      →  packages/connectors/src/bitmart/
                                   packages/strategy/src/market-maker.ts
                                   (split connector logic from strategy)

Lbank_Pattern_Trading.js        →  packages/connectors/src/lbank/
                                   (reuses same strategy engine)

grid_manager_bitmart.js         →  packages/strategy/src/grid.ts
LBank_GridManager.js               (unified grid strategy, exchange-agnostic)

Server.js                       →  apps/api/src/main.ts
                                   (proper REST API with validation)

index.html                      →  packages/dashboard/
                                   (React app with proper state management)
```

**Key refactoring priorities:**
1. **Separate connector from strategy** — Your current files mix exchange API calls with trading logic. Split them.
2. **Unified exchange interface** — Both exchanges should implement the same interface.
3. **Centralize risk** — Move all balance checks, price limits into a dedicated risk engine.
4. **Replace hardcoded config** — Move to validated config files + runtime updates via dashboard.
5. **Remove API keys from source** — Move to Vault or at minimum encrypted .env with gitignore.

---

## Quick Reference: Key Decisions Summary

| Decision | Recommendation | Rationale |
|---|---|---|
| Language (start) | TypeScript + Bun | Team knows JS; fast iteration |
| Language (scale) | Rust for hot path | Zero GC, <1ms latency |
| Event bus | Redis Streams → Kafka | Start simple, scale when needed |
| Database | TimescaleDB | Time-series native, SQL interface |
| Cache | Redis | Industry standard, <1ms |
| Message format | JSON → FlatBuffers | Start readable, optimize later |
| Deployment | Docker Compose → K8s | Start local, scale to cloud |
| Config | File + Redis + Dashboard | Layered: defaults → overrides → runtime |
| Testing | Unit + Integration + Backtest | All three are non-negotiable |
