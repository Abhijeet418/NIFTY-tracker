# Real-Time Stock Streaming & Algorithmic Backtesting Engine

## Architecture Overview

### **Fast Lane (Ingestion)**: Lambda → RabbitMQ → Lambda Consumer → Snowflake

**Goal:** 10-20 second live dashboard updates.

The Fast Lane handles real-time market data ingestion:
1. **Lambda Producer** fetches live stock prices every ~10 seconds
2. Publishes to **RabbitMQ** (self-hosted on EC2 t3.small, ~$5-10/month)
3. **Lambda Consumer** reads queue every ~10 seconds and batches inserts to Snowflake
4. **Snowflake RAW_STOCK_TICKS** table receives ticks within ~10-20 seconds

### **Smart Lane (Compute)**: Snowflake (History) → PySpark (EMR/Glue) → Snowflake (Results)

**Goal:** Complex algorithmic trading simulation on historical data.

The Smart Lane handles batch processing:
1. **Snowflake HISTORICAL_OHLC** contains aggregated daily OHLC data
2. **PySpark Job** (Glue/EMR) runs daily trading simulations
3. Complex logic loops through historical data and calculates strategy performance
4. Results saved to **Snowflake STRATEGY_PERFORMANCE** table

### **Visualization**: Streamlit Dashboard

- **Top Section (Live):** Queries `RAW_STOCK_TICKS` for real-time market pulse
- **Bottom Section (Batch):** Queries `STRATEGY_PERFORMANCE` for backtesting results

---

## Data Schema (Snowflake)

### Table A: `RAW_STOCK_TICKS` (Hot / Live)

**Engine:** Standard Table (fed by Snowpipe Streaming)

**Columns:**
- `symbol` — Stock ticker (e.g., "AAPL", "TSLA")
- `price` — Current price
- `volume` — Tick volume
- `event_timestamp` — When the event occurred (exchange time)
- `ingest_timestamp` — When Snowpipe ingested it

**Retention:** Keeps last 24 hours of high-granularity data

**Use Case:** Dashboard queries `RAW_STOCK_TICKS` for "current price" and recent price history

---

### Table B: `HISTORICAL_OHLC` (Cold / Archive)

**Engine:** Standard Table (optimized for compression)

**Columns:**
- `symbol` — Stock ticker
- `date` — Trading date
- `open` — Opening price
- `high` — High price
- `low` — Low price
- `close` — Closing price
- `volume` — Daily volume

**Populated by:** Scheduled Snowflake Task (aggregates RAW_STOCK_TICKS daily at market close)

**Use Case:** PySpark uses this for historical backtesting (entire year of OHLC data)

---

### Table C: `STRATEGY_PERFORMANCE` (Gold / Derived)

**Engine:** Standard Table (stores results of batch jobs)

**Columns:**
- `strategy_name` — e.g., "RSI_Dip_Buyer", "MA_Crossover_20_50"
- `symbol` — Stock ticker
- `total_return_pct` — Net return over the period (e.g., +12.5%)
- `max_drawdown` — Peak-to-trough decline (risk metric)
- `sharpe_ratio` — Risk-adjusted return
- `calculation_date` — When the simulation was run

**Populated by:** PySpark Job (runs daily at 23:00 UTC)

**Use Case:** Dashboard queries to show "Strategy Lab" results (which stocks would have made money?)

---

## Implementation Phases

### Phase 1: The Infrastructure (Terraform/Console)

1. **Set up Networking:** VPC, Subnets (Public for Streamlit & RabbitMQ, Private for Snowflake)
2. **Deploy RabbitMQ:** Launch EC2 t3.small instance with RabbitMQ broker
3. **Deploy Snowflake:** Create database, warehouse, and user for direct API access
4. **Configure IAM:** Create roles for Lambda with appropriate Secrets Manager & Snowflake API access

### Phase 2: The "Fast Lane" (Streaming)

1. **Producer (Lambda):** Write a Python script to fetch live prices (yfinance) and push to RabbitMQ
2. **Consumer (Lambda):** Batch messages from RabbitMQ and insert directly into Snowflake via SQL API
3. **Verify:** Ensure data appears in Snowflake `RAW_STOCK_TICKS` within ~1 minute of the Lambda producer running

### Phase 3: The "Smart Lane" (PySpark)

1. **History Loader:** One-time load of 1 year of data into `HISTORICAL_OHLC`
2. **The Algorithm (Python):** Write a PySpark script that:
   - Reads the last year of data for NIFTY TOP 10 stocks
   - Runs a trading simulation: "Buy if price < 20-day Moving Average by 5%"
   - Calculates the final profit/loss for that strategy
3. **The Job (Glue/EMR):** Deploy this script to run once daily
4. **Write Back:** Save the results to the `STRATEGY_PERFORMANCE` table

### Phase 4: The Dashboard (Streamlit)

1. **Top Section (Live):** "Market Pulse" – Queries `RAW_STOCK_TICKS` for current price
2. **Bottom Section (Batch):** "Strategy Lab" – Queries `STRATEGY_PERFORMANCE` to show which stocks would have made money using your algorithm

---

## Data Flow Summary

```
PHASE 1: PRELOAD HISTORICAL DATA (Day 1, one-time)

yfinance: Fetch 1 year of daily OHLC
         ↓
Snowflake: Load HISTORICAL_OHLC table
         ↓
PySpark ready for backtesting

════════════════════════════════════════════════════════════════════

PHASE 2: LIVE STREAMING (Continuous, every 10 seconds)

Lambda Producer (yfinance API, every 10 sec)
         ↓
RabbitMQ (message queue)
         ↓
Lambda Consumer (batch reader, every 10 sec)
         ↓
Snowflake RAW_STOCK_TICKS (within ~10-20 seconds)
         ↓
Dashboard queries & displays "Market Pulse"

════════════════════════════════════════════════════════════════════

PHASE 3: DAILY BATCH (Every day at 23:00 UTC)

PySpark Job reads HISTORICAL_OHLC
         ↓
Run trading simulations on 1-year history
         ↓
Calculate total_return, max_drawdown, sharpe_ratio
         ↓
Write to Snowflake STRATEGY_PERFORMANCE
         ↓
Dashboard displays "Strategy Lab" results

════════════════════════════════════════════════════════════════════

PHASE 4: SNOWFLAKE AGGREGATION (Daily at market close)

Snowflake Task reads RAW_STOCK_TICKS
         ↓
Aggregate to daily OHLC
         ↓
Update HISTORICAL_OHLC table
```

---

## Snowflake SQL Schema

```sql
-- Table A: Real-time ticks (fed by Snowpipe Streaming)
CREATE TABLE RAW_STOCK_TICKS (
  symbol VARCHAR(20),
  price DECIMAL(10,2),
  volume BIGINT,
  event_timestamp TIMESTAMP,
  ingest_timestamp TIMESTAMP
);

-- Table B: Historical daily OHLC (aggregated from RAW_STOCK_TICKS)
CREATE TABLE HISTORICAL_OHLC (
  symbol VARCHAR(20),
  date DATE,
  open DECIMAL(10,2),
  high DECIMAL(10,2),
  low DECIMAL(10,2),
  close DECIMAL(10,2),
  volume BIGINT
);

-- Table C: Strategy backtesting results (populated by PySpark)
CREATE TABLE STRATEGY_PERFORMANCE (
  strategy_name VARCHAR(100),
  symbol VARCHAR(20),
  total_return_pct DECIMAL(10,2),
  max_drawdown DECIMAL(10,2),
  sharpe_ratio DECIMAL(10,4),
  calculation_date TIMESTAMP
);
```

---

## Snowflake Task for Daily Aggregation

```sql
CREATE OR REPLACE TASK AGGREGATE_DAILY_OHLC
  WAREHOUSE = COMPUTE_WH
  SCHEDULE = 'USING CRON 0 16 * * * UTC'
AS
  INSERT INTO HISTORICAL_OHLC (symbol, date, open, high, low, close, volume)
  SELECT
    symbol,
    CURRENT_DATE - INTERVAL '1 day',
    FIRST_VALUE(price) OVER (PARTITION BY symbol ORDER BY event_timestamp),
    MAX(price) OVER (PARTITION BY symbol),
    MIN(price) OVER (PARTITION BY symbol),
    LAST_VALUE(price) OVER (PARTITION BY symbol ORDER BY event_timestamp),
    SUM(volume) OVER (PARTITION BY symbol)
  FROM RAW_STOCK_TICKS
  WHERE DATE(event_timestamp) = CURRENT_DATE - INTERVAL '1 day'
  GROUP BY symbol, DATE(event_timestamp);

ALTER TASK AGGREGATE_DAILY_OHLC RESUME;
```

---

## Cost Estimate

| Service | Est. Monthly Cost | Notes |
|---------|-------------------|-------|
| Lambda | $1 | Preload + 10-second producer |
| RabbitMQ | $5-10 | EC2 t3.small instance |
| Snowflake | $50-100 | Small warehouse (~1 compute unit) |
| Glue/EMR | $5 | Daily PySpark job (15 minutes) |
| **Total** | **~$60-110** | Minimal cost for portfolio project |

---

## Why This Architecture?

- **Snowflake over Redshift:** Modern, SQL-native, serverless architecture
- **RabbitMQ over Kafka:** Simpler to deploy (single EC2 instance), easier operations for streaming
- **Direct Lambda inserts over Snowpipe:** More transparent, easier debugging, lower latency variance
- **PySpark over SQL:** Demonstrates distributed computing for complex algorithms
- **Streamlit:** Fast prototyping, zero deployment overhead

This gives you a **production-ready resume piece** showing:
✅ Real-time streaming (Lambda + RabbitMQ + direct API ingestion)  
✅ Data warehouse (Snowflake)  
✅ Message queue architecture (RabbitMQ)  
✅ Distributed computing (PySpark)  
✅ Dashboard (Streamlit)  
✅ Cloud orchestration (AWS + self-managed services)
