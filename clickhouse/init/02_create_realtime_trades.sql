-- Realtime pipeline: Binance public trade stream -> ClickHouse medallion layers.
--
--   bronze.trades_raw   every websocket message exactly as NiFi received it (one JSON text per row)
--   silver.trades       one clean row per trade, parsed from bronze by a materialized view
--   gold.trades_1m      one-minute OHLCV per symbol, kept as aggregate states (AggregatingMergeTree)
--   gold.trades_ohlcv_1m  a plain view on top that turns the states into readable numbers
--
-- ELT: NiFi only loads the raw text. All parsing and aggregation happens here, inside ClickHouse,
-- the moment a batch is inserted (materialized views run on every insert).
--
-- This file runs automatically the FIRST time the ClickHouse container starts with an empty
-- data volume. On an existing volume, run it by hand (see realtime/README.md). Safe to run again.

-- ---------------------------------------------------------------- bronze
CREATE TABLE IF NOT EXISTS bronze.trades_raw
(
    raw          String,                                                -- the message as received
    _source      LowCardinality(String) DEFAULT 'binance-spot-trade-stream',
    _ingested_at DateTime64(3, 'UTC')   DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(_ingested_at)
ORDER BY _ingested_at
-- Raw messages grow fast, so only the last 3 days are kept. Silver and gold keep the history.
TTL toDateTime(_ingested_at) + INTERVAL 3 DAY;

-- ---------------------------------------------------------------- silver
CREATE TABLE IF NOT EXISTS silver.trades
(
    symbol      LowCardinality(String),
    trade_id    UInt64,
    price       Decimal(18, 8),
    quantity    Decimal(18, 8),
    quote_value Float64,                          -- price * quantity, in the quote currency
    taker_side  LowCardinality(String),           -- 'buy' or 'sell': who took the liquidity
    traded_at   DateTime64(3, 'UTC'),             -- when the trade happened on the exchange
    event_at    DateTime64(3, 'UTC'),             -- when the exchange sent the event
    ingested_at DateTime64(3, 'UTC')              -- when ClickHouse received the raw message
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(traded_at)
ORDER BY (symbol, traded_at, trade_id)
TTL toDateTime(traded_at) + INTERVAL 14 DAY;

-- Parses bronze rows as they arrive. Handles both message shapes Binance can send:
--   raw stream:       {"e":"trade","s":"BTCUSDT","t":1,"p":"100.0","q":"0.5","T":...,"m":false}
--   combined stream:  {"stream":"btcusdt@trade","data":{ ...the same fields... }}
-- Other messages (for example a subscription answer) and rows with a missing or zero price,
-- quantity or trade id stay in bronze only.
CREATE MATERIALIZED VIEW IF NOT EXISTS silver.trades_mv TO silver.trades AS
WITH if(JSONHas(raw, 'data'), JSONExtractRaw(raw, 'data'), raw) AS payload
SELECT
    JSONExtractString(payload, 's')                                          AS symbol,
    JSONExtractUInt(payload, 't')                                            AS trade_id,
    toDecimal64OrZero(JSONExtractString(payload, 'p'), 8)                    AS price,
    toDecimal64OrZero(JSONExtractString(payload, 'q'), 8)                    AS quantity,
    toFloat64(price) * toFloat64(quantity)                                   AS quote_value,
    if(JSONExtractBool(payload, 'm'), 'sell', 'buy')                         AS taker_side,
    fromUnixTimestamp64Milli(toInt64(JSONExtractUInt(payload, 'T')), 'UTC')  AS traded_at,
    fromUnixTimestamp64Milli(toInt64(JSONExtractUInt(payload, 'E')), 'UTC')  AS event_at,
    _ingested_at                                                             AS ingested_at
FROM bronze.trades_raw
WHERE JSONExtractString(payload, 'e') = 'trade'
  AND trade_id > 0
  AND price > 0
  AND quantity > 0
  AND JSONExtractUInt(payload, 'T') > 0;

-- ---------------------------------------------------------------- gold
-- One row per symbol and minute, but stored as partial aggregate states: each insert adds a small
-- state and ClickHouse merges the states in the background. Read them with the -Merge functions
-- (see the view below). argMin / argMax pick the price of the first / last trade in the minute;
-- the (time, trade id) pair breaks ties between trades in the same millisecond.
CREATE TABLE IF NOT EXISTS gold.trades_1m
(
    symbol       LowCardinality(String),
    minute       DateTime('UTC'),
    open_price   AggregateFunction(argMin, Decimal(18, 8), Tuple(DateTime64(3, 'UTC'), UInt64)),
    close_price  AggregateFunction(argMax, Decimal(18, 8), Tuple(DateTime64(3, 'UTC'), UInt64)),
    high_price   AggregateFunction(max, Decimal(18, 8)),
    low_price    AggregateFunction(min, Decimal(18, 8)),
    trade_count  AggregateFunction(count),
    volume       AggregateFunction(sum, Decimal(18, 8)),
    buy_volume   AggregateFunction(sumIf, Decimal(18, 8), UInt8),
    sell_volume  AggregateFunction(sumIf, Decimal(18, 8), UInt8),
    quote_volume AggregateFunction(sum, Float64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(minute)
ORDER BY (symbol, minute);

CREATE MATERIALIZED VIEW IF NOT EXISTS gold.trades_1m_mv TO gold.trades_1m AS
SELECT
    symbol,
    toDateTime(toStartOfMinute(traded_at), 'UTC')           AS minute,
    argMinState(price, (traded_at, trade_id))               AS open_price,
    argMaxState(price, (traded_at, trade_id))               AS close_price,
    maxState(price)                                         AS high_price,
    minState(price)                                         AS low_price,
    countState()                                            AS trade_count,
    sumState(quantity)                                      AS volume,
    sumIfState(quantity, taker_side = 'buy')                AS buy_volume,
    sumIfState(quantity, taker_side = 'sell')               AS sell_volume,
    sumState(quote_value)                                   AS quote_volume
FROM silver.trades
GROUP BY symbol, minute;

-- The readable face of the table above. Always read gold through this view (or with -Merge yourself):
-- the stored states are not numbers.
CREATE VIEW IF NOT EXISTS gold.trades_ohlcv_1m AS
SELECT
    symbol,
    minute,
    argMinMerge(open_price)   AS open,
    maxMerge(high_price)      AS high,
    minMerge(low_price)       AS low,
    argMaxMerge(close_price)  AS close,
    countMerge(trade_count)   AS trades,
    sumMerge(volume)          AS base_qty,      -- amount of the traded asset
    sumIfMerge(buy_volume)    AS buy_qty,       -- part of it bought by takers
    sumIfMerge(sell_volume)   AS sell_qty,
    sumMerge(quote_volume)    AS quote_qty      -- value in the quote currency (for example USDT)
FROM gold.trades_1m
GROUP BY symbol, minute;
