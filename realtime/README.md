# Realtime pipeline: Binance trades -> NiFi -> ClickHouse

Trades from the public Binance spot market stream arrive continuously. Apache NiFi reads the websocket and
loads the raw messages into ClickHouse. Everything after that (parsing, cleaning, one-minute candles) is done
inside ClickHouse, so this is **ELT**.

```text
Binance websocket  ->  NiFi                                  ->  ClickHouse
wss://stream.binance.com   ConnectWebSocket                       bronze.trades_raw      raw JSON text
                           MergeContent (batch up to 2 s)  --->        | materialized view
                           InvokeHTTP (POST, port 8123)           silver.trades          one clean row per trade
                                                                       | materialized view
                                                                  gold.trades_1m         1-minute OHLCV (aggregate states)
                                                                  gold.trades_ohlcv_1m   view: readable candles
```

| Layer | Table | Content | Kept |
|---|---|---|---|
| Bronze | `bronze.trades_raw` | Each websocket message exactly as received, plus `_source` and `_ingested_at` | 3 days |
| Silver | `silver.trades` | Symbol, trade id, price, quantity, taker side (`buy` / `sell`), trade time | 14 days |
| Gold | `gold.trades_1m` | Per symbol and minute: open, high, low, close, trade count, volume, buy and sell volume | forever |
| Gold | `gold.trades_ohlcv_1m` | A view that reads the stored aggregate states as plain numbers | |

The SQL is in `clickhouse/init/02_create_realtime_trades.sql`. Bronze and silver have a retention time because
raw trades grow fast; change the `TTL` lines if you want to keep more.

Data source: the public Binance spot market data stream (no API key needed). Used here for learning only.

## 1. Settings

Add these three lines to your `.env` (see `.env.example`). They are required: `docker compose` stops with a
message if one is missing.

```text
NIFI_USER=choose_a_user
NIFI_PASSWORD=at_least_12_characters
NIFI_SENSITIVE_PROPS_KEY=at_least_12_characters
```

Generate the key with `python3 -c "import secrets; print(secrets.token_urlsafe(24))"`.

## 2. Create the tables

On a **new** ClickHouse volume the file runs by itself. On an existing volume, run it once by hand:

```bash
docker compose exec -T clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' < clickhouse/init/02_create_realtime_trades.sql
```

Check:

```bash
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT database, name, engine FROM system.tables WHERE name LIKE '"'"'trades%'"'"' ORDER BY database, name"'
```

Expected: `bronze.trades_raw`, `silver.trades`, `silver.trades_mv`, `gold.trades_1m`, `gold.trades_1m_mv`,
`gold.trades_ohlcv_1m`.

## 3. Test the tables without NiFi

Six sample messages (symbol `TESTUSDT`: five trades in both message shapes, plus one message that is not a trade)
go through the same insert that NiFi will use:

```bash
docker compose exec -T clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "INSERT INTO bronze.trades_raw (raw) FORMAT JSONAsString"' < realtime/sample/trades.jsonl
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT count() FROM bronze.trades_raw"'
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT count() FROM silver.trades"'
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT * FROM gold.trades_ohlcv_1m ORDER BY minute FORMAT Vertical"'
```

Expected: bronze `6`, silver `5` (the message that is not a trade stays in bronze only), and two candles:

| minute (UTC) | open | high | low | close | trades | base_qty | buy_qty | sell_qty | quote_qty |
|---|---|---|---|---|---|---|---|---|---|
| 2026-12-07 00:00:00 | 100 | 101 | 99.5 | 99.5 | 3 | 1.75 | 0.75 | 1 | 175.875 |
| 2026-12-07 00:01:00 | 100.5 | 102 | 100.5 | 102 | 2 | 2.1 | 0.1 | 2 | 211.2 |

Then remove the test data before the real stream starts:

```bash
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery -q "TRUNCATE TABLE bronze.trades_raw; TRUNCATE TABLE silver.trades; TRUNCATE TABLE gold.trades_1m"'
```

## 4. Start NiFi

```bash
docker compose up -d nifi
docker compose logs -f nifi
```

The first start takes one to two minutes. Open <https://localhost:8443/nifi> (accept the browser warning about the
self-signed certificate) and sign in with `NIFI_USER` / `NIFI_PASSWORD`. NiFi needs about 1 GB of memory on top of
ClickHouse and Airflow: give Docker Desktop at least 6 GB.

## 5. Build the flow in the NiFi UI

Drag processors onto the canvas (the **+** icon in the top bar) and connect them in this order:

`ConnectWebSocket` -> `MergeContent` -> `InvokeHTTP`

**a) WebSocket client service.** Open the canvas **Controller Services** tab (right-click empty canvas ->
Controller Services -> **+**) and add `JettyWebSocketClient`:

| Property | Value |
|---|---|
| WebSocket URI | `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade` |

Enable it (lightning icon). The URI uses the combined stream, so every message looks like
`{"stream":"btcusdt@trade","data":{...}}`; silver handles both that shape and the single-stream shape. Change
the symbols in the URI as you like (lowercase). If port 9443 is blocked on your network, use port 443 instead.
Leave **SSL Context Service** empty: Binance has a certificate from a public authority, and the connection works
without a truststore. Create this service first. The `WebSocket Client Controller Service` list in the processor
only shows services that already exist, and it does not offer to create one.

**b) `ConnectWebSocket`**

| Property | Value |
|---|---|
| WebSocket Client ControllerService | the `JettyWebSocketClient` you just made |
| WebSocket Client Id | `binance-trades` |

Relationships: connect **text message** to `MergeContent`. On the **Relationships** tab, auto-terminate `success`,
`binary message`, `connected`, `disconnected`, and `failure` (look at the bulletin board if the connection does
not come up).

**c) `MergeContent`** (groups many messages into one insert, so ClickHouse gets a few large inserts instead of
thousands of tiny ones)

| Property | Value |
|---|---|
| Merge Strategy | Bin-Packing Algorithm |
| Merge Format | Binary Concatenation |
| Delimiter Strategy | Text |
| Demarcator | a new line (press Shift+Enter in the field) |
| Minimum Number of Entries | `100` |
| Maximum Number of Entries | `5000` |
| Max Bin Age | `2 sec` |

A batch leaves when it has 5,000 messages or when it is 2 seconds old, so a trade reaches ClickHouse within
about two seconds. Connect **merged** to `InvokeHTTP`; auto-terminate `original` and `failure`.

**d) `InvokeHTTP`**

| Property | Value |
|---|---|
| HTTP Method | `POST` |
| HTTP URL | `http://clickhouse:8123/?query=INSERT%20INTO%20bronze.trades_raw%20(raw)%20FORMAT%20JSONAsString` |
| Request Username | your `CLICKHOUSE_USER` |
| Request Password | your `CLICKHOUSE_PASSWORD` (stored encrypted, that is what `NIFI_SENSITIVE_PROPS_KEY` is for) |
| Request Content-Type | `text/plain` |

ClickHouse accepts HTTP basic authentication. `clickhouse` is the container's name on the Docker network.
Relationships: auto-terminate `Original` and `Response`. Connect `Retry` back to `InvokeHTTP` itself, so a failed
batch is sent again; auto-terminate `Failure` and `No Retry` (or send them to a `LogMessage` processor to see them).

**e) Start**

Select all processors (click empty canvas, then Cmd+A or Ctrl+A) and press **Start**. Counts on the connections
should move within seconds.

**f) Save the flow in the repository**

Select all three processors and click **Group** in the Operation panel (no parameter context). Name the group
`binance-trades-to-clickhouse`. Right-click the group -> **Download flow definition** -> **With external
services**. The file in this repository is `realtime/nifi/binance-trades-to-clickhouse.json`. NiFi leaves out
sensitive values, so the file holds no password.

## 5b. Import the saved flow instead of building it

1. Start NiFi (section 4) and sign in.
2. Add a Process Group (the process group icon in the top bar), choose **Browse** next to the name and select
   `realtime/nifi/binance-trades-to-clickhouse.json`.
3. Open the group. In **Controller Services** enable the `JettyWebSocketClient` service.
4. Open `InvokeHTTP` and type your `CLICKHOUSE_PASSWORD` into **Request Password**. The file already holds the
   user name `warehouse`; change **Request Username** if your `CLICKHOUSE_USER` is different.
5. Start the group. Check the result with section 6.

## 6. Check that data arrives

```bash
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT count(), max(_ingested_at) FROM bronze.trades_raw"'
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT symbol, count(), max(traded_at) FROM silver.trades GROUP BY symbol ORDER BY symbol"'
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT symbol, minute, open, high, low, close, trades, base_qty FROM gold.trades_ohlcv_1m ORDER BY minute DESC, symbol LIMIT 6"'
```

Run the first command twice a few seconds apart: the count must grow.

## Known limits

- **At least once.** If NiFi sends a batch again after a timeout, ClickHouse may have already stored it, so a few
  trades can appear twice in silver and in the minute that holds them. Bronze keeps the evidence.
- **Binance closes a connection after 24 hours.** Whether `ConnectWebSocket` connects again on its own is checked
  on the second day. Run this and look at `seconds_ago`; a few seconds means the stream is alive, hundreds mean it
  stopped, and then stopping and starting `ConnectWebSocket` brings it back.

  ```bash
  docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT max(ingested_at) AS last_trade, toUnixTimestamp(now()) - toUnixTimestamp(max(ingested_at)) AS seconds_ago FROM silver.trades"'
  ```
- **Gold states are not numbers.** Read `gold.trades_ohlcv_1m`, or use the `-Merge` functions on `gold.trades_1m`.
