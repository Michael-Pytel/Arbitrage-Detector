SET hive.execution.engine=tez;
SET hive.tez.container.size=2048;
SET hive.tez.java.opts=-Xmx1638m;

CREATE DATABASE IF NOT EXISTS binance;
USE binance;

CREATE EXTERNAL TABLE IF NOT EXISTS binance_historical_data (
  symbol STRING,
  `interval` STRING,
  openTime BIGINT,
  open STRING,
  high STRING,
  low STRING,
  close STRING,
  volume STRING,
  closeTime BIGINT,
  quoteVolume STRING,
  trades INT,
  takerBuyBaseVolume STRING,
  takerBuyQuoteVolume STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION 'hdfs:///user/poltorakj/big_data_project/data/binance';

MSCK REPAIR TABLE binance.binance_historical_data;

-- Widok 1

CREATE OR REPLACE VIEW daily_summary AS
SELECT
	symbol,
	from_unixtime(CAST(openTime/1000 AS BIGINT), 'yyyy-MM-dd') AS day,
	MIN(CAST(open AS DOUBLE))  AS open,
    	MAX(CAST(high AS DOUBLE))  AS high,
    	MIN(CAST(low AS DOUBLE))   AS low,
    	MAX(CAST(close AS DOUBLE)) AS close,
    	SUM(CAST(volume AS DOUBLE)) AS volume,
    	SUM(trades) AS trades

FROM binance.binance_historical_data
WHERE dt='2024-08'
GROUP BY symbol, from_unixtime(CAST(openTime/1000 AS BIGINT), 'yyyy-MM-dd');

SELECT *
FROM daily_summary;

-- Widok 2

CREATE OR REPLACE VIEW market_activity AS
SELECT
	symbol,
	from_unixtime(CAST(openTime/1000 AS BIGINT), 'yyyy-MM-dd HH') AS hour,
	SUM(CAST(volume AS DOUBLE)) AS total_volume,
	SUM(CAST(quoteVolume AS DOUBLE)) AS quote_volume,
	SUM(CAST(takerBuyBaseVolume AS DOUBLE)) AS taker_buy_base,
	SUM(CAST(takerBuyQuoteVolume AS DOUBLE)) AS taker_buy_quote,
	SUM(trades) AS sum_of_trades,
	SUM(CAST(takerBuyQuoteVolume AS DOUBLE)) / SUM(CAST(quoteVolume AS DOUBLE)) * 100 AS taker_buy_pct
FROM binance.binance_historical_data
WHERE dt='2025-07'
GROUP BY symbol, from_unixtime(CAST(openTime/1000 AS BIGINT), 'yyyy-MM-dd HH');

SELECT * 
FROM market_activity
WHERE taker_buy_pct > 55 AND hour LIKE '2025-07%'
ORDER BY taker_buy_pct DESC
LIMIT 10;

-- Widok 3
CREATE OR REPLACE VIEW candle_metrics AS
SELECT
    symbol,
    dt,
    from_unixtime(CAST(openTime/1000 AS BIGINT), 'yyyy-MM-dd HH:mm') AS candle_time,
    CAST(open AS DOUBLE) AS open,
    CAST(high AS DOUBLE) AS high,
    CAST(low AS DOUBLE) AS low,
    CAST(close AS DOUBLE) AS close,
    CAST(high AS DOUBLE) - CAST(low AS DOUBLE) AS price_range,
    ABS(CAST(close AS DOUBLE) - CAST(open AS DOUBLE)) AS candle_start_end_range,
    CASE
        WHEN CAST(close AS DOUBLE) > CAST(open AS DOUBLE) THEN 'LONG'
        WHEN CAST(close AS DOUBLE) < CAST(open AS DOUBLE) THEN 'SHORT'
        ELSE 'NO_CHANGE'
    END AS candle_change,
    CAST(volume AS DOUBLE) AS volume,               
    trades
FROM binance.binance_historical_data;

SELECT *
FROM candle_metrics
WHERE dt='2024-12' AND symbol='ETHUSDT'
ORDER BY price_range DESC
LIMIT 10;
