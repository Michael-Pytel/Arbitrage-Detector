SET hive.execution.engine=tez;
SET hive.tez.container.size=2048;
SET hive.tez.java.opts=-Xmx1638m;

CREATE DATABASE IF NOT EXISTS alpaca;
USE alpaca;

CREATE EXTERNAL TABLE IF NOT EXISTS alpaca_historical_data (
  `time`        string,
  `open`        double,
  `high`        double,
  `low`         double,
  `close`       double,
  `volume`      bigint,
  `vwap`        double,
  `tradeCount`  bigint,
  `symbol`      string,
  `base_symbol` string
)
PARTITIONED BY (
  `dt` string
)
STORED AS PARQUET
LOCATION 'hdfs:///user/poltorakj/big_data_project/data/alpaca';

MSCK REPAIR TABLE alpaca.alpaca_historical_data;


--Widok 1
CREATE OR REPLACE VIEW daily_liquidity AS
SELECT
	to_date(from_unixtime(unix_timestamp(`time`, "yyyy-MM-dd'T'HH:mm:ssX"))) AS day,
	symbol,
	base_symbol,
	sum(volume) AS volume_day,
	sum(tradeCount) AS trades_day,
	sum(volume) / nullif(sum(tradeCount),0) AS avg_trade_size_day,
	sum(vwap * volume) / nullif(sum(volume),0) AS vwap_day
FROM alpaca.alpaca_historical_data
WHERE dt='2025-06'
GROUP BY
	to_date(from_unixtime(unix_timestamp(`time`, "yyyy-MM-dd'T'HH:mm:ssX"))),
	symbol,
	base_symbol;


SELECT day, symbol, base_symbol, volume_day, trades_day, vwap_day
FROM daily_liquidity
ORDER BY vwap_day DESC
LIMIT 5;

--Widok 2
CREATE OR REPLACE VIEW hourly_average_stats AS
SELECT
	CAST(SUBSTR(`time`, 12, 2) AS INT) AS hour,
	symbol,
	base_symbol,
	AVG(volume) AS average_volume,
	percentile_approx(volume, 0.5) AS median_volume,
	AVG(tradeCount) AS average_trade_count
FROM alpaca.alpaca_historical_data
WHERE dt='2025-10'
GROUP BY 
	CAST(SUBSTR(`time`, 12, 2) AS INT), 
	symbol, 
	base_symbol;


SELECT *
FROM hourly_average_stats
WHERE base_symbol='BTC'
ORDER BY average_trade_count DESC;

--Widok 3
CREATE OR REPLACE VIEW trades_shares_daily AS
WITH day_trades AS (
	SELECT
		dt,
		SUBSTR(`time`, 1, 10) AS day,
		symbol,
		base_symbol,
		SUM(tradeCount) AS trade_count_sum
	FROM alpaca.alpaca_historical_data
	GROUP BY 
		dt,
		SUBSTR(`time`, 1, 10),
		symbol,
		base_symbol
),
total_trades AS (
	SELECT
		dt,
		day,
		base_symbol,
		SUM(trade_count_sum) AS trade_count_sum_base
	FROM day_trades
	GROUP BY
		dt,
		day,
		base_symbol
)
SELECT
	d.dt,
	d.day,
	d.base_symbol,
	d.symbol,
	d.trade_count_sum,
	t.trade_count_sum_base,
	d.trade_count_sum / NULLIF(t.trade_count_sum_base, 0) AS trades_share
FROM day_trades d
JOIN total_trades t
	ON d.dt = t.dt AND d.day = t.day AND d.base_symbol = t.base_symbol;


SELECT symbol, AVG(trades_share) AS average_trade_share, SUM(trade_count_sum) AS total_trades_per_month
FROM trades_shares_daily
WHERE dt='2025-02' AND base_symbol = 'BTC'
GROUP BY symbol
ORDER BY average_trade_share DESC;


