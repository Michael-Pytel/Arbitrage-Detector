KAFKA_BOOTSTRAP = "localhost:9092"

TOPIC_ALPACA = "etf-quotes"
TOPIC_BINANCE = "binance-quotes"

TOPIC_ETF_WINDOWED = "etf-windowed-500ms"
TOPIC_CRYPTO_WINDOWED = "crypto-windowed-500ms"
TOPIC_METRICS_RAW = "metrics-raw-stream"

OUT_ACTIVE = "active-arbitrage-signals"
OUT_HOURLY = "tracking_quality_hours"
OUT_RANKING = "etf_mispricing_ranking"

CHECKPOINT_BASE = "file:///tmp/spark_chk/etf_arb_final"

THRESHOLD_PCT = 0.1
THRESHOLD = THRESHOLD_PCT / 100.0
OUTLIER_MULT = 2.0

QUOTE_WINDOW = "500 milliseconds"
WATERMARK = "10 seconds"

SPARK_APP_NAME = "ETF-Arbitrage-Detector"