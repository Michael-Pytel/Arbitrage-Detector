from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

from config import *
from schemas import QUOTE_SCHEMA
from normalize import normalize_crypto, normalize_etf
from kafka_read_and_write import read_topic
from metrics import compute_metrics
from views import build_active 

# --- DEFINICJE SCHEMATÓW ---
WINDOW_STRUCT = StructType([
    StructField("start", TimestampType()),
    StructField("end", TimestampType())
])

# Schematy pośrednie 
ETF_RESAMPLED_SCHEMA = StructType([
    StructField("window", WINDOW_STRUCT),
    StructField("symbol_base", StringType()),
    StructField("symbol_etf", StringType()),
    StructField("ts_etf", TimestampType()),
    StructField("etf_bid", DoubleType()),
    StructField("etf_ask", DoubleType()),
    StructField("units", DoubleType()),
    StructField("ref_as_of", StringType())
])

CRYPTO_RESAMPLED_SCHEMA = StructType([
    StructField("window", WINDOW_STRUCT),
    StructField("symbol_base", StringType()),
    StructField("ts_crypto", TimestampType()),
    StructField("crypto_bid", DoubleType()),
    StructField("crypto_ask", DoubleType())
])

METRICS_SCHEMA = StructType([
    StructField("window", WINDOW_STRUCT),
    StructField("symbol_etf", StringType()),
    StructField("symbol_base", StringType()),
    StructField("etf_price", DoubleType()),
    StructField("crypto_price", DoubleType()),
    StructField("implied_etf_price", DoubleType()),
    StructField("etf_crypto_spread", DoubleType()),
    StructField("tracking_delta", DoubleType()),
    StructField("tracking_delta_percent", DoubleType()),
    StructField("abs_tracking_delta_percent", DoubleType()),
    StructField("tracking_delta_abs", DoubleType()),
    StructField("timestamp", TimestampType()),
    StructField("units", DoubleType()),
    StructField("ts_etf", TimestampType()),
    StructField("ts_crypto", TimestampType()),
    StructField("ref_as_of", StringType())
])

def get_last_in_window(df, group_cols):
    return (
        df.withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", QUOTE_WINDOW), *[F.col(c) for c in group_cols])
        .agg(F.max(F.struct(
            F.col("event_time").alias("et"),
            F.col("bid_price").alias("bid"),
            F.col("ask_price").alias("ask"),
            *( [F.col("units")] if "units" in df.columns else [] ),
            *( [F.col("ref_as_of")] if "ref_as_of" in df.columns else [] )
        )).alias("last"))
    )

def prepare_for_join(df_stream, schema):
    return (
        df_stream
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("window_timestamp", F.col("window.end")) 
        .withWatermark("window_timestamp", WATERMARK)       
    )

def main():
    spark = SparkSession.builder \
        .appName(SPARK_APP_NAME) \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR") # Ustawiony ERROR zeby bylo czysto

    # ---------------------------------------------------------
    # QUERY 1 & 2: RESAMPLING (ETAP PRZYGOTOWANIA)
    # ---------------------------------------------------------
    raw_etf = read_topic(spark, KAFKA_BOOTSTRAP, TOPIC_ALPACA, QUOTE_SCHEMA)
    etf_norm = normalize_etf(raw_etf)
    
    etf_windowed = get_last_in_window(etf_norm, ["symbol_base", "symbol_etf"]).select(
        F.col("window"), F.col("symbol_base"), F.col("symbol_etf"),
        F.col("last.et").alias("ts_etf"), F.col("last.bid").alias("etf_bid"),
        F.col("last.ask").alias("etf_ask"), F.col("last.units").alias("units"),
        F.col("last.ref_as_of").alias("ref_as_of")
    )
    
    q1 = etf_windowed.select(F.to_json(F.struct("*")).alias("value")) \
        .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", TOPIC_ETF_WINDOWED).option("checkpointLocation", CHECKPOINT_BASE + "/q1_etf") \
        .outputMode("update").start()

    raw_crypto = read_topic(spark, KAFKA_BOOTSTRAP, TOPIC_BINANCE, QUOTE_SCHEMA)
    crypto_norm = normalize_crypto(raw_crypto)
    
    crypto_windowed = get_last_in_window(crypto_norm, ["symbol_base"]).select(
        F.col("window"), F.col("symbol_base"),
        F.col("last.et").alias("ts_crypto"), F.col("last.bid").alias("crypto_bid"),
        F.col("last.ask").alias("crypto_ask")
    )
    
    q2 = crypto_windowed.select(F.to_json(F.struct("*")).alias("value")) \
        .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", TOPIC_CRYPTO_WINDOWED).option("checkpointLocation", CHECKPOINT_BASE + "/q2_crypto") \
        .outputMode("update").start()

    # ---------------------------------------------------------
    # QUERY 3: JOIN & METRICS CALCULATION
    # ---------------------------------------------------------
    df_etf_in = prepare_for_join(
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC_ETF_WINDOWED).load(),
        ETF_RESAMPLED_SCHEMA
    )
    df_crypto_in = prepare_for_join(
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP).option("subscribe", TOPIC_CRYPTO_WINDOWED).load(),
        CRYPTO_RESAMPLED_SCHEMA
    )

    joined = df_etf_in.join(df_crypto_in, on=["window", "symbol_base"], how="inner").drop("window_timestamp")
    metrics = compute_metrics(joined)

    q3 = metrics.select(F.to_json(F.struct("*")).alias("value")) \
        .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", TOPIC_METRICS_RAW).option("checkpointLocation", CHECKPOINT_BASE + "/q3_metrics") \
        .outputMode("append").start()

    # =========================================================
    # TERAZ CZAS NA WIDOKI (CZYTAMY Z metrics-raw-stream)
    # =========================================================
    
    # Wspolne zrodlo dla wszystkich widokow
    metrics_source = spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", TOPIC_METRICS_RAW).load() \
        .select(F.from_json(F.col("value").cast("string"), METRICS_SCHEMA).alias("data")).select("data.*")

    # --- WIDOK 1: ACTIVE ARBITRAGE SIGNALS (Filtr, brak agregacji) ---
    # To jest Twoje obecne "q4", tylko dodalismy ref_as_of
    view1_df = metrics_source.filter(F.abs(F.col("tracking_delta")) >= THRESHOLD) \
        .select(
            "symbol_etf", "symbol_base", "tracking_delta", "etf_crypto_spread",
            "etf_price", "crypto_price", "timestamp", "ref_as_of"
        )

    q4 = view1_df.select(F.to_json(F.struct("*")).alias("value")) \
        .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", OUT_ACTIVE).option("checkpointLocation", CHECKPOINT_BASE + "/view1_active") \
        .outputMode("append").start()

    # --- WIDOK 2: TRACKING QUALITY HOURLY (Agregacja) ---
    # Tu liczymy statystyki godzinne. Spark pozwoli na to, bo to OSOBNE query.
    # Uzywamy watermarka na timestampie z metryk.
    view2_df = metrics_source \
        .withColumn("ts_wm", F.col("timestamp")) \
        .withWatermark("ts_wm", "1 hour") \
        .groupBy(F.window("ts_wm", "1 hour"), "symbol_etf", "symbol_base") \
        .agg(
            F.avg("etf_crypto_spread").alias("avg_spread"),
            F.avg("tracking_delta").alias("avg_tracking_delta"),
            F.count("*").alias("signals_count_hourly") # Ile razy pobralismy dane w tej godzinie
        ) \
        .select("window", "symbol_etf", "symbol_base", "avg_spread", "avg_tracking_delta", "signals_count_hourly")

    # Agregacje czasowe mozna zapisywac w trybie UPDATE (widac biezace wyniki godziny)
    # lub APPEND (widac wynik dopiero jak godzina sie zamknie). 
    q5 = view2_df.select(F.to_json(F.struct("*")).alias("value")) \
        .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", OUT_HOURLY).option("checkpointLocation", CHECKPOINT_BASE + "/view2_hourly") \
        .outputMode("update").start()

    # --- WIDOK 3: ETF RANKING (Top Mispricing) ---
    # W streamingu "globalne sortowanie" nie istnieje.
    # To wlasciwie to samo co surowe metryki, ale mozna dac np. mniejszy prog albo inne kolumny.
    
    view3_df = metrics_source.select(
        "symbol_etf", "symbol_base", "tracking_delta_abs", 
        "etf_price", "crypto_price", "tracking_delta_percent", "timestamp"
    )

    q6 = view3_df.select(F.to_json(F.struct("*")).alias("value")) \
        .writeStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("topic", OUT_RANKING).option("checkpointLocation", CHECKPOINT_BASE + "/view3_ranking") \
        .outputMode("append").start()

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()