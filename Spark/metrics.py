from pyspark.sql import functions as F

def compute_metrics(joined_df):
    return (
        joined_df
            .withColumn("etf_price", (F.col("etf_bid") + F.col("etf_ask")) / 2)
            .withColumn("crypto_price", (F.col("crypto_bid") + F.col("crypto_ask")) / 2)
            .withColumn("implied_etf_price", F.col("etf_price") / F.col("units"))
            .withColumn("etf_crypto_spread", F.col("implied_etf_price") - F.col("crypto_price"))
            .withColumn("tracking_delta", (F.col("implied_etf_price") /F.col("crypto_price")) - 1.0)
            .withColumn("tracking_delta_percent", F.col("tracking_delta") * 100)
            .withColumn("abs_tracking_delta_percent", F.abs(F.col("tracking_delta_percent")))
            .withColumn("tracking_delta_abs", F.abs(F.col("tracking_delta")))
            .withColumn("timestamp", F.col("window.end"))
    )   


def enrich_with_z_score(metrics_df):
    with_hour = metrics_df.withColumn("hour_window", F.window(F.col("timestamp"), "1 hour"))

    hour_stats = (
        with_hour.withWatermark("timestamp", "2 hours")
        .groupBy("hour_window", "symbol_etf", "symbol_base")
        .agg(
            F.avg("tracking_delta_percent").alias("hour_avg_tracking_delta_percent"),
            F.avg("tracking_delta").alias("hour_avg_tracking_delta"),
            F.stddev("tracking_delta_percent").alias("hour_stddev_tracking_delta_percent"),
            F.stddev("tracking_delta").alias("hour_stddev_tracking_delta")
        )
    )

    df_with_z_score = (
        with_hour.join(
            hour_stats,
            on = ["hour_window", "symbol_etf", "symbol_base"],
            how = "left"
        )
        .withColumn(
            "z_score_tracking_delta_percent",
            (F.col("tracking_delta_percent") - F.col("hour_avg_tracking_delta_percent")) / F.col("hour_stddev_tracking_delta_percent")
        )
        .withColumn(
            "z_score_tracking_delta",
            (F.col("tracking_delta") - F.col("hour_avg_tracking_delta")) / F.col("hour_stddev_tracking_delta")
        )
        .withColumn("signal_strength", F.abs(F.col("z_score_tracking_delta")))
    )

    return df_with_z_score