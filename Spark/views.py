from pyspark.sql import functions as F

def build_active(df_with_z_score, threshold):
    return (
        df_with_z_score.filter(F.col("tracking_delta_abs") >= F.lit(threshold))
        .select(
            F.col("symbol_etf"),
            F.col("symbol_base"),
            "tracking_delta",
            "etf_crypto_spread",
            "z_score_tracking_delta_percent",
            "signal_strength",
            "timestamp",
            "etf_price",
            "crypto_price",
            "implied_etf_price",
            "units",
            "ts_etf",
            "ts_crypto",
        )
    )