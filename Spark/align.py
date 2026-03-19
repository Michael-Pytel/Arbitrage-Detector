from pyspark.sql import functions as F

def last_in_window_bid_ask(df, watermark, window_size, group_cols):
    
    last_struct = F.max(F.struct(
        F.col("event_time").alias("et"),
        F.col("bid_price").alias("bid"),
        F.col("ask_price").alias("ask")        
        )
    ).alias("last")

    aggregated = (
        df.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window_size), *[F.col(c) for c in group_cols])
        .agg(last_struct)
        .select(
            F.col("window"),
            *[F.col(c) for c in group_cols],
            F.col("last.et").alias("timestamp"),
            F.col("last.bid").alias("bid"),
            F.col("last.ask").alias("ask")
        )
    )

    return aggregated

def align_etf_crypto(etf_df, crypto_df, watermark, window_size):
    crypto_window = last_in_window_bid_ask(crypto_df, watermark, window_size, ["symbol_base"])
    etf_window = (
        etf_df.withWatermark("event_time", watermark)
            .groupBy(F.window("event_time", window_size), F.col("symbol_base"), F.col("symbol_etf"))
            .agg(F.max(F.struct(
                F.col("event_time").alias("et"),
                F.col("bid_price").alias("bid"),
                F.col("ask_price").alias("ask"),        
                F.col("units").alias("units")
                )).alias("last"))
            .select(
            "window", "symbol_base", "symbol_etf",
            F.col("last.et").alias("ts_etf"),
            F.col("last.bid").alias("etf_bid"),
            F.col("last.ask").alias("etf_ask"),
            F.col("last.units").alias("units")
        )
    )

    joined = etf_window.join(
        crypto_window.select(
            "window", "symbol_base",
            F.col("timestamp").alias("ts_crypto"),
            F.col("bid").alias("crypto_bid"),
            F.col("ask").alias("crypto_ask")
        ),
        on = ["window", "symbol_base"],
        how = "inner"
    )

    return joined