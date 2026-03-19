from pyspark.sql import functions as F

def normalize_crypto(df):
    base_symbol = F.regexp_extract(F.col("symbol"), r"^([A-Z]+)", 1)

    crypto = (
        df.withColumn("symbol_base", F.coalesce(F.col("ref_asset"), base_symbol))
        .withColumn("symbol_crypto", F.col("symbol"))
        .withColumn("venue_crypto", F.lit("BINANCE"))
        .select("symbol_crypto", "symbol_base", "venue_crypto", "bid_price", "ask_price", "event_time")
        .filter(F.col("symbol_base").isNotNull())
    )

    return crypto

def normalize_etf(df):
    etf = (
        df.withColumn("symbol_etf", F.col("symbol"))
        .withColumn("symbol_base", F.col("ref_asset"))
        .withColumn("units", F.col("units_per_share"))
        .select("symbol_etf", "symbol_base", "units", "bid_price", "ask_price", "event_time", "ref_as_of")
        .filter(F.col("units").isNotNull() & (F.col("units") > 0))
    )
    
    return etf