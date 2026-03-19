# etf_arb/schemas.py
from pyspark.sql import types as T

QUOTE_SCHEMA = T.StructType([
    T.StructField("symbol", T.StringType()),
    T.StructField("bid_exchange", T.StringType()),
    T.StructField("bid_price", T.DoubleType()),
    T.StructField("bid_size", T.DoubleType()),
    T.StructField("ask_exchange", T.StringType()),
    T.StructField("ask_price", T.DoubleType()),
    T.StructField("ask_size", T.DoubleType()),
    T.StructField("conditions", T.ArrayType(T.StringType())),
    T.StructField("tape", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("alpaca_type", T.StringType()),
    T.StructField("ref_asset", T.StringType()),
    T.StructField("units_per_share", T.DoubleType()),
    T.StructField("ref_as_of", T.StringType()),
    T.StructField("ref_missing", T.BooleanType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("source_stream", T.StringType()),
])