from pyspark.sql import functions as F

def read_topic(spark, bootstrap, topic, schema):
    
    raw_stream = (
        spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "latest")
           .load()
        )
    
    parsed = raw_stream.select(F.from_json(F.col("value").cast("string"), schema).alias("quotes")).select("quotes.*")

    #Cleaning alpaca timestamp (it has sometimes nanoseconds -> microseconds precision is enough)
    timestamp_clean = F.regexp_replace(F.col("ts"), r"(\.\d{6})\d+Z$", r"\1Z")

    df = (parsed
          .withColumn("event_time", F.to_timestamp(timestamp_clean))
          .filter(F.col("event_type") == F.lit("quote"))
          .filter(F.col("event_time").isNotNull())
          .filter(F.col("bid_price").isNotNull() & F.col("ask_price").isNotNull())
    )

    return df

def write_topic(df, bootstrap, topic, checkpoint_loc):

    out = df.select(F.to_json(F.struct(*[F.col(c) for c in df.columns])).alias("value"), 
                    F.lit(topic).alias("key"))
    
    return (
        out.writeStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("topic", topic)
           .option("checkpointLocation", checkpoint_loc)
           .outputMode("append")
           .start()
    )