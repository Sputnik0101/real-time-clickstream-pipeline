from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("clickstream-streaming").getOrCreate()
schema = StructType([
    StructField("event_time", StringType()),
    StructField("user_id", StringType()),
    StructField("product_id", StringType()),
    StructField("event_type", StringType()),
    StructField("price", DoubleType()),
])

raw = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "clickstream")
    .option("startingOffsets", "latest")
    .load())

parsed = (raw.select(from_json(col("value").cast("string"), schema).alias("j"))
    .select("j.*")
    .withColumn("event_ts", col("event_time").cast("timestamp")))

metrics = (parsed.groupBy(window(col("event_ts"), "10 minutes"), col("product_id"), col("event_type")).count())

(metrics.writeStream.outputMode("append").format("parquet")
    .option("path", "lake/gold/live_metrics")
    .option("checkpointLocation", "lake/checkpoints/live_metrics")
    .start()
    .awaitTermination())
