# Spark Structured Streaming consumer reading from Kafka and computing 1-minute averages.
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg
from pyspark.sql.types import StructType, StringType, LongType, DoubleType

spark = SparkSession.builder.appName("kafka-stream").getOrCreate()

schema = StructType()             .add("sensor_id", StringType())             .add("ts", LongType())             .add("value", DoubleType())

df = spark.readStream.format("kafka")             .option("kafka.bootstrap.servers", "localhost:9092")             .option("subscribe", "sensor-data")             .option("startingOffsets", "latest")             .load()

json_df = df.selectExpr("CAST(value AS STRING) as json_str")
parsed = json_df.select(from_json(col("json_str"), schema).alias("data")).select("data.*")
parsed = parsed.withColumn("event_time", (col("ts")/1000).cast("timestamp"))

agg = parsed.groupBy(window(col("event_time"), "1 minute"), col("sensor_id")).agg(avg("value").alias("avg_val"))

query = agg.writeStream.outputMode("complete").format("console").start()
query.awaitTermination()
