# Simple PySpark batch preprocessing example
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, hour
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml import Pipeline

spark = SparkSession.builder.appName("preprocess-batch").getOrCreate()
df = spark.read.option("header",True).csv("data/sample.csv")

df = df.withColumn("amount", col("amount").cast("double"))                .withColumn("timestamp", col("timestamp").cast("timestamp"))
df = df.na.fill({"amount": 0.0, "category": "unknown"})
df = df.dropDuplicates(["id"])
df = df.withColumn("hour", hour(col("timestamp")))

assembler = VectorAssembler(inputCols=["amount","hour"], outputCol="features_vec")
scaler = StandardScaler(inputCol="features_vec", outputCol="scaled_features", withStd=True, withMean=False)
pipeline = Pipeline(stages=[assembler, scaler])
model = pipeline.fit(df)
df_transformed = model.transform(df)
df_transformed.select("id","scaled_features").show(10,truncate=False)
spark.stop()
