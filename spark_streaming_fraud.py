from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json,col,window,count
from pyspark.sql.types import *


# --------------------------------------------------
# Spark session
# --------------------------------------------------
spark = SparkSession.builder \
    .appName("RealTimeFraudDetection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --------------------------------------------------
# Schema for Kafka JSON
# --------------------------------------------------
schema = StructType([
    StructField("Transaction_id", StringType(),True),
    StructField("User_id", StringType(),True),
    StructField("Amount", DoubleType(),True),
    StructField("location", StringType(),True),
    StructField("Timestamp", StringType(),True)
])

# --------------------------------------------------
# Read from Kafka
# --------------------------------------------------
kafka_df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets","earliest")\
    .load()

# Convert binary to JSON
parsed_df=kafka_df.select(from_json(col("value").cast("string"),schema).alias("txn"))
txn_df=parsed_df.select("txn.*")

#rule 1:- if amount is greater then Rs.100000
fraud_df = txn_df.withColumn(
    "is_fraud",
    (col("amount") > 100000) | (col("location") == "FraudCountry")
)

#for rapid transaction(greater then 3)
window_df=txn_df.groupBy(window(col("Timestamp"),"1 minute"),col("user_id")) \
	.agg(count("*").alias("tnx_count")) \
	.filter(col("tnx_count")>3) \
	.withColumn("is_fraud",col("tnx_count")>3)


query = txn_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .start()

query.awaitTermination()
