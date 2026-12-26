import csv

with open("/app/data/rules/fraud_thresholds.csv") as f:
    rules = list(csv.DictReader(f))
threshold = float(next(r["amount_threshold"] for r in rules if r["rule_name"] == "high_amount_all"))

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, sum as _sum, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (
    SparkSession.builder
    .appName("BankFraudDetection")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("card_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("merchant_category", StringType()),
    StructField("location", StringType()),
    StructField("timestamp", StringType()),
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "bank_transactions")
    .option("startingOffsets", "latest")
    .load()
)

transactions = (
    raw.selectExpr("CAST(value AS STRING)")
    .select(from_json(col("value"), schema).alias("tx"))
    .select("tx.*")
)

rules = pd.read_csv("/app/data/rules/fraud_thresholds.csv")
threshold = float(rules.loc[rules["rule_name"] == "high_amount_all", "amount_threshold"].iloc[0])

flagged = transactions.withColumn(
    "is_fraud_suspected",
    when(col("amount") > threshold, True).otherwise(False)
)

query = (
    flagged.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "/app/data/output")
    .option("checkpointLocation", "/tmp/spark-checkpoint")
    .start()
)

query.awaitTermination()