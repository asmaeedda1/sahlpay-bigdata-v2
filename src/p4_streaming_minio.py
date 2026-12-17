import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from minio_conf import HADOOP_AWS, ajouter_minio
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder.appName("sahlpay-p4").master("spark://127.0.0.1:7077")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9," + HADOOP_AWS)
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC"))
spark = ajouter_minio(spark).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

def uri(p): return Path(p).resolve().as_uri()
cols = ["tx_id", "type", "payer_wallet", "payee_id", "device_id", "city",
        "channel", "status", "amount_mad", "event_time"]
schema = StructType([StructField(c, DoubleType() if c == "amount_mad" else StringType()) for c in cols])

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "transactions").load()
       .selectExpr("CAST(value AS STRING) AS json"))
tx = (raw.select(F.from_json("json", schema).alias("e")).select("e.*")
      .withColumn("event_time", F.to_timestamp("event_time")))

def console(df, nom, mode, secondes):
    return (df.writeStream.queryName(nom).format("console").outputMode(mode)
            .option("truncate", False).option("numRows", 10)
            .trigger(processingTime=f"{secondes} seconds").start())

# flux brut + couche Bronze
console(tx.select("tx_id", "city", "status", "amount_mad", "event_time"), "brut", "append", 10)
(raw.writeStream.queryName("bronze").format("text")
 .option("path", "s3a://lake/bronze/transactions_raw")
 .option("checkpointLocation", "s3a://lake/checkpoints/bronze")
 .trigger(processingTime="10 seconds").start())

# nombre par ville et statut
console(tx.withWatermark("event_time", "10 minutes").groupBy("city", "status").count(),
        "ville_statut", "complete", 20)

# exemples d'événements en retard de plus de 10 minutes
console(tx.withColumn("retard_min", F.round((F.unix_timestamp(F.current_timestamp())
        - F.unix_timestamp("event_time")) / 60, 1))
        .filter("retard_min > 10").select("tx_id", "status", "event_time", "retard_min"),
        "retards", "append", 20)

# effet du watermark
q = console(tx.withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "1 minute"), "city").count(),
            "watermark", "update", 20)
while q.isActive:
    q.awaitTermination(20)
    p = q.lastProgress
    if p and p.get("stateOperators"):
        print("WATERMARK:", p.get("eventTime", {}).get("watermark"),
              "| écartés:", p["stateOperators"][0]["numRowsDroppedByWatermark"], flush=True)