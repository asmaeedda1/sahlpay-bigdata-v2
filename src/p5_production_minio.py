import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from minio_conf import HADOOP_AWS, ajouter_minio
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder.appName("sahlpay-p5").master("spark://127.0.0.1:7077")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,"
                 "io.delta:delta-spark_2.12:3.3.2," + HADOOP_AWS)
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC"))
spark = ajouter_minio(spark).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

def uri(p): return Path(p).resolve().as_uri()
def schema(*cols):
    nums = ("amount_mad", "latitude", "longitude")
    return StructType([StructField(c, DoubleType() if c in nums else StringType()) for c in cols])

src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "transactions").option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 5000).load())
tx = (src.select(F.from_json(F.col("value").cast("string"), schema("tx_id", "type", "payer_wallet",
      "payee_id", "device_id", "city", "channel", "status", "amount_mad", "event_time")).alias("e"))
      .select("e.*").withColumn("event_time", F.to_timestamp("event_time")))

# 1) doublons
clean = tx.withWatermark("event_time", "10 minutes").dropDuplicatesWithinWatermark(["tx_id", "status"])

# 2) enrichissement
m = (spark.read.schema(schema("merchant_id", "name", "city", "category", "latitude", "longitude"))
     .json(uri("lake/bronze/history/merchants.json"))
     .select("merchant_id", "category", F.col("name").alias("merchant_name")))
band = F.when(F.col("amount_mad") < 50, "micro") \
        .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve")
silver = (clean.join(F.broadcast(m), clean.payee_id == m.merchant_id, "left")
          .withColumn("amount_band", band).withColumn("date", F.to_date("event_time")))

def start(writer, nom):
    return (writer.queryName(nom).option("checkpointLocation", f"s3a://lake/checkpoints/{nom}")
            .trigger(processingTime="30 seconds").start())

# 3) Silver
start(silver.writeStream.format("parquet").partitionBy("city", "date")
      .option("path", "s3a://lake/silver/transactions_clean"), "silver")

# 4) fenêtres
final = clean.filter(F.col("status").isin("COMPLETED", "REJECTED"))
kpi = (final.groupBy(F.window("event_time", "10 minutes"), "city")
       .agg(F.count("*").alias("nb_tx"),
            F.round(F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount_mad")).otherwise(0)), 2)
             .alias("montant_total"))
       .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
               "city", "nb_tx", "montant_total"))
start(kpi.writeStream.format("delta").outputMode("append")
      .option("path", "s3a://lake/gold/kpi_city_10min"), "gold_kpi")

rejet = (final.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
         .agg(F.round(F.avg((F.col("status") == "REJECTED").cast("int")), 4).alias("taux_rejet")))
start(rejet.writeStream.format("console").outputMode("update").option("truncate", False), "rejet_sliding")

sessions = (clean.groupBy(F.session_window("event_time", "5 minutes"), "device_id")
            .agg(F.approx_count_distinct("tx_id").alias("nb_tx"),
                 (F.max("event_time").cast("long") - F.min("event_time").cast("long")).alias("duree_s")))
start(sessions.writeStream.format("console").outputMode("append").option("truncate", False), "sessions")

spark.streams.awaitAnyTermination()