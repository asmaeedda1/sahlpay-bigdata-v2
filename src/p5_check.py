import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
from pathlib import Path
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("sahlpay-check").master("spark://127.0.0.1:7077")
         .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.3.2")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def uri(p): return Path(p).resolve().as_uri()

s = spark.read.parquet(uri("lake/silver/transactions_clean"))
print("Lignes Silver :", s.count())
print("(tx_id, status) distincts :", s.select("tx_id", "status").distinct().count())

g = f"delta.`{uri('lake/gold/kpi_city_10min')}`"
spark.sql(f"SELECT * FROM {g} ORDER BY debut DESC, city").show(20, False)
spark.sql(f"DESCRIBE HISTORY {g}").select("version", "timestamp", "operation").show(10, False)
spark.stop()