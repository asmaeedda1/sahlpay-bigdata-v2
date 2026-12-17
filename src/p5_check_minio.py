from pyspark.sql import SparkSession
from minio_conf import HADOOP_AWS, ajouter_minio

builder = (SparkSession.builder.appName("sahlpay-p5-check").master("spark://127.0.0.1:7077")
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.3.2," + HADOOP_AWS)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4"))
spark = ajouter_minio(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

silver = spark.read.parquet("s3a://lake/silver/transactions_clean")
print("Silver :", silver.count(), "| distincts :", silver.select("tx_id", "status").distinct().count())
spark.read.format("delta").load("s3a://lake/gold/kpi_city_10min").orderBy("debut", "city").show(10, False)
spark.sql("DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min`") \
     .select("version", "timestamp", "operation").show(10, False)
spark.stop()