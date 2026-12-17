from pyspark.sql import SparkSession
from minio_conf import HADOOP_AWS, ajouter_minio

builder = (SparkSession.builder
           .master("spark://127.0.0.1:7077")
           .appName("SahlPay-test-minio")
           .config("spark.jars.packages", HADOOP_AWS))
spark = ajouter_minio(builder).getOrCreate()

spark.range(100).write.mode("overwrite").parquet("s3a://lake/test")
print("Lignes relues depuis MinIO :", spark.read.parquet("s3a://lake/test").count())
spark.stop()