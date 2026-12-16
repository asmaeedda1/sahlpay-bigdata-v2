import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("sahlpay-p1")
         .master("spark://127.0.0.1:7077").getOrCreate())
sc = spark.sparkContext

print("Version Spark      :", spark.version)
print("Master             :", sc.master)
print("appName            :", sc.appName)
print("defaultParallelism :", sc.defaultParallelism)
print("Test               :", sc.parallelize(range(100), 4).sum())

input("Fais ta capture puis appuie sur Entrée...")
spark.stop()