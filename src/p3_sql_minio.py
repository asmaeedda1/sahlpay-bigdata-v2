import os, sys, time
os.environ["PYSPARK_PYTHON"] = sys.executable
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from minio_conf import HADOOP_AWS, ajouter_minio
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder.appName("sahlpay-p3").master("spark://127.0.0.1:7077")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC").config("spark.jars.packages", HADOOP_AWS))
spark = ajouter_minio(spark).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

def uri(p): return Path(p).resolve().as_uri()
def schema(*cols):
    nums = ("amount_mad", "latitude", "longitude")
    return StructType([StructField(c, DoubleType() if c in nums else StringType()) for c in cols])

tx = spark.read.schema(schema("tx_id", "type", "payer_wallet", "payee_id", "device_id", "city",
     "channel", "status", "amount_mad", "event_time")).json(uri("lake/bronze/history/transactions_history.jsonl"))
m = spark.read.schema(schema("merchant_id", "name", "city", "category", "latitude", "longitude")) \
     .json(uri("lake/bronze/history/merchants.json"))

clean = tx.dropDuplicates(["tx_id", "status"]).withColumn("event_time", F.to_timestamp("event_time"))
done = clean.filter("status = 'COMPLETED'")

# 1) DataFrame puis SQL
t = time.time()
done.groupBy("city").agg(F.round(F.sum("amount_mad"), 2).alias("total"),
                         F.round(F.avg("amount_mad"), 2).alias("moyenne")).show()
print(f"Temps DataFrame : {time.time()-t:.2f} s")
done.createOrReplaceTempView("done")
t = time.time()
spark.sql("SELECT city, ROUND(SUM(amount_mad),2) total, ROUND(AVG(amount_mad),2) moyenne "
          "FROM done GROUP BY city").show()
print(f"Temps SQL : {time.time()-t:.2f} s")

# 2) Jointure avec les commerçants
joined = done.filter("type = 'P2M'").join(
    m.withColumnRenamed("city", "merchant_city"), F.col("payee_id") == F.col("merchant_id"))
joined.groupBy("category", "merchant_city").agg(F.round(F.sum("amount_mad"), 2).alias("total")) \
      .orderBy(F.desc("total")).show(20)

# 3) UDF contre when/otherwise
@F.udf(StringType())
def amount_band(a):
    return "micro" if a < 50 else "standard" if a <= 2000 else "eleve"

sans_udf = F.when(F.col("amount_mad") < 50, "micro") \
            .when(F.col("amount_mad") <= 2000, "standard").otherwise("eleve")
for nom, col in (("UDF", amount_band("amount_mad")), ("when/otherwise", sans_udf)):
    t = time.time()
    done.withColumn("amount_band", col).groupBy("amount_band").count().show()
    print(f"Temps {nom} : {time.time()-t:.2f} s")

# 4) Couche Silver et plan d'exécution
clean.withColumn("amount_band", sans_udf).write.mode("overwrite") \
     .partitionBy("city").parquet("s3a://lake/silver/transactions_history")
joined.explain(True)

input("Fais tes captures sur http://localhost:4040 puis appuie sur Entrée...")
spark.stop()