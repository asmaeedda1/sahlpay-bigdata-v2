import os, sys, json, time
os.environ["PYSPARK_PYTHON"] = sys.executable
from pathlib import Path
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("sahlpay-p2")
         .master("spark://127.0.0.1:7077")
         .config("spark.default.parallelism", "4").getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("ERROR")

src = Path("lake/bronze/history/transactions_history.jsonl").resolve().as_uri()
t0 = time.time()

done = (sc.textFile(src).map(json.loads)
        .filter(lambda e: e["status"] == "COMPLETED")
        .map(lambda e: (e["tx_id"], e))
        .reduceByKey(lambda a, b: a)          # supprime les doublons
        .values().cache())

stats = (done.map(lambda e: (e["city"], (e["amount_mad"], 1)))
         .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))

print(f"{'Ville':12}{'Total MAD':>16}{'Nb':>8}{'Moyenne':>10}")
for city, (s, n) in sorted(stats.collect(), key=lambda x: -x[1][0]):
    print(f"{city:12}{s:16,.2f}{n:8}{s/n:10.2f}")

top = (done.filter(lambda e: e["type"] == "P2M")
       .map(lambda e: (e["payee_id"], 1))
       .reduceByKey(lambda a, b: a + b)
       .takeOrdered(5, key=lambda x: -x[1]))
print("Top 5 commerçants :", top)
print(f"Temps RDD : {time.time() - t0:.2f} s")
print(stats.toDebugString().decode())

input("Capture le DAG sur http://localhost:4040 puis appuie sur Entrée...")
spark.stop()