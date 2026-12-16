import os, sys, json, time
os.environ["PYSPARK_PYTHON"] = sys.executable
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("sahlpay-p6").master("spark://127.0.0.1:7077")
         .config("spark.jars.packages", "io.graphframes:graphframes-spark3_2.12:0.9.2")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
from graphframes import GraphFrame

def uri(p): return Path(p).resolve().as_uri()
SEUIL_DEVICE, SEUIL_COLLECTEUR = 3, 20

tx = (spark.read.parquet(uri("lake/silver/transactions_clean"))
      .filter("status = 'COMPLETED'").dropDuplicates(["tx_id"]).cache())
p2p, p2m = tx.filter("type = 'P2P'"), tx.filter("type = 'P2M'")

def sommets(df, col, genre):
    return df.select(F.col(col).alias("id")).withColumn("type", F.lit(genre))

vertices = (sommets(tx, "payer_wallet", "wallet").union(sommets(p2p, "payee_id", "wallet"))
            .union(sommets(tx, "device_id", "device"))
            .union(sommets(p2m, "payee_id", "merchant")).distinct().cache())

def aretes(df, src, dst, rel):
    return (df.groupBy(F.col(src).alias("src"), F.col(dst).alias("dst"))
            .agg(F.count("*").alias("nb"), F.round(F.sum("amount_mad"), 2).alias("montant"))
            .withColumn("relationship", F.lit(rel)))

edges = (aretes(tx, "payer_wallet", "device_id", "USES_DEVICE")
         .union(aretes(p2m, "payer_wallet", "payee_id", "PAYS"))
         .union(aretes(p2p, "payer_wallet", "payee_id", "TRANSFERS_TO")).cache())

vertices.groupBy("type").count().show()
edges.groupBy("relationship").count().show()
ids = vertices.select("id")
orph = (edges.join(ids.withColumnRenamed("id", "src"), "src", "left_anti").count()
        + edges.join(ids.withColumnRenamed("id", "dst"), "dst", "left_anti").count())
print("Arêtes orphelines :", orph)
vertices.write.mode("overwrite").parquet(uri("lake/gold/graph_tables/vertices"))
edges.write.mode("overwrite").parquet(uri("lake/gold/graph_tables/edges"))

t0 = time.time()
g = GraphFrame(vertices, edges)
use = GraphFrame(vertices, edges.filter("relationship = 'USES_DEVICE'"))
tr = GraphFrame(vertices, edges.filter("relationship = 'TRANSFERS_TO'"))

print("Motif 1 : appareils partagés")
(use.find("(a)-[]->(d); (b)-[]->(d)").filter("a.id < b.id")
 .select(F.col("d.id").alias("appareil"), F.col("a.id").alias("compte_1"),
         F.col("b.id").alias("compte_2")).show(10))

print("Motif 2 : transferts circulaires")
cycles = (tr.find("(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)")
          .filter("a.id < b.id AND a.id < c.id AND b.id != c.id")
          .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"))
          .distinct().cache())
cycles.show(20)

chaines = (g.find("(a)-[x]->(b); (b)-[y]->(m)")
           .filter("x.relationship = 'TRANSFERS_TO' AND y.relationship = 'PAYS'"))
print("Motif 3 : chaînes compte -> compte -> commerçant :", chaines.count())

print("Degrés entrants les plus élevés")
tr.inDegrees.orderBy(F.desc("inDegree")).show(5)
tr.degrees.write.mode("overwrite").parquet(uri("lake/gold/graph_tables/degrees_graphframes"))

def cas(df, genre):
    return df.select("id", F.col("valeur").cast("long").alias("valeur")) \
             .withColumn("type_anomalie", F.lit(genre))

appareils = (edges.filter("relationship = 'USES_DEVICE'").groupBy(F.col("dst").alias("id"))
             .agg(F.count("*").alias("valeur")).filter(F.col("valeur") >= SEUIL_DEVICE))
collecteurs = tr.inDegrees.withColumnRenamed("inDegree", "valeur") \
                .filter(F.col("valeur") >= SEUIL_COLLECTEUR)
en_cycle = cycles.select(F.explode(F.array("a", "b", "c")).alias("id")) \
                 .distinct().withColumn("valeur", F.lit(1))

anom = (cas(appareils, "appareil_partage").union(cas(collecteurs, "compte_collecteur"))
        .union(cas(en_cycle, "cycle")).cache())
anom.orderBy("type_anomalie", F.desc("valeur")).show(60, False)
anom.write.mode("overwrite").partitionBy("type_anomalie").parquet(uri("lake/gold/graph_analysis"))
print(f"Temps GraphFrames : {time.time() - t0:.2f} s")

# Comparaison avec les scénarios injectés par le générateur
verite = json.load(open("data/ground_truth.json"))
attendu = {"appareil_partage": set(verite["shared_device"]),
           "compte_collecteur": set(verite["collectors"]),
           "cycle": {w for c in verite["cycles"] for w in c}}
for genre, exp in attendu.items():
    trouve = {r.id for r in anom.filter(F.col("type_anomalie") == genre).collect()}
    print(f"{genre} : retrouvés {len(trouve & exp)}/{len(exp)}, faux positifs {len(trouve - exp)}")

# Dessin du sous-graphe suspect
import networkx as nx, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
suspects = [r.id for r in anom.filter("type_anomalie != 'compte_collecteur'").collect()]
lignes = edges.filter(
    ((F.col("relationship") == "USES_DEVICE") & F.col("dst").isin(suspects)) |
    ((F.col("relationship") == "TRANSFERS_TO") & F.col("src").isin(suspects)
     & F.col("dst").isin(suspects))).collect()
G = nx.DiGraph([(r.src, r.dst) for r in lignes])
plt.figure(figsize=(14, 10))
nx.draw(G, nx.spring_layout(G, seed=3, k=0.8), with_labels=True, font_size=8, node_size=500,
        node_color=["tomato" if n.startswith("D-") else "skyblue" for n in G])
os.makedirs("captures", exist_ok=True)
plt.savefig("captures/sous_graphe_suspect.png", dpi=150)
spark.stop()