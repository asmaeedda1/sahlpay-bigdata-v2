import org.apache.spark.graphx._
import spark.implicits._

spark.sparkContext.setLogLevel("ERROR")
val t0 = System.currentTimeMillis()
val v = spark.read.parquet("lake/gold/graph_tables/vertices")
val e = spark.read.parquet("lake/gold/graph_tables/edges").filter($"relationship" === "TRANSFERS_TO")

// identifiant numerique (Long) unique par sommet
val ids = v.select("id").as[String].rdd.zipWithUniqueId().cache()
val edgesRDD = e.select("src", "dst", "nb").as[(String, String, Long)].rdd
  .map { case (s, d, n) => (s, (d, n)) }.join(ids)
  .map { case (_, ((d, n), sid)) => (d, (sid, n)) }.join(ids)
  .map { case (_, ((sid, n), did)) => Edge(sid, did, n) }
val used = edgesRDD.flatMap(x => Seq(x.srcId, x.dstId)).distinct().map(i => (i, ()))
val verticesRDD = ids.map(_.swap).join(used).mapValues(_._1)
val graph = Graph(verticesRDD, edgesRDD).cache()
println(s"Sommets: ${graph.numVertices}  Aretes: ${graph.numEdges}")

val names = graph.vertices
def named[T: scala.reflect.ClassTag](r: org.apache.spark.rdd.RDD[(VertexId, T)]) =
  r.join(names).map { case (_, (x, n)) => (n, x) }

println("--- Degres ---")
val degrees = named[Int](graph.degrees).toDF("id", "deg_graphx")
degrees.orderBy($"deg_graphx".desc).show(10)
degrees.write.mode("overwrite").parquet("lake/gold/graph_tables/degrees_graphx")

println("--- Composantes connexes (tailles) ---")
val cc = named[VertexId](graph.connectedComponents().vertices).toDF("id", "composante")
cc.groupBy("composante").count().orderBy($"count".desc).show(10)
cc.write.mode("overwrite").parquet("lake/gold/graph_tables/components_graphx")

println("--- PageRank ---")
val pr = named[Double](graph.pageRank(0.001).vertices).toDF("id", "pagerank")
pr.orderBy($"pagerank".desc).show(15)
pr.write.mode("overwrite").parquet("lake/gold/graph_tables/pagerank_graphx")
println(s"Temps GraphX : ${(System.currentTimeMillis() - t0) / 1000.0} s")

println("--- Comparaison GraphFrames / GraphX ---")
val gf = spark.read.parquet("lake/gold/graph_tables/degrees_graphframes").withColumnRenamed("degree", "deg_graphframes")
val j = gf.join(degrees, Seq("id"), "full_outer")
j.orderBy($"deg_graphframes".desc).show(10)
val ecarts = j.filter($"deg_graphframes".isNull || $"deg_graphx".isNull || $"deg_graphframes" =!= $"deg_graphx").count()
println(s"Sommets compares : ${j.count()}  Ecarts : $ecarts")
System.exit(0)