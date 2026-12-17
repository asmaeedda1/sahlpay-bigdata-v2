# SahlPay : plateforme Big Data (Spark, Kafka, GraphX, GraphFrames)

Projet Écosystème Big Data 2, EMSI 5ème année. Réalisé par Asmae Eddahbi et Yazid Taibi Allaoui (5 DDSIG6).

## Environnement (sans Docker, accord du professeur)

Tout est installé directement sous Windows :

- Java 17, Python 3.13, PySpark 3.5.9
- Apache Spark 3.5.9 standalone : 1 Master + 2 Workers (2 cœurs, 1 Go chacun)
- Apache Kafka 3.9.0 en mode KRaft, topic `transactions` (3 partitions)
- MinIO (bucket `lake`, accès S3A avec hadoop-aws 3.3.4)
- Delta Lake 3.3.2, GraphFrames 0.9.2 (`graphframes-spark3_2.12`), GraphX (inclus dans Spark, Scala 2.12)
- Python : `pip install pyspark==3.5.9 kafka-python graphframes-py==0.9.2 networkx matplotlib streamlit deltalake pandas`
  (GraphFrames : `pip install --no-deps graphframes-py==0.9.2`)

## Contenu

- `producer.py` : générateur (`--mode file --n 50000` ou `--mode kafka --rate 20`)
- `src/p1_cluster.py` à `src/p6_graphframes.py` : parties 1 à 6
- `src/*_minio.py` et `src/minio_conf.py` : parties 3, 4 et 5 écrivant dans MinIO (`s3a://lake/`)
- `graphx/GraphXAnalysis.scala` : analyse GraphX (Scala)
- `src/mesures.py` : débit et latence ; `src/dashboard.py` : tableau de bord conformité (Streamlit)

## Lancement (une fenêtre PowerShell par composant)

1. Master : `& "$env:SPARK_HOME\bin\spark-class.cmd" org.apache.spark.deploy.master.Master -h 127.0.0.1`
2. Deux Workers : `& "$env:SPARK_HOME\bin\spark-class.cmd" org.apache.spark.deploy.worker.Worker -c 2 -m 1G spark://127.0.0.1:7077`
3. Kafka : `cd C:\kafka` puis `.\bin\windows\kafka-server-start.bat .\config\kraft\server.properties`
4. MinIO : définir `MINIO_ROOT_USER` et `MINIO_ROOT_PASSWORD`, puis `minio.exe server <dossier> --console-address ":9001"` ; créer le bucket avec `mc mb local/lake`
5. Données : `python producer.py --mode file --n 50000`, copier les fichiers dans `lake/bronze/history/`
6. Parties 1 à 3 : `python src\p1_cluster.py`, `p2_rdd.py`, `p3_sql.py` (ou `p3_sql_minio.py`)
7. Producteur : `python producer.py --mode kafka --rate 20`
8. Parties 4 et 5 : `python src\p4_streaming.py`, puis `python src\p5_production.py` (ou les versions `_minio`) ; contrôle : `python src\p5_check.py`
9. Partie 6 : `python src\p6_graphframes.py` ; GraphX : `& "$env:SPARK_HOME\bin\spark-shell.cmd" --master spark://127.0.0.1:7077 -i graphx\GraphXAnalysis.scala`
10. Dashboard : `python -m streamlit run src\dashboard.py`

## Limites

La partie 6 et le tableau de bord lisent le Silver local. Les mesures et la preuve de reprise après arrêt viennent de l'exécution locale. Voir le rapport PDF.
