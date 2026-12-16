# SahlPay : paiements en temps reel et detection d'anomalies

Environnement : Windows, Java 17, Spark 3.5.9 (standalone, 2 workers), Kafka 3.9.0,
Delta 3.3.2, GraphFrames 0.9.2. Docker et MinIO non utilises : le lac est le dossier `lake/`.

## Installation
    pip install pyspark==3.5.9 kafka-python graphframes-py==0.9.2 numpy networkx matplotlib

## Lancement
1. Demarrer un Master (127.0.0.1:7077) et 2 Workers (2 coeurs, 1 Go).
2. Donnees : `python producer.py --mode file --n 50000`, puis copier
   `data/transactions_history.jsonl` et `data/merchants.json` dans `lake/bronze/history/`.
3. Batch : `python src/p1_cluster.py`, `python src/p2_rdd.py`, `python src/p3_sql.py`
4. Demarrer Kafka, creer le topic `transactions` (3 partitions), puis
   `$env:KAFKA="localhost:9092"; python producer.py --mode kafka --rate 20`
5. Streaming : `python src/p4_streaming.py`, puis `python src/p5_production.py`
6. Controle et mesures : `python src/p5_check.py`, `python src/mesures.py`
7. Graphes : `python src/p6_graphframes.py`, puis `spark-shell -i graphx/GraphXAnalysis.scala`
