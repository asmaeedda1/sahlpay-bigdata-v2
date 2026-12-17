# Configuration commune pour accéder à MinIO
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"

CONF = {
    "spark.hadoop.fs.s3a.endpoint": "http://127.0.0.1:9000",
    "spark.hadoop.fs.s3a.access.key": "minioadmin",
    "spark.hadoop.fs.s3a.secret.key": "minioadmin123",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
}

def ajouter_minio(builder):
    for cle, valeur in CONF.items():
        builder = builder.config(cle, valeur)
    return builder