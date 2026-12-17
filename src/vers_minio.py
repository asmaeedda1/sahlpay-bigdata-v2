import re
from pathlib import Path

for nom in ("p3_sql", "p4_streaming", "p5_production"):
    code = Path(f"src/{nom}.py").read_text(encoding="utf-8-sig")
    code = code.replace("functions as F\n",
                        "functions as F\nfrom minio_conf import HADOOP_AWS, ajouter_minio\n", 1)
    if nom == "p3_sql":
        code = code.replace('.getOrCreate())',
                            '.config("spark.jars.packages", HADOOP_AWS))', 1)
    else:
        code = code.replace(':3.5.9")', ':3.5.9," + HADOOP_AWS)')
        code = code.replace(':3.3.2")', ':3.3.2," + HADOOP_AWS)')
        code = code.replace('.getOrCreate())', ')', 1)
    code = code.replace("spark.sparkContext.setLogLevel",
                        "spark = ajouter_minio(spark).getOrCreate()\nspark.sparkContext.setLogLevel", 1)
    code = re.sub(r'uri\((f?)"lake/(silver|gold|checkpoints|bronze/transactions_raw)([^"]*)"\)',
                  r'\1"s3a://lake/\2\3"', code)
    Path(f"src/{nom}_minio.py").write_text(code, encoding="utf-8")
    print(f"src/{nom}_minio.py : {code.count('s3a://')} chemins MinIO")