import argparse
import os
from pyspark.sql import SparkSession

# Recoger los parámetros que enviará Airflow
parser = argparse.ArgumentParser()
parser.add_argument("--tabla")
parser.add_argument("--inicio")
parser.add_argument("--fin")
parser.add_argument("--grafo")
args = parser.parse_args()

# Iniciar Spark (con la configuración de MinIO que ya dominamos)
spark = SparkSession.builder \
    .appName(f"ExportadorGrafo_{args.grafo}") \
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.iceberg:iceberg-aws-bundle:1.4.3") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.local.type", "rest") \
    .config("spark.sql.catalog.local.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.local.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.local.warehouse", "s3://warehouse/") \
    .config("spark.sql.catalog.local.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.local.s3.path-style-access", "true") \
    .getOrCreate()

# 1. Leer y Filtrar
df = spark.table(args.tabla)
df_filtrado = df.filter((df.event_time >= args.inicio) & (df.event_time <= args.fin))

# 2. Preparar datos para el grafo (Nodos y Relaciones)
df_grafo = df_filtrado.select("card_id", "merchant_id", "amount", "status").dropDuplicates()

# 3. Guardar en la carpeta compartida con Neo4j
out_dir = "/home/jovyan/work/neo4j_import"
os.makedirs(out_dir, exist_ok=True)
out_file = f"{out_dir}/nodos_{args.grafo}.csv"

# Convertimos a Pandas para escribir un solo archivo CSV limpio
df_grafo.toPandas().to_csv(out_file, index=False)
print(f"Archivo exportado para Neo4j en: {out_file}")