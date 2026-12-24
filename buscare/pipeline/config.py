"""Configuration commune et session Spark."""
import glob
import os

SERVING_VERSION = os.getenv("SERVING_VERSION", "v1")  # seule version publiée dans PostgreSQL
LAKE = os.getenv("LAKE_PATH", "s3a://lakehouse")
VERSION = os.getenv("PIPELINE_VERSION", "v1")          # changer pour un rejeu Kappa
SHORT_H = int(os.getenv("WINDOW_SHORT_H", "6"))
LONG_H = int(os.getenv("WINDOW_LONG_H", "24"))
HORIZON_H = 48
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG_URL = os.getenv("PG_JDBC", "jdbc:postgresql://postgres:5432/buscare")
PG_PROPS = {"user": os.getenv("PG_USER", "buscare"), "password": os.getenv("PG_PASSWORD", "buscare"),
            "driver": "org.postgresql.Driver", "stringtype": "unspecified"}


def path(*parts):
    return "/".join([LAKE, VERSION, *parts])


MODEL_PATH = f"{LAKE}/models/current"


def spark_session(name):
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.appName(name)
         .master(os.getenv("SPARK_MASTER", "local[2]"))
         .config("spark.driver.memory", os.getenv("SPARK_MEMORY", "2g"))
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
         .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", "minioadmin"))
         .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", "minioadmin"))
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false"))
    jars = glob.glob(os.getenv("JARS_DIR", "/opt/jars") + "/*.jar")
    if jars:
        b = b.config("spark.jars", ",".join(jars))
    return b.getOrCreate()


def to_postgres(df, table):
    """Remplace le contenu d'une table de restitution (les droits sont conservés)."""
    (df.write.option("truncate", "true").jdbc(PG_URL, table, mode="overwrite", properties=PG_PROPS))
