"""Configuration commune a tous les jobs Spark : session, chemins des couches, utilitaires."""
import os

from pyspark.sql import SparkSession

# --- Parametres lus dans les variables d'environnement (portabilite local -> cloud) ---
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
S3_SSL = os.getenv("S3_SSL", "false")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")

# --- Emplacement de chaque couche du lakehouse ---
BRONZE_PATH = "s3a://bronze/orders"
SILVER_PATH = "s3a://silver/orders"
GOLD_BASE = "s3a://gold"
QUARANTINE_PATH = "s3a://quarantine/orders"


def get_spark(app_name: str) -> SparkSession:
    """Cree une session Spark configuree pour Delta Lake et pour le stockage objet S3."""
    spark = (
        SparkSession.builder.appName(app_name)
        # Active Delta Lake dans Spark SQL (tables transactionnelles, MERGE, time travel)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Acces au stockage objet via le protocole s3a:// (MinIO en local, S3 sur AWS)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")  # requis pour MinIO
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", S3_SSL)
        # Peu de donnees : 8 partitions de shuffle suffisent (200 par defaut = trop lent)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "true"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def delta_table_exists(spark: SparkSession, path: str) -> bool:
    """Vrai si une table Delta existe deja a cet emplacement."""
    try:
        spark.read.format("delta").load(path).limit(0).collect()
        return True
    except Exception:
        return False
