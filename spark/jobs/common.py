"""Configuration commune a tous les jobs Spark : session, chemins des couches, utilitaires.

Le meme code tourne en local (MinIO) et sur AWS (S3) : tout se pilote par variables d'environnement.

    Local (defaut)                         AWS (docker-compose.cloud.yml)
    S3_ENDPOINT=http://minio:9000          S3_ENDPOINT=https://s3.<region>.amazonaws.com
    S3_ACCESS_KEY / S3_SECRET_KEY          vides -> role IAM de l'instance EC2 (aucun secret)
    S3_PATH_STYLE=true, S3_SSL=false       S3_PATH_STYLE=false, S3_SSL=true
    buckets : bronze, silver...            BUCKET_BRONZE=lakehouse-bronze-<compte>, ...
    (rien)                                 DELTA_DYNAMODB_TABLE=... -> ecritures concurrentes sures
"""
import os

from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders")


def get_paths(env=None) -> dict:
    """Emplacement de chaque couche. Les noms de buckets viennent de l'environnement."""
    env = os.environ if env is None else env
    bucket = {layer: env.get(f"BUCKET_{layer.upper()}", layer)
              for layer in ("bronze", "silver", "gold", "quarantine")}
    return {
        "bronze": f"s3a://{bucket['bronze']}/orders",
        "bronze_checkpoint": f"s3a://{bucket['bronze']}/_checkpoints/orders",
        "silver": f"s3a://{bucket['silver']}/orders",
        "silver_checkpoint": f"s3a://{bucket['silver']}/_checkpoints/orders",
        "gold": f"s3a://{bucket['gold']}",
        "quarantine": f"s3a://{bucket['quarantine']}/orders",
    }


_PATHS = get_paths()
BRONZE_PATH = _PATHS["bronze"]
BRONZE_CHECKPOINT = _PATHS["bronze_checkpoint"]
SILVER_PATH = _PATHS["silver"]
SILVER_CHECKPOINT = _PATHS["silver_checkpoint"]
GOLD_BASE = _PATHS["gold"]
QUARANTINE_PATH = _PATHS["quarantine"]


def build_conf(env=None) -> dict:
    """Configuration Spark (fonction pure : facile a tester sans demarrer Spark)."""
    env = os.environ if env is None else env
    conf = {
        # Delta Lake : tables transactionnelles, MERGE, time travel
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        # Acces au stockage objet via s3a:// (MinIO ou AWS S3)
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": env.get("S3_ENDPOINT", "http://minio:9000"),
        "spark.hadoop.fs.s3a.path.style.access": env.get("S3_PATH_STYLE", "true"),  # true pour MinIO
        "spark.hadoop.fs.s3a.connection.ssl.enabled": env.get("S3_SSL", "false"),
        # Peu de donnees : 8 partitions de shuffle suffisent (200 par defaut = trop lent)
        "spark.sql.shuffle.partitions": "8",
        "spark.sql.session.timeZone": "UTC",
        "spark.ui.enabled": env.get("SPARK_UI_ENABLED", "true"),
    }

    access_key = env.get("S3_ACCESS_KEY", "minioadmin")
    if access_key:  # local : cles statiques
        conf["spark.hadoop.fs.s3a.aws.credentials.provider"] = \
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        conf["spark.hadoop.fs.s3a.access.key"] = access_key
        conf["spark.hadoop.fs.s3a.secret.key"] = env.get("S3_SECRET_KEY", "minioadmin123")
    else:  # cloud : role IAM de l'instance, aucun secret dans le code ni dans l'environnement
        conf["spark.hadoop.fs.s3a.aws.credentials.provider"] = \
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"

    # S3 n'a pas de verrou natif : sans precaution, deux jobs qui ecrivent la meme table Delta
    # (ex. streaming + maintenance) peuvent se marcher dessus. DynamoDB sert d'arbitre.
    ddb_table = env.get("DELTA_DYNAMODB_TABLE", "")
    if ddb_table:
        for scheme in ("s3", "s3a"):
            conf[f"spark.delta.logStore.{scheme}.impl"] = "io.delta.storage.S3DynamoDBLogStore"
        conf["spark.io.delta.storage.S3DynamoDBLogStore.ddb.tableName"] = ddb_table
        conf["spark.io.delta.storage.S3DynamoDBLogStore.ddb.region"] = env.get("AWS_REGION", "eu-west-1")
    return conf


def get_spark(app_name: str) -> SparkSession:
    """Cree une session Spark configuree pour Delta Lake et pour le stockage objet S3."""
    builder = SparkSession.builder.appName(app_name)
    for key, value in build_conf().items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def delta_table_exists(spark: SparkSession, path: str) -> bool:
    """Vrai si une table Delta existe deja a cet emplacement."""
    try:
        spark.read.format("delta").load(path).limit(0).collect()
        return True
    except Exception:
        return False
