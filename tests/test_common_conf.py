"""Tests de la configuration Spark : meme code en local (MinIO) et dans le cloud (S3)."""
from common import build_conf, get_paths

CRED = "spark.hadoop.fs.s3a.aws.credentials.provider"


def test_local_uses_static_keys_and_path_style():
    conf = build_conf({"S3_ENDPOINT": "http://minio:9000", "S3_ACCESS_KEY": "minioadmin",
                       "S3_SECRET_KEY": "secret"})
    assert conf[CRED].endswith("SimpleAWSCredentialsProvider")
    assert conf["spark.hadoop.fs.s3a.access.key"] == "minioadmin"
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert "spark.delta.logStore.s3a.impl" not in conf          # pas de DynamoDB en local


def test_cloud_uses_instance_role_and_no_secret():
    conf = build_conf({"S3_ENDPOINT": "https://s3.eu-west-1.amazonaws.com", "S3_ACCESS_KEY": "",
                       "S3_SECRET_KEY": "", "S3_PATH_STYLE": "false", "S3_SSL": "true"})
    assert conf[CRED].endswith("DefaultAWSCredentialsProviderChain")
    assert "spark.hadoop.fs.s3a.access.key" not in conf
    assert "spark.hadoop.fs.s3a.secret.key" not in conf
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "false"


def test_dynamodb_log_store_enabled_when_table_given():
    conf = build_conf({"S3_ACCESS_KEY": "", "DELTA_DYNAMODB_TABLE": "lakehouse-delta-log",
                       "AWS_REGION": "eu-west-1"})
    assert conf["spark.delta.logStore.s3a.impl"] == "io.delta.storage.S3DynamoDBLogStore"
    assert conf["spark.io.delta.storage.S3DynamoDBLogStore.ddb.tableName"] == "lakehouse-delta-log"
    assert conf["spark.io.delta.storage.S3DynamoDBLogStore.ddb.region"] == "eu-west-1"


def test_default_bucket_names_are_the_local_ones():
    paths = get_paths({})
    assert paths["bronze"] == "s3a://bronze/orders"
    assert paths["quarantine"] == "s3a://quarantine/orders"
    assert paths["gold"] == "s3a://gold"


def test_bucket_names_follow_environment():
    paths = get_paths({"BUCKET_BRONZE": "lakehouse-bronze-123", "BUCKET_GOLD": "lakehouse-gold-123"})
    assert paths["bronze"] == "s3a://lakehouse-bronze-123/orders"
    assert paths["bronze_checkpoint"] == "s3a://lakehouse-bronze-123/_checkpoints/orders"
    assert paths["gold"] == "s3a://lakehouse-gold-123"
