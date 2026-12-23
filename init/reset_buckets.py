"""Vide les buckets des couches DERIVEES (silver, gold, quarantine) pour tout rejouer depuis Bronze.
Bronze n'est jamais touche : c'est la source de verite."""
import os

import boto3
from botocore.client import Config

s3 = boto3.client(
    "s3", endpoint_url=os.getenv("S3_ENDPOINT", "http://minio:9000"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY", "minioadmin123"),
    region_name="us-east-1", config=Config(signature_version="s3v4"),
)
for bucket in os.getenv("BUCKETS_TO_EMPTY", "silver,gold,quarantine").split(","):
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objs})
            deleted += len(objs)
    print(f"{bucket} : {deleted} objets supprimes")
