"""Cree les buckets du lakehouse sur n'importe quel stockage compatible S3 (MinIO, AWS S3...)."""
import os
import time

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError

ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
SECRET = os.getenv("S3_SECRET_KEY", "minioadmin123")
BUCKETS = os.getenv("BUCKETS", "bronze,silver,gold,quarantine").split(",")

s3 = boto3.client(
    "s3", endpoint_url=ENDPOINT, aws_access_key_id=KEY, aws_secret_access_key=SECRET,
    region_name="us-east-1", config=Config(signature_version="s3v4"),
)

for attempt in range(30):
    try:
        existing = {b["Name"] for b in s3.list_buckets()["Buckets"]}
        for b in BUCKETS:
            if b not in existing:
                s3.create_bucket(Bucket=b)
                print(f"bucket cree : {b}")
            else:
                print(f"bucket deja present : {b}")
        break
    except (EndpointConnectionError, ClientError) as e:
        print(f"stockage pas pret ({e.__class__.__name__}), nouvel essai...")
        time.sleep(3)
else:
    raise SystemExit("Impossible de joindre le stockage objet")
