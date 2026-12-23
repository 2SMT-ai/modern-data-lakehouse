"""Ajoute a PySpark les connecteurs Delta Lake et S3A (memes versions que spark/Dockerfile)."""
import os
import urllib.request

import pyspark

MVN = "https://repo1.maven.org/maven2"
JARS = [
    "io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar",
    "io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar",
    "io/delta/delta-storage-s3-dynamodb/3.2.0/delta-storage-s3-dynamodb-3.2.0.jar",
    "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar",
    "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar",
]
dest = os.path.join(os.path.dirname(pyspark.__file__), "jars")
for path in JARS:
    target = os.path.join(dest, os.path.basename(path))
    if not os.path.exists(target):
        print("telechargement", os.path.basename(path))
        urllib.request.urlretrieve(f"{MVN}/{path}", target)
