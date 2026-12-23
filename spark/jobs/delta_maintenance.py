"""Maintenance Delta : OPTIMIZE (compactage) puis VACUUM (nettoyage) sur toutes les tables."""
import os
import sys

from common import BRONZE_PATH, GOLD_BASE, QUARANTINE_PATH, SILVER_PATH, delta_table_exists, get_spark

RETAIN_HOURS = int(os.getenv("VACUUM_RETAIN_HOURS", "168"))  # 7 jours : permet le time travel recent
TABLES = [BRONZE_PATH, SILVER_PATH, QUARANTINE_PATH] + [
    f"{GOLD_BASE}/{t}" for t in
    ["sales_by_city_window", "top_products_daily", "payment_mix_daily", "dq_metrics", "dq_batches"]
]

spark = get_spark("delta-maintenance")
errors = []


def num_files(path):
    return spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]["numFiles"]


for path in TABLES:
    if not delta_table_exists(spark, path):
        print(f"{path} : absente, ignoree")
        continue
    try:
        before = num_files(path)
        spark.sql(f"OPTIMIZE delta.`{path}`").collect()
        spark.sql(f"VACUUM delta.`{path}` RETAIN {RETAIN_HOURS} HOURS").collect()
        print(f"{path} : {before} fichiers -> {num_files(path)} apres compactage")
    except Exception as exc:  # une table en echec ne doit pas bloquer les autres
        errors.append(path)
        print(f"[ERREUR] {path} : {exc}")

if errors:
    sys.exit(1)
