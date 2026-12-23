"""Portail qualite : fait ECHOUER la tache Airflow si le pipeline va mal.

Verifie deux choses :
  1. Fraicheur : le dernier batch Silver date de moins de FRESHNESS_MINUTES (defaut 5)
  2. Rejets    : taux de rejet sur les WINDOW_MINUTES dernieres minutes <= DQ_ALERT_THRESHOLD
"""
import os
import sys

from pyspark.sql import functions as F

from common import GOLD_BASE, delta_table_exists, get_spark

THRESHOLD = float(os.getenv("DQ_ALERT_THRESHOLD", "0.15"))
FRESHNESS_MINUTES = int(os.getenv("FRESHNESS_MINUTES", "5"))
WINDOW_MINUTES = int(os.getenv("GATE_WINDOW_MINUTES", "60"))

spark = get_spark("quality-gate")
path = f"{GOLD_BASE}/dq_batches"
if not delta_table_exists(spark, path):
    print("[ECHEC QUALITE] aucune metrique : Silver n'a jamais traite de donnees")
    sys.exit(1)

batches = spark.read.format("delta").load(path)
problems = []

# 1) Fraicheur : age du dernier batch, calcule dans Spark pour eviter tout souci de fuseau
age_s = batches.agg(
    (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max("processed_at"))).alias("age")
).collect()[0]["age"]
print(f"Dernier batch traite il y a {age_s / 60:.1f} min (limite : {FRESHNESS_MINUTES} min)")
if age_s > FRESHNESS_MINUTES * 60:
    problems.append(f"donnees perimees : dernier batch il y a {age_s / 60:.0f} min")

# 2) Taux de rejet sur la fenetre recente
recent = batches.filter(
    F.col("processed_at") >= F.expr(f"current_timestamp() - INTERVAL {WINDOW_MINUTES} MINUTES")
).agg(F.sum("rows_read").alias("read"), F.sum("rows_quarantined").alias("rejected")).collect()[0]
if recent["read"]:
    rate = recent["rejected"] / recent["read"]
    print(f"Taux de rejet sur {WINDOW_MINUTES} min : {rate:.2%} "
          f"({recent['rejected']}/{recent['read']}), seuil {THRESHOLD:.0%}")
    if rate > THRESHOLD:
        problems.append(f"taux de rejet {rate:.1%} superieur au seuil {THRESHOLD:.0%}")
else:
    problems.append(f"aucun evenement traite sur les {WINDOW_MINUTES} dernieres minutes")

if problems:
    for p in problems:
        print(f"[ECHEC QUALITE] {p}")
    sys.exit(1)
print("Portail qualite : OK")
