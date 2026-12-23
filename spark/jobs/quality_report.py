"""Rapport de qualite des donnees (EF-08) : synthese en Markdown sur la sortie standard.

    docker compose run --rm -T spark-quality > docs/quality_report.md
"""
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import GOLD_BASE, QUARANTINE_PATH, delta_table_exists, get_spark

THRESHOLD = float(os.getenv("DQ_ALERT_THRESHOLD", "0.15"))
spark = get_spark("quality-report")
metrics_path, batches_path = f"{GOLD_BASE}/dq_metrics", f"{GOLD_BASE}/dq_batches"

if not (delta_table_exists(spark, metrics_path) and delta_table_exists(spark, batches_path)):
    print("Aucune metrique qualite disponible : Silver n'a pas encore traite de donnees.")
    raise SystemExit(0)

batches = spark.read.format("delta").load(batches_path)
tot = batches.agg(
    F.count("*").alias("n"), F.sum("rows_read").alias("read"), F.sum("rows_valid").alias("valid"),
    F.sum("rows_quarantined").alias("quarantined"), F.sum("rows_inserted_silver").alias("silver"),
    F.sum("duplicates_discarded").alias("dups"), F.min("processed_at").alias("first"),
    F.max("processed_at").alias("last"),
).collect()[0]
alerts = batches.filter(F.col("reject_rate") > THRESHOLD).count()
read = tot["read"] or 0

print("# Rapport de qualite des donnees\n")
print(f"Genere le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC - "
      f"periode du {tot['first']:%Y-%m-%d %H:%M} au {tot['last']:%Y-%m-%d %H:%M} UTC\n")
print("## Synthese\n")
print("| Indicateur | Valeur |\n|---|---|")
print(f"| Micro-batchs traites | {tot['n']} |")
print(f"| Evenements lus | {read} |")
print(f"| Valides (passent QR-01 a QR-08) | {tot['valid']} |")
print(f"| Envoyes en quarantaine | {tot['quarantined']} ({tot['quarantined'] / read:.2%}) |")
print(f"| Doublons ecartes (QR-05) | {tot['dups']} |")
print(f"| Inseres en Silver | {tot['silver']} |")
print(f"| Batchs au-dessus du seuil d'alerte ({THRESHOLD:.0%}) | {alerts} |")

print("\n## Resultat par regle\n")
print("| Regle | Description | Verifiees | En echec | Taux d'echec |\n|---|---|---|---|---|")
rules = (spark.read.format("delta").load(metrics_path)
         .groupBy("rule_id", "rule_description")
         .agg(F.sum("rows_checked").alias("checked"), F.sum("rows_failed").alias("failed"))
         .orderBy("rule_id").collect())
for r in rules:
    rate = r["failed"] / r["checked"] if r["checked"] else 0
    print(f"| {r['rule_id']} | {r['rule_description']} | {r['checked']} | {r['failed']} | {rate:.2%} |")

if delta_table_exists(spark, QUARANTINE_PATH):
    q = spark.read.format("delta").load(QUARANTINE_PATH)
    print(f"\n## Quarantaine : {q.count()} lignes\n")
    print("| Regle(s) en cause | Lignes |\n|---|---|")
    for r in q.groupBy("rule_ids").count().orderBy(F.desc("count")).limit(10).collect():
        print(f"| {r['rule_ids']} | {r['count']} |")
    print("\n### Exemples de lignes rejetees\n")
    print("| Regle(s) | Message brut |\n|---|---|")
    for r in q.select("rule_ids", "raw_value").limit(5).collect():
        print(f"| {r['rule_ids']} | `{r['raw_value'][:110]}` |")
