"""Verification de bout en bout : le pipeline complet a-t-il produit des donnees correctes ?

Echoue (code 1) si une garantie du lakehouse n'est pas respectee. Utilise par la CI GitHub.
    docker compose run --rm -T spark-e2e
"""
import sys

from common import (BRONZE_PATH, GOLD_BASE, QUARANTINE_PATH, SILVER_PATH,
                    delta_table_exists, get_spark)

spark = get_spark("e2e-check")
results = []


def check(name, ok, detail=""):
    print(("OK    " if ok else "ECHEC ") + name + (f"  [{detail}]" if detail else ""), flush=True)
    results.append(ok)


def load(path):
    return spark.read.format("delta").load(path) if delta_table_exists(spark, path) else None


bronze, silver, quarantine = load(BRONZE_PATH), load(SILVER_PATH), load(QUARANTINE_PATH)
n_bronze = bronze.count() if bronze is not None else 0
n_silver = silver.count() if silver is not None else 0
n_quarantine = quarantine.count() if quarantine is not None else 0

check("Bronze contient des evenements", n_bronze > 0, f"{n_bronze} lignes")
check("Silver contient des evenements valides", n_silver > 0, f"{n_silver} lignes")
check("La quarantaine contient des rejets", n_quarantine > 0, f"{n_quarantine} lignes")

if silver is not None and n_silver > 0:
    check("Silver : aucun doublon d'event_id (QR-05)",
          silver.select("event_id").distinct().count() == n_silver)
    check("Silver : aucun montant <= 0 (QR-03)", silver.filter("amount <= 0").count() == 0)
    check("Silver : aucune devise inconnue (QR-04)", silver.filter("currency != 'XOF'").count() == 0)
    check("Silver : aucun client manquant (QR-01)", silver.filter("customer_id IS NULL").count() == 0)
    check("Silver : aucune date future (QR-07)",
          silver.filter("event_time > current_timestamp() + INTERVAL 5 MINUTES").count() == 0)
    check("Silver : montant = quantite x prix (QR-06)",
          silver.filter("amount != quantity * unit_price").count() == 0)

for table in ["sales_by_city_window", "top_products_daily", "payment_mix_daily", "dq_metrics", "dq_batches"]:
    df = load(f"{GOLD_BASE}/{table}")
    check(f"Gold : table {table} non vide", df is not None and df.count() > 0)

print(f"\n{sum(results)}/{len(results)} verifications reussies")
sys.exit(0 if all(results) else 1)
