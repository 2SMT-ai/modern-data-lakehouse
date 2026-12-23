"""Outil de verification : compte les lignes de chaque couche et demontre le time travel Delta."""
from common import BRONZE_PATH, GOLD_BASE, SILVER_PATH, delta_table_exists, get_spark

spark = get_spark("inspect")

for name, path in [("BRONZE", BRONZE_PATH), ("SILVER", SILVER_PATH),
                   ("GOLD/top_products_daily", f"{GOLD_BASE}/top_products_daily"),
                   ("GOLD/payment_mix_daily", f"{GOLD_BASE}/payment_mix_daily"),
                   ("GOLD/sales_by_city_window", f"{GOLD_BASE}/sales_by_city_window")]:
    if delta_table_exists(spark, path):
        print(f"\n===== {name} : {spark.read.format('delta').load(path).count()} lignes =====")
    else:
        print(f"\n===== {name} : absente =====")

if delta_table_exists(spark, SILVER_PATH):
    print("\n--- Echantillon Silver ---")
    spark.read.format("delta").load(SILVER_PATH).orderBy("event_time", ascending=False).show(5, truncate=False)

    print("--- Historique des transactions Silver (journal Delta) ---")
    spark.sql(f"DESCRIBE HISTORY delta.`{SILVER_PATH}`") \
         .select("version", "timestamp", "operation").show(5, truncate=False)

    print("--- Time travel : Silver a la version 0 ---")
    print("lignes version 0 :", spark.read.format("delta").option("versionAsOf", 0).load(SILVER_PATH).count())

if delta_table_exists(spark, GOLD_BASE + "/top_products_daily"):
    print("\n--- Gold : top produits ---")
    spark.read.format("delta").load(f"{GOLD_BASE}/top_products_daily") \
         .orderBy("revenue_xof", ascending=False).show(6, truncate=False)
