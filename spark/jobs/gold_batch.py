"""GOLD : Silver -> agregats metier (recalcul complet, donc idempotent).

Lancement unique :   docker compose run --rm spark-gold
En boucle (demo) :   GOLD_INTERVAL=60 (secondes) dans l'environnement
"""
import os
import time

from pyspark.sql import functions as F

from common import GOLD_BASE, SILVER_PATH, delta_table_exists, get_spark

spark = get_spark("gold-batch")
INTERVAL = int(os.getenv("GOLD_INTERVAL", "0"))


def write_gold(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(f"{GOLD_BASE}/{name}"))
    print(f"gold/{name} : {df.count()} lignes")


def build_gold():
    silver = spark.read.format("delta").load(SILVER_PATH)

    # 1) Chiffre d'affaires par ville et par fenetre de 5 minutes
    sales_by_city = (
        silver.groupBy(F.window("event_time", "5 minutes").alias("w"), "city")
        .agg(F.sum("amount").alias("revenue_xof"), F.countDistinct("order_id").alias("orders"))
        .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                "city", "revenue_xof", "orders")
    )
    write_gold(sales_by_city, "sales_by_city_window")

    # 2) Produits les plus vendus, par jour
    top_products = (
        silver.groupBy("event_date", "product_id", "product_name")
        .agg(F.sum("quantity").alias("units_sold"), F.sum("amount").alias("revenue_xof"))
    )
    write_gold(top_products, "top_products_daily")

    # 3) Repartition des moyens de paiement, par jour
    payment_mix = (
        silver.groupBy("event_date", "payment_method")
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue_xof"))
    )
    write_gold(payment_mix, "payment_mix_daily")


while True:
    if delta_table_exists(spark, SILVER_PATH):
        build_gold()
    else:
        print("Silver pas encore disponible")
    if INTERVAL <= 0:
        break
    time.sleep(INTERVAL)
