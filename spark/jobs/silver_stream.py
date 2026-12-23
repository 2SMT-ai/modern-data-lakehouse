"""SILVER : Bronze -> controle qualite -> Silver (propre) + Quarantaine (rejets).

Pour chaque micro-batch :
  1. parsing du JSON brut
  2. evaluation des regles QR-01 a QR-08          (quality_rules.py)
  3. lignes valides   -> Silver, dedoublonnees (QR-05) par MERGE sur event_id
  4. lignes invalides -> quarantaine, avec la raison du rejet
  5. metriques de qualite -> gold/dq_metrics et gold/dq_batches
"""
import os
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType, TimestampType)

from common import (BRONZE_PATH, GOLD_BASE, QUARANTINE_PATH, SILVER_CHECKPOINT,
                    SILVER_PATH, delta_table_exists, get_spark)
from quality_rules import DUPLICATE_RULE, RULES, add_quality_flags

ALERT_THRESHOLD = float(os.getenv("DQ_ALERT_THRESHOLD", "0.15"))

spark = get_spark("silver-stream")

# Contrat de donnees : schema attendu du JSON produit par la source
SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("order_id", StringType()),
    StructField("customer_id", StringType()), StructField("product_id", StringType()),
    StructField("product_name", StringType()), StructField("quantity", LongType()),
    StructField("unit_price", LongType()), StructField("amount", LongType()),
    StructField("currency", StringType()), StructField("payment_method", StringType()),
    StructField("city", StringType()), StructField("event_time", StringType()),
])

SILVER_COLS = [
    "event_id", "order_id", "customer_id", "product_id", "product_name", "quantity",
    "unit_price", "amount", "currency", "payment_method", "city", "event_time",
    "ingestion_time", "event_date",
]

DQ_RULE_SCHEMA = StructType([
    StructField("batch_id", LongType()), StructField("processed_at", TimestampType()),
    StructField("rule_id", StringType()), StructField("rule_description", StringType()),
    StructField("rows_checked", LongType()), StructField("rows_failed", LongType()),
    StructField("failure_rate", DoubleType()),
])
DQ_BATCH_SCHEMA = StructType([
    StructField("batch_id", LongType()), StructField("processed_at", TimestampType()),
    StructField("rows_read", LongType()), StructField("rows_valid", LongType()),
    StructField("rows_quarantined", LongType()), StructField("rows_inserted_silver", LongType()),
    StructField("duplicates_discarded", LongType()), StructField("reject_rate", DoubleType()),
])


def insert_new_rows(sess, df, path, keys, partition_by=None):
    """Insere uniquement les lignes dont la cle n'existe pas encore (idempotent).
    Retourne le nombre de lignes reellement inserees."""
    if not delta_table_exists(sess, path):
        writer = df.write.format("delta")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.save(path)
        return df.count()
    df.createOrReplaceTempView("updates")
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    result = sess.sql(f"""
        MERGE INTO delta.`{path}` AS t USING updates AS s ON {condition}
        WHEN NOT MATCHED THEN INSERT *
    """)
    return int(result.collect()[0]["num_inserted_rows"])


def build_quarantine(invalid_df, batch_id):
    """Ligne d'origine (JSON brut) + raison(s) du rejet + tracabilite Kafka."""
    descriptions = F.concat_ws(" | ", *[
        F.when(F.array_contains("failed_rules", rid), F.lit(desc)) for rid, desc in RULES.items()
    ])
    return invalid_df.select(
        F.col("raw_value"),
        F.col("event_id"),
        F.concat_ws(",", "failed_rules").alias("rule_ids"),
        descriptions.alias("rule_descriptions"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("ingestion_time"),
        F.current_timestamp().alias("rejected_at"),
        F.lit(batch_id).cast("long").alias("batch_id"),
    )


def record_metrics(sess, batch_id, stats, inserted, duplicates):
    """Ecrit les metriques de qualite du batch dans la couche Gold."""
    now = datetime.now(timezone.utc)
    rows_read, rows_valid = int(stats["rows_read"]), int(stats["rows_valid"] or 0)
    quarantined = rows_read - rows_valid

    rule_rows = []
    for rid, desc in RULES.items():
        failed = int(stats[f"r_{rid.replace('-', '_')}"] or 0)
        rule_rows.append((batch_id, now, rid, desc, rows_read, failed, failed / rows_read))
    dup_id, dup_desc = DUPLICATE_RULE
    rule_rows.append((batch_id, now, dup_id, dup_desc, rows_valid, duplicates,
                      duplicates / rows_valid if rows_valid else 0.0))

    reject_rate = quarantined / rows_read
    batch_row = [(batch_id, now, rows_read, rows_valid, quarantined, inserted,
                  duplicates, reject_rate)]

    sess.createDataFrame(rule_rows, DQ_RULE_SCHEMA).write.format("delta") \
        .mode("append").save(f"{GOLD_BASE}/dq_metrics")
    sess.createDataFrame(batch_row, DQ_BATCH_SCHEMA).write.format("delta") \
        .mode("append").save(f"{GOLD_BASE}/dq_batches")

    print(f"[batch {batch_id}] lus={rows_read} acceptes={inserted} "
          f"quarantaine={quarantined} doublons={duplicates}", flush=True)
    if reject_rate > ALERT_THRESHOLD:  # EF-12 : alerte si trop de rejets
        print(f"[ALERTE QUALITE] batch {batch_id} : taux de rejet {reject_rate:.1%} "
              f"> seuil {ALERT_THRESHOLD:.0%}", flush=True)


def process_batch(batch_df, batch_id):
    """Appele par Spark pour chaque micro-batch."""
    if batch_df.isEmpty():
        return
    sess = batch_df.sparkSession
    batch = (add_quality_flags(batch_df)
             .withColumn("event_date", F.to_date("event_time"))
             .persist())  # reutilise plusieurs fois : on evite de tout recalculer
    try:
        # Une seule passe pour compter lignes lues, valides et echecs par regle
        stats = batch.agg(
            F.count("*").alias("rows_read"),
            F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("rows_valid"),
            *[F.sum(F.when(F.array_contains("failed_rules", rid), 1).otherwise(0))
              .alias(f"r_{rid.replace('-', '_')}") for rid in RULES],
        ).collect()[0]
        rows_read, rows_valid = int(stats["rows_read"]), int(stats["rows_valid"] or 0)

        # Lignes rejetees -> quarantaine (cle = position Kafka, donc rejouable sans doublon)
        if rows_read - rows_valid > 0:
            invalid = batch.filter(~F.col("is_valid"))
            insert_new_rows(sess, build_quarantine(invalid, batch_id), QUARANTINE_PATH,
                            ["source_partition", "source_offset"])

        # Lignes valides -> Silver. Les doublons (QR-05) sont ecartes par le MERGE.
        inserted = 0
        if rows_valid > 0:
            valid = batch.filter("is_valid").select(*SILVER_COLS).dropDuplicates(["event_id"])
            inserted = insert_new_rows(sess, valid, SILVER_PATH, ["event_id"], "event_date")

        record_metrics(sess, batch_id, stats, inserted, rows_valid - inserted)
    finally:
        batch.unpersist()


# ------------------------------------------------------------------ demarrage du flux
while not delta_table_exists(spark, BRONZE_PATH):
    print("En attente de la table Bronze...", flush=True)
    time.sleep(5)

bronze = spark.readStream.format("delta").load(BRONZE_PATH)

parsed = (
    bronze.withColumn("p", F.from_json("value", SCHEMA))
    .select(
        F.col("value").alias("raw_value"), "partition", "offset", "ingestion_time",
        F.col("p").isNotNull().alias("parse_ok"), "p.*",
    )
    .withColumn("event_time_raw", F.col("event_time"))
    .withColumn("event_time", F.to_timestamp("event_time"))
)

query = (
    parsed.writeStream.foreachBatch(process_batch)
    .option("checkpointLocation", SILVER_CHECKPOINT)
    .trigger(processingTime="15 seconds")
    .start()
)
print(f"Silver + qualite en cours : {BRONZE_PATH} -> {SILVER_PATH} (rejets -> {QUARANTINE_PATH})", flush=True)
query.awaitTermination()
