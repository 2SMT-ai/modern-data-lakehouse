"""BRONZE : Kafka -> Delta Lake (donnees brutes, aucune transformation metier).

Principe : on garde le message tel quel (colonne `value`) + les metadonnees Kafka.
Si une regle de nettoyage est fausse plus tard, on pourra tout rejouer depuis Bronze.
"""
from pyspark.sql import functions as F

from common import BRONZE_CHECKPOINT, BRONZE_PATH, KAFKA_BOOTSTRAP, KAFKA_TOPIC, get_spark

spark = get_spark("bronze-stream")

# 1) Lecture du flux Kafka : chaque message devient une ligne d'une table "infinie"
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")      # au 1er lancement : tout l'historique
    .option("maxOffsetsPerTrigger", 5000)       # limite la taille de chaque micro-batch
    .option("failOnDataLoss", "false")          # tolerant en developpement
    .load()
)

# 2) On conserve le brut (key/value en texte) + les metadonnees de tracabilite
bronze = raw.select(
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),   # le JSON original, intact
    "topic",
    "partition",
    "offset",
    F.col("timestamp").alias("kafka_timestamp"),
    F.current_timestamp().alias("ingestion_time"),
).withColumn("ingestion_date", F.to_date("ingestion_time"))

# 3) Ecriture en Delta. Le checkpoint memorise les offsets deja traites :
#    apres un crash, Spark reprend exactement ou il s'est arrete.
query = (
    bronze.writeStream.format("delta")
    .outputMode("append")
    .partitionBy("ingestion_date")
    .option("checkpointLocation", BRONZE_CHECKPOINT)
    .trigger(processingTime="10 seconds")           # un micro-batch toutes les 10 s
    .start(BRONZE_PATH)
)

print(f"Bronze en cours : {KAFKA_TOPIC} -> {BRONZE_PATH}")
query.awaitTermination()
