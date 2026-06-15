from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when
from pyspark.sql.types import StructType, StringType, IntegerType
import os

# =========================
# 1. Spark session
# =========================
spark = SparkSession.builder \
    .appName("AnalyseTicketsRedpanda") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# =========================
# 2. Schéma JSON des tickets
# =========================
schema = StructType() \
    .add("id_ticket", StringType()) \
    .add("id_client", IntegerType()) \
    .add("ville", StringType()) \
    .add("date_creation", StringType()) \
    .add("demande", StringType()) \
    .add("type_demande", StringType()) \
    .add("priorite", StringType()) \
    .add("statut", StringType()) \
    .add("canal", StringType()) \
    .add("equipe_support", StringType())

# =========================
# 3. Lecture depuis Redpanda (Kafka)
# =========================
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", os.environ.get("BOOTSTRAP_SERVERS", "localhost:19092")) \
    .option("subscribe", "client_tickets") \
    .option("startingOffsets", "earliest") \
    .load()

# =========================
# 4. Parsing JSON -> DataFrame structuré
# =========================
df_tickets = df_kafka.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

# =========================
# 5. Transformation métier (réaffectation équipe)
# =========================
df_tickets = df_tickets.withColumn(
    "equipe_calculee",
    when(col("type_demande") == "Technique", "Support Technique")
    .when(col("type_demande") == "Facturation", "Service Facturation")
    .when(col("type_demande") == "Livraison", "Service Logistique")
    .when(col("type_demande") == "Compte", "Gestion des Comptes")
    .otherwise("Service Client")
)

# =========================
# 6. Agrégations (INSIGHTS)
# =========================
tickets_par_type     = df_tickets.groupBy("type_demande").count()
tickets_par_priorite = df_tickets.groupBy("priorite").count()
tickets_par_ville    = df_tickets.groupBy("ville").count()
tickets_par_equipe   = df_tickets.groupBy("equipe_calculee").count()

# =========================
# 7. Chemins (Linux dans le conteneur)
# =========================
checkpoint_path = "/app/checkpoint"
output_path     = "/app/resultats_json"

# =========================
# 8. Fonction d'export JSON (réutilisable)
# =========================
def exporter_json(sous_dossier):
    """Retourne une fonction foreachBatch qui écrit l'agrégat en JSON."""
    def ecrire(df_batch, batch_id):
        df_batch.coalesce(1).write \
            .mode("append") \
            .json(f"{output_path}/{sous_dossier}")
    return ecrire

# =========================
# 9. Streaming outputs : export JSON
# =========================
query1 = tickets_par_type.writeStream \
    .outputMode("complete") \
    .foreachBatch(exporter_json("par_type")) \
    .option("checkpointLocation", checkpoint_path + "/type") \
    .start()

query2 = tickets_par_priorite.writeStream \
    .outputMode("complete") \
    .foreachBatch(exporter_json("par_priorite")) \
    .option("checkpointLocation", checkpoint_path + "/priorite") \
    .start()

query3 = tickets_par_ville.writeStream \
    .outputMode("complete") \
    .foreachBatch(exporter_json("par_ville")) \
    .option("checkpointLocation", checkpoint_path + "/ville") \
    .start()

query4 = tickets_par_equipe.writeStream \
    .outputMode("complete") \
    .foreachBatch(exporter_json("par_equipe")) \
    .option("checkpointLocation", checkpoint_path + "/equipe") \
    .start()

# =========================
# 10. Attente
# =========================
spark.streams.awaitAnyTermination()