# étape 2 // aprés chargement des données brutes: Nettoyage + filtrage + projection → bronze_df: objectif = table Bronze 
from pyspark.sql.functions import col, current_timestamp
from load_json import df #on importe le flux de données lu dans load_json.py 


def run_bronze_pipeline(checkpoint_path, output_path, processing_time):


    # 1. Filtrer les valeurs invalides
    cleaned = df.dropna(subset=["timestamp", "device_id", "building", "type", "value", "unit"]).filter((col("value") >= 0) & (col("floor") >= 0))

    #2. Renommer la colonne timestamp en event_time pour plus de clarté
    cleaned = cleaned.withColumnRenamed("timestamp", "event_time")

    # 3. Ajouter un champs ingestion_ts pour tracer le moment de l'ingestion
    cleaned = cleaned.withColumn("ingestion_ts", current_timestamp())

    # 4. Supprimer les doublons si nécessaire ATTENTION: par defaut, spark va garder en memoire tous les couples (timestamp, device_id) deja vus depuis le debut du stream
    # cela peut poser probleme si le stream est long ou infini, car la memoire va finir par etre pleine --> on definit watermark
    cleaned = (
        cleaned
        .withWatermark("event_time", "15 minutes")
        .dropDuplicates(["event_time", "device_id"])
        )

    # 5. Sélectionner les colonnes nécessaires pour la table Bronze (projection)
    bronze_df = cleaned.select("event_time", "device_id", "building", "floor", "type", "value", "unit", "ingestion_ts")

    # 6. on écrit dans la table Delta Bronze avec un checkpoint pour la tolérance aux pannes
    query = (bronze_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=processing_time)
        .start(output_path)
        )

    print("Pipeline de streaming Bronze démarré. En attente de données...")
    query.awaitTermination()

if __name__ == "__main__":
    CHECKPOINT_PATH = "/app/data/checkpoints/bronze"
    OUTPUT_PATH = "/app/data/bronze/sensor_data"
    PROCESSING_TIME = "30 seconds"
    
    run_bronze_pipeline(
        checkpoint_path=CHECKPOINT_PATH,
        output_path=OUTPUT_PATH,
        processing_time=PROCESSING_TIME
    )