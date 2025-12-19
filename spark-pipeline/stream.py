from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.functions import year, month, dayofmonth
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType

def main():
    """
    Point d'entrée principal de l'application Spark.
    """
    # crééer une session spark et configurer spark pour delta lake pour pouvoir lire/ecrire des tables delta
    spark = SparkSession.builder \
        .appName("KafkaToSilverDeltaStream") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    print("********Spark version:", spark.version)

    # Schéma des données JSON attendues du topic Kafka
    # Doit correspondre aux données envoyées par file_producer.py
    json_schema = StructType([
        StructField("timestamp", StringType(), True),
        StructField("device_id", StringType(), True),
        StructField("building", StringType(), True),
        StructField("floor", IntegerType(), True),
        StructField("type", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("unit", StringType(), True)
    ])

    # --- LECTURE DEPUIS KAFKA (RAW/BRONZE) --- lit les msg depuis le topic kafka
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "iot-sensor-data") \
        .option("startingOffsets", "latest") \
        .load()


    # Caster la valeur binaire de Kafka en String et parser le JSON (value est converti de bytes → string → JSON → DataFrame avec colonnes nommées.)
    parsed_df = kafka_df.select(
        from_json(col("value").cast("string"), json_schema).alias("data")
    ).select("data.*")

    # --- LOGIQUE DE NETTOYAGE (TRANSFORMATION VERS SILVER) ---

    # 1. Renommer et caster le timestamp
    # Le nom 'event_time' est une bonne pratique pour le temps de l'événement réel
    cleaned_df = parsed_df.withColumn("event_time", col("timestamp").cast(TimestampType()))

    # 2. Filtrer les valeurs invalides (données négatives, etc.)
    cleaned_df = cleaned_df.dropna(subset=["event_time", "device_id", "building", "type", "value", "unit"])                            .filter((col("value") >= 0) & (col("floor") >= 0))

    # 3. Ajouter un timestamp d'ingestion pour le traçage
    cleaned_df = cleaned_df.withColumn("ingestion_ts", current_timestamp())

    # 4. Ajouter des colonnes de partitionnement (année, mois, jour) pour la table Silver
    cleaned_df = cleaned_df         .withColumn("_year", year("event_time"))         .withColumn("_month", month("event_time"))         .withColumn("_day", dayofmonth("event_time"))

    # 4. Supprimer les doublons en utilisant un watermark
    # Cela indique à Spark de ne garder en mémoire que les 5 dernières minutes de données pour la déduplication,
    # évitant ainsi les problèmes de mémoire sur un flux infini.
    # Pour le test, nous commentons temporairement la déduplication
    # deduplicated_df = (
    #     cleaned_df
    #     .withWatermark("event_time", "5 minutes")
    #     .dropDuplicates(["event_time", "device_id"])
    # )
    deduplicated_df = cleaned_df # On saute la déduplication pour le test

    # 5. Le DataFrame final doit contenir les colonnes de partitionnement pour que .partitionBy fonctionne.
    silver_df = deduplicated_df

    # --- ÉCRITURE DANS LA TABLE DELTA (SILVER) ---
    query = (silver_df.writeStream
        .format("delta")
        .partitionBy("_year", "_month", "_day")  # partitionnement optionnel par année, mois, jour
        .outputMode("append")
        .option("checkpointLocation", "/opt/spark-app/data/checkpoints/silver_sensor_data")
        .trigger(processingTime="30 seconds")
        .start("/opt/spark-app/data/silver/sensor_data")
    )

    print("Pipeline de streaming de Kafka vers la table Silver démarré...")
    query.awaitTermination()


if __name__ == "__main__":
    main()