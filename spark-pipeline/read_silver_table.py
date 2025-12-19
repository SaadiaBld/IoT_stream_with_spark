from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException
from pyspark.sql.functions import col

def main():
    """
    Lit et affiche le contenu de la table Delta Silver.
    """
    spark = SparkSession.builder \
        .appName("ReadSilverDeltaTable") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    silver_table_path = "/opt/spark-app/data/silver/sensor_data"

    print(f"Lecture de la table Delta depuis : {silver_table_path}")

    try:
        # Lire la table Delta
        silver_df = spark.read.format("delta").load(silver_table_path)

        print(f"La table contient {silver_df.count()} lignes.")
        print("Affichage des 20 événements les plus récents :")
        
        # Afficher les données en les triant par event_time descendant
        silver_df.orderBy(col("event_time").desc()).show(20, truncate=False)

    except AnalysisException as e:
        if "is not a Delta table" in str(e) or "Path does not exist" in str(e):
            print(f"Erreur: Le chemin '{silver_table_path}' ne semble pas contenir de table Delta valide ou n'existe pas.")
        else:
            raise e

if __name__ == "__main__":
    main()
