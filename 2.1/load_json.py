#ETAPE 1: Lire un flux de données JSON avec Spark Structured Streaming
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    TimestampType
)


builder = (
    SparkSession.builder
    .appName("iot_app")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
)

# Créer la session Spark
spark = builder.getOrCreate()

print("********Spark version:", spark.version)


#  Schéma JSON
schema = StructType([
    StructField("timestamp", TimestampType(), True),
    StructField("device_id", StringType(), True),
    StructField("building", StringType(), True),
    StructField("floor", IntegerType(), True),
    StructField("type", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("unit", StringType(), True)
])

#  Lecture du flux de données en streaming à partir de fichiers JSON
df = (
    spark.readStream
        .schema(schema)
        .format("json")
        .option("maxFilesPerTrigger", 1)
        .load("data/input/sensor_data")
)
