from stream import run_bronze_pipeline

CHECKPOINT_PATH = "/app/data/checkpoints/bronze"
OUTPUT_PATH = "/app/data/bronze/sensor_data"
processing_time="30 seconds"

run_bronze_pipeline(
    checkpoint_path=CHECKPOINT_PATH,
    output_path=OUTPUT_PATH,
    processing_time=processing_time
)


