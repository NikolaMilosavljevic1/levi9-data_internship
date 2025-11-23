from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import boto3
import os

AWS_BUCKET = "nikola-s3-bucket-weather-data"
AWS_FILE_KEY = "raw/weather_sample.json"
LOCAL_FILE = "weather_raw.json"
OUTPUT_CSV = "weather_processed.csv"

def download_s3_file(bucket, key, local_path):
    print(f"Downloading s3://{bucket}/{key}")
    s3 = boto3.client("s3")
    s3.download_file(bucket, key, local_path)
    print("Download complete.")

def main():
    # Download sample JSON from S3
    download_s3_file(AWS_BUCKET, AWS_FILE_KEY, LOCAL_FILE)

    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("WeatherDataProcessing") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Read JSON
    print("Reading raw weather file...")
    df = spark.read.json(LOCAL_FILE)

    # Convert wind_speed from m/s to km/h and format timestamp
    df_processed = df.select(
        F.col("station"),
        F.to_timestamp("timestamp").alias("datetime"),  # convert string to timestamp
        F.col("temperature"),
        (F.col("wind_speed") * F.lit(3.6)).alias("wind_speed_kmh")
    )

    # Save as CSV with semicolon delimiter
    print(f"Saving processed data to {OUTPUT_CSV} ...")
    df_processed.coalesce(1).write.csv(
        OUTPUT_CSV,
        sep=";",
        header=True,
        mode="overwrite"
    )

    print("Processing complete.")
    spark.stop()

main()
