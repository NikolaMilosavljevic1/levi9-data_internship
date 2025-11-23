from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# --- CONFIGURATION ---
AWS_INPUT_PATH = "s3://nikola-destination-lviv-bucket-v1/weather/"
AWS_OUTPUT_PATH = "s3://nikola-s3-bucket-weather-data/weather/"

# Initialize Spark session
spark = SparkSession.builder \
    .appName("WeatherDataPartitioning") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read all JSON files from the weather folder
print(f"Reading weather data from {AWS_INPUT_PATH} ...")
df = spark.read.json(AWS_INPUT_PATH)

# Convert timestamp to Spark timestamp and extract date for partitioning
df_processed = df.withColumn("datetime", F.to_timestamp("timestamp")) \
                 .withColumn("wind_speed_kmh", F.col("wind_speed") * 3.6) \
                 .withColumn("time_date", F.to_date("datetime")) \
                 .select("station", "datetime", "temperature", "wind_speed_kmh", "time_date")

# Save partitioned data to new S3 location in CSV format
print(f"Writing partitioned data to {AWS_OUTPUT_PATH} ...")
df_processed.write.mode("overwrite") \
                  .partitionBy("time_date") \
                  .option("header", True) \
                  .option("sep", ";") \
                  .csv(AWS_OUTPUT_PATH)

print("Partitioned weather data saved successfully.")

spark.stop()