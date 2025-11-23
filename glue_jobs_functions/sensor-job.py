import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.functions import input_file_name

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"])
source_base = args["SOURCE_PATH"].rstrip("/")
target_base = args["TARGET_PATH"].rstrip("/")

# Recursive read: all subfolders
input_path = f"{source_base}/*/*"
print(f"Reading from: {input_path}")
print(f"Writing to : {target_base}")

# ---------------------------
# Glue context
# ---------------------------
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ---------------------------
# Read CSV files
# ---------------------------
df = (
    spark.read
         .option("header", True)
         .option("inferSchema", True)
         .csv(input_path)
         .withColumn("_source_file", input_file_name())
)

# ---------------------------
# Diagnostics
# ---------------------------
file_count = df.select("_source_file").distinct().count()
row_count = df.count()
print(f"Files detected: {file_count}")
print(f"Rows detected : {row_count}")

# ---------------------------
# Convert time_nano to timestamp/date for easier partitioning
# ---------------------------
# Convert nanoseconds to seconds for timestamp
df = df.withColumn(
    "timestamp",
    (F.col("time_nano") / 1e9).cast("timestamp")
)

# Optional: also create a date column for partitioning
df = df.withColumn("partition_date", F.to_date("timestamp"))

# ---------------------------
# Handle nulls
# ---------------------------
null_count = df.filter(F.col("timestamp").isNull()).count()
print(f"Rows with NULL timestamp: {null_count}")

# ---------------------------
# Optional: repartition by partition_date to speed up writes
# ---------------------------
df = df.repartition("partition_date")

# ---------------------------
# Convert to DynamicFrame
# ---------------------------
dyf = DynamicFrame.fromDF(df, glueContext, "sensor_dyf")

# ---------------------------
# Write partitioned data to S3
# ---------------------------
glueContext.write_dynamic_frame.from_options(
    frame=dyf,
    connection_type="s3",
    format="parquet",  # Recommended for large datasets
    connection_options={
        "path": target_base,
        "partitionKeys": ["partition_date"]  # or ["time_nano"] if you want raw nano partition
    },
    format_options={}
)

job.commit()
print("Sensor data partitioned and saved successfully.")
