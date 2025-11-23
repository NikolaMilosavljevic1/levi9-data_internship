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

input_path = f"{source_base}/*/*"

print(f"Reading from: {input_path}")
print(f"Writing to : {target_base}")

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

df = (
    spark.read
         .option("header", True)
         .option("inferSchema", True)
         .csv(input_path)
         .withColumn("_source_file", input_file_name())
)

# Diagnostics
file_count = df.select("_source_file").distinct().count()
row_count = df.count()
print(f"Files detected: {file_count}")
print(f"Rows detected : {row_count}")

df = df.withColumn("partition_date", F.to_date(F.col("time_date"), "yyyy-MM-dd HH:mm:ss"))
null_partition_count = df.filter(F.col("partition_date").isNull()).count()
print(f"Rows with NULL partition_date: {null_partition_count}")

if null_partition_count > 0:
    print("Sample rows with NULL partition_date:")
    df.filter(F.col("partition_date").isNull()).show(5, truncate=False)

dyf = DynamicFrame.fromDF(df, glueContext, "pollution_dyf")

glueContext.write_dynamic_frame.from_options(
    frame=dyf,
    connection_type="s3",
    format="parquet",  # change to "csv" if needed
    connection_options={
        "path": target_base,
        "partitionKeys": ["partition_date"]
    },
    format_options={}
)

job.commit()
print("Pollution data partitioned and saved successfully.")
