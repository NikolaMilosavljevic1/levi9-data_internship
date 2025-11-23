import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql.functions import col, to_date, input_file_name

params = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "SOURCE_PATH", "TARGET_PATH"]
)

raw_path = params["SOURCE_PATH"].rstrip("/")
output_base = params["TARGET_PATH"].rstrip("/")

# Read any folder nested two levels deep: path/*/*
read_path = f"{raw_path}/" + "*/*"

print("---- CONFIGURATION ----")
print(f"Source directory : {read_path}")
print(f"Target directory : {output_base}")
print("------------------------")

sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session

job = Job(glue)
job.init(params["JOB_NAME"], params)


print("Reading input files...")

dataset = (
    spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(read_path)
        .withColumn("_source_file", input_file_name())
)

file_count = dataset.select("_source_file").distinct().count()
row_count = dataset.count()

print(f"Files detected : {file_count}")
print(f"Rows detected  : {row_count}")

dataset = dataset.withColumn(
    "partition_date",
    to_date(col("time_date"), "yyyy-MM-dd HH:mm:ss")
)

nulls = dataset.filter(col("partition_date").isNull()).count()
print(f"Rows with invalid date: {nulls}")

dyf_weather = DynamicFrame.fromDF(dataset, glue, "weather_data")

print("Writing partitioned output to S3...")

glue.write_dynamic_frame.from_options(
    frame=dyf_weather,
    connection_type="s3",
    format="csv",
    connection_options={
        "path": output_base,
        "partitionKeys": ["partition_date"]
    },
    format_options={"withHeader": True}
)

print("Write completed successfully.")
job.commit()
print("Job committed.")
