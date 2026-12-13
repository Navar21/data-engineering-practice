import great_expectations as ge
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.functions import (
    col,
    to_timestamp,
    unix_timestamp,
    sum as _sum,
    date_format,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
)

# Create a SparkSession
spark = SparkSession.builder.appName("BikeRideDuration").getOrCreate()

# Define the schema based on the provided CSV structure
schema = StructType([
    StructField("ride_id", StringType(), True),
    StructField("rideable_type", StringType(), True),
    StructField("started_at", StringType(), True),
    StructField("ended_at", StringType(), True),
    StructField("start_station_name", StringType(), True),
    StructField("start_station_id", StringType(), True),
    StructField("end_station_name", StringType(), True),
    StructField("end_station_id", StringType(), True),
    StructField("start_lat", DoubleType(), True),
    StructField("start_lng", DoubleType(), True),
    StructField("end_lat", DoubleType(), True),
    StructField("end_lng", DoubleType(), True),
    StructField("member_casual", StringType(), True),
])

input_csv_path = "data/202306-divvy-tripdata.csv"

df = spark.read.csv(
    input_csv_path,
    header=True,
    schema=schema,
    mode="DROPMALFORMED"
)

df = df.withColumn(
    "started_at", to_timestamp(col("started_at"), "yyyy-MM-dd HH:mm:ss")
).withColumn(
    "ended_at", to_timestamp(col("ended_at"), "yyyy-MM-dd HH:mm:ss")
)

df = df.withColumn(
    "duration_seconds",
    unix_timestamp(col("ended_at")) - unix_timestamp(col("started_at"))
)

df = df.withColumn(
    "date", date_format(col("started_at"), "yyyy-MM-dd")
)

# Initialize Great Expectations
context = ge.get_context()

# Register Spark as a data source
data_source = context.data_sources.add_spark(
    name="divvy_spark"
)

# Register the DataFrame as a data asset
data_asset = data_source.add_dataframe_asset(
    name="divvy_trips"
)

# Create a batch definition
batch_definition = data_asset.add_batch_definition_whole_dataframe(
    name="all_trips"
)

# Pass the Spark DataFrame to GE
batch = batch_definition.get_batch(
    batch_parameters={"dataframe": df}
)

# Set expectation for trip duration column
expectation = ge.expectations.ExpectColumnValuesToBeBetween(
    column="duration_seconds",
    min_value=1,
    max_value=86400,
    mostly=1.0
)

results = batch.validate(expectation)
print(results)

daily_durations = df.groupBy("date").agg(
    _sum("duration_seconds").alias("total_duration_seconds")
)

output_parquet_path = "results/output_file.parquet"
daily_durations.write.mode("overwrite").parquet(output_parquet_path)


