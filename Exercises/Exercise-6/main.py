from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, round, to_date, dense_rank, col, month, desc, date_sub, max, lit, year, row_number, sum, coalesce, asc, unix_timestamp
from pyspark.sql.window import Window 
from pathlib import Path
import zipfile

def write_to_reports(df, report_dir):
    df1 = next((frame for frame in df if "birthyear" in frame.columns), None)
    df2 = next((frame for frame in df if "ride_id" in frame.columns), None)

    # Normalize columns
    df1 = df1.withColumnRenamed("started_at", "start_time") \
             .withColumn("date", to_date("start_time")) \
             .withColumn("month", month("date")) \
             .withColumn("age", year("date") - col("birthyear")) \
             .withColumn("tripduration", coalesce("tripduration", lit(0.0)))
    df2 = df2.withColumnRenamed("started_at", "start_time") \
             .withColumnRenamed("ended_at", "end_time") \
             .withColumnRenamed("start_station_id", "from_station_id") \
             .withColumnRenamed("start_station_name", "from_station_name") \
             .withColumnRenamed("end_station_id", "to_station_id") \
             .withColumnRenamed("end_station_name", "to_station_name") \
             .withColumn("date", to_date("start_time")) \
             .withColumn("month", month("date")) \
             .withColumn("tripduration", round(
                unix_timestamp("end_time") - unix_timestamp("start_time"),
             1)) 
    combined_df = df1.unionByName(df2, allowMissingColumns=True)

    # Question 1
    avg_trip_duration = combined_df \
        .groupBy("date").agg(
            round(avg("tripduration"), 2)
            .alias("avg_trip_duration_per_day")
    )
    avg_trip_duration = avg_trip_duration.select("date", "avg_trip_duration_per_day") \
                                         .orderBy("date")
    avg_trip_duration.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_1/"))

    # Question 2
    no_of_trips = combined_df.groupBy("date").agg(
        count("*").alias("trips_taken_per_day")
    )
    no_of_trips = no_of_trips.select("date", "trips_taken_per_day")\
                             .orderBy("date")
    no_of_trips.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_2/"))
    
    # Question 3
    monthly_counts = combined_df.groupBy("month", "from_station_name").agg(
        count("*").alias("trip_count")
    )
    window_spec = Window.partitionBy("month").orderBy(desc("trip_count"))
    most_popular_start_trip_station = monthly_counts \
        .withColumn("d_rank", dense_rank().over(window_spec))

    most_popular_start_trip_station = most_popular_start_trip_station \
        .filter("d_rank = 1") \
        .select("month", col("from_station_name").alias("most_popular_station_name"), "trip_count") \
        .orderBy("month")

    most_popular_start_trip_station.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_3/"))

    # Question 4
    max_date = combined_df.agg(max("date").alias("max_date")).first()["max_date"]
    last_two_weeks = combined_df.filter(
        (col("date") >= date_sub(lit(max_date), 14)) &
        (col("date") <= lit(max_date))
    )
    last_two_weeks = last_two_weeks.groupBy("date", "to_station_name").agg(
        count("to_station_name").alias("total_trips")
    )
    window_spec = Window.partitionBy("date").orderBy(desc("total_trips"))
    top_3_stations = last_two_weeks \
        .withColumn("d_rank", dense_rank().over(window_spec))
    top_3_stations = top_3_stations \
        .filter("d_rank <= 3") \
        .select("date", "to_station_name", "total_trips") \
        .orderBy("date", "d_rank")
    top_3_stations.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_4/"))

    # Question 5
    avg_trip_per_gender = df1 \
        .filter(col("gender").isin("Male", "Female")) \
        .groupBy("gender").agg(
            round(avg("tripduration"), 2).alias("avg_trip_duration")
    )
    avg_trip_per_gender = avg_trip_per_gender \
        .select("gender", "avg_trip_duration") \
        .orderBy(desc("avg_trip_duration")) 
    avg_trip_per_gender.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_5/"))
    
    # Question 6
    trips_by_age = df1 \
        .filter(col("birthyear").isNotNull()) \
        .groupBy("age").agg(
            round(sum("tripduration"), 2).alias("trip_duration_by_age")
        )
    trips_by_age = trips_by_age.filter(col("trip_duration_by_age").isNotNull())
    
    window_spec = Window.orderBy(desc("trip_duration_by_age"))
    top_ten_longest_trips = trips_by_age \
        .withColumn("row_num", row_number().over(window_spec))
    top_ten_longest_trips = top_ten_longest_trips \
        .filter("row_num <= 10") \
        .select("age", "trip_duration_by_age") \
        .orderBy(desc("row_num")) 
    top_ten_longest_trips.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_6/LongestTripsByAge/"))

    window_spec = Window.orderBy(asc("trip_duration_by_age"), asc("age"))
    top_ten_shortest_trips = trips_by_age \
        .withColumn("row_num", row_number().over(window_spec))
    top_ten_shortest_trips = top_ten_shortest_trips \
        .filter("row_num <= 10") \
        .select("age", "trip_duration_by_age") \
        .orderBy(desc("row_num"))
    top_ten_shortest_trips.coalesce(1) \
        .write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(str(report_dir / "Question_6/ShortestTripsByAge/"))

def extract_csv_data():
    spark = SparkSession.builder.appName("Exercise6") \
        .enableHiveSupport() \
        .getOrCreate()
    # your code here
    data_dir = Path(__file__).parent / "data"

    report_dir = Path(__file__).parent / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)

    dfs = []
    zip_files = data_dir.glob("*.zip")
    for zip_file in zip_files:
        with zipfile.ZipFile(zip_file, "r") as csv_data:
            csv_file = csv_data.namelist()[0]
            if not csv_file.endswith(".csv"):
                return
            with csv_data.open(csv_file) as file:
                lines = file.read().decode("utf-8").splitlines()

                df = spark.read.csv(
                    spark.sparkContext.parallelize(lines),
                    header=True,
                    inferSchema=True
                )
                dfs.append(df)
    return dfs, report_dir

if __name__ == "__main__":
    dfs, report_dir = extract_csv_data()
    write_to_reports(dfs, report_dir)