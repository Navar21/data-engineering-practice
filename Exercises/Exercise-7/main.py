from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pathlib import Path
from datetime import date
import zipfile

def hard_drive_failures():
    spark = SparkSession.builder.appName("Exercise7") \
        .enableHiveSupport() \
        .getOrCreate()
    # your code here
    data_dir = Path(__file__).parent / "data"
    zip_file = next(data_dir.glob("*.zip"))
    with zipfile.ZipFile(zip_file, "r") as csv_data:
        csv_file = next(
            name for name in csv_data.namelist()
            if name.endswith(".csv")
        )
        if not csv_file.endswith(".csv"):
            return
        date_parts = csv_file.split("-")[2:5]
        file_date = '-'.join(date_parts)
        with csv_data.open(csv_file) as file:
            lines = file.read().decode("utf-8").splitlines()

            df = spark.read.csv(
                spark.sparkContext.parallelize(lines),
                header=True,
                inferSchema=True
            )

            df1 = df.withColumn("source_file", lit(csv_file)) \
                    .withColumn("file_date", to_date(lit(file_date))) \
                    .withColumn("brand", \
                                when( 
                                    col("model").isNotNull() & (trim("model") != ""), 
                                    split(trim("model"), "\\s+").getItem(0) 
                               ).otherwise(lit("Unknown")) 
                    ) \
                    .withColumn(
                        "primary_key",
                        sha2(to_json(struct("file_date", "serial_number")), 256)
                    ) 
            
            model_capacity = df.select("model", "capacity_bytes") \
            .dropDuplicates()

            window_spec = Window.orderBy(desc("capacity_bytes"))
            capacity_bytes_df = model_capacity.withColumn(
                "storage_ranking", 
                dense_rank().over(window_spec)
            )
            capacity_bytes_df = capacity_bytes_df.select(
                "model", 
                "capacity_bytes", 
                "storage_ranking"
            )

            df = df1.join(
                capacity_bytes_df,
                ["model","capacity_bytes"],
                "left"
            )

            df.select(
                "source_file", 
                "file_date", 
                "brand", 
                "capacity_bytes", 
                "storage_ranking", 
                "primary_key"
                ) \
                .dropDuplicates() \
                .orderBy(asc("storage_ranking")) \
                .show() 
            
            
if __name__ == "__main__":
    hard_drive_failures()