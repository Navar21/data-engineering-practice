import polars as pl
from pathlib import Path

def bike_data():
    data_dir = Path(__file__).parent / "data" 
    csv_file = next(data_dir.glob("*.csv"))
    df = pl.scan_csv(csv_file)

    df = df.with_columns( 
            pl.col("started_at").str.strptime(
                pl.Datetime, format="%Y-%m-%d %H:%M:%S"
            ),
            pl.col("ended_at").str.strptime(
                pl.Datetime, format="%Y-%m-%d %H:%M:%S"
            ),
        ) \
        .with_columns(
            pl.col("started_at").dt.date().alias("date")
        )

    ride_count_per_day = df.group_by("date") \
        .agg(
            pl.len().alias("ride_count") 
        ) \
        .sort("date")
    print(ride_count_per_day.collect())

    weekly_counts = ride_count_per_day \
        .with_columns(
            pl.col("date").dt.truncate("1w").alias("week_start")
        ) \
        .with_columns( 
            pl.col("ride_count") 
                .mean() \
                .over("week_start") \
                .alias("average_ride_per_week") \
                .round(1),
            pl.col("ride_count")
                .min() \
                .over("week_start") \
                .alias("min_rides_per_week"),
            pl.col("ride_count")
                .max() \
                .over("week_start") \
                .alias("max_rides_per_week")
        ) \
        .unique(subset=["week_start"])
    weekly_stats = weekly_counts \
        .select(
            "week_start",
            "average_ride_per_week",
            "min_rides_per_week",
            "max_rides_per_week"
        ) \
        .sort("week_start")
    print(weekly_stats.collect())

    current_week = ride_count_per_day \
        .select(
            pl.col("date").alias("date"),
            pl.col("ride_count").alias("current_rides"),
    )

    previous_week = ride_count_per_day \
        .select(
            pl.col("date").dt.offset_by("7d").alias("date"),
            pl.col("date").alias("previous_week_date"),
            pl.col("ride_count").alias("rides_previous_week")
    )

    combined = current_week.join(
        previous_week, 
        on = "date", 
        how = "inner"
    ) \
    .with_columns(
        (pl.col("current_rides").cast(pl.Int64)
          - pl.col("rides_previous_week").cast(pl.Int64)
        ) \
        .alias("ride_difference")
    )

    combined = combined \
        .select(
            pl.col("date").alias("current_date"),
            pl.col("current_rides").alias("rides"),
            "previous_week_date",
            "rides_previous_week",
            "ride_difference"
        ) \
        .sort("current_date")
    print(combined.collect())

if __name__ == "__main__":
    bike_data()