import polars as pl
from pathlib import Path
from datetime import datetime, timezone

def run(raw_dir: str = "data/raw", output_dir: str = "output") -> None:
    """Ingest every raw CSV in `raw_dir` into the bronze layer under `output_dir`.

    See README.md for the required output layout, schema and rules.
    The tests call this function directly, so keep this signature.
    """
    # your code here
    RAW_SCHEMA = {
        "ride_id": pl.String,
        "rideable_type": pl.String,
        "started_at": pl.Datetime,
        "ended_at": pl.Datetime,
        "start_station_name": pl.String,
        "start_station_id": pl.String,
        "end_station_name": pl.String,
        "end_station_id": pl.String,
        "start_lat": pl.Float64,
        "start_lng": pl.Float64,
        "end_lat": pl.Float64,
        "end_lng": pl.Float64,
        "member_casual": pl.String
    }
    csv_files = sorted(Path(raw_dir).glob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {raw_dir}")
    
    expected_cols = list(RAW_SCHEMA.keys())
    rejected = []
    ingested_at = datetime.now(timezone.utc)
    for csv_file in csv_files:
        lazy_df = pl.scan_csv(csv_file)

        actual_cols = lazy_df.collect_schema().names()
        if "rider_type" in actual_cols:
            lazy_df = lazy_df.rename(
                {"rider_type": "member_casual"}
            )
            actual_cols = lazy_df.collect_schema().names()

        unknown_cols = set(actual_cols) - set(expected_cols)
        missing_cols = set(expected_cols) - set(actual_cols)

        if unknown_cols or missing_cols:
            raise ValueError(
                f"Schema mismatch: \n"
                f"Unknown columns {sorted(unknown_cols)} \n"
                f"Missing columns {sorted(missing_cols)} from {csv_file}"
            )
        ride_id_invalid = pl.col("ride_id") \
            .is_null()
        started_at_invalid = pl.col("started_at") \
            .str.to_datetime("%Y-%m-%d %H:%M:%S", strict=False) \
            .is_null()
        ended_at_invalid = pl.col("ended_at") \
            .str.to_datetime("%Y-%m-%d %H:%M:%S", strict=False) \
            .is_null()

        reject_columns = expected_cols + [
            "reject_reason",
            "source_file",
            "ingested_at",
        ]
        rejected_rows = lazy_df.filter(
            ride_id_invalid | started_at_invalid | ended_at_invalid
            ) \
            .with_columns(
                pl.when(ride_id_invalid) \
                .then(pl.lit("missing_ride_id")) \
                .when(started_at_invalid) \
                .then(pl.lit("invalid_started_at")) \
                .otherwise(pl.lit("invalid_ended_at")) \
                .alias("reject_reason")
            ) \
            .with_columns(
                pl.lit(str(csv_file.name)).alias("source_file")
            ).with_columns(
                pl.lit(ingested_at).alias("ingested_at")
            ) \
            .select(reject_columns)
        rejected.append(rejected_rows.collect())

        clean_data = lazy_df.filter(~(ride_id_invalid | started_at_invalid | ended_at_invalid)) \
            .unique(subset=["ride_id"], keep="first") \
            .with_columns(
                pl.col("started_at").str.to_datetime(
                    format="%Y-%m-%d %H:%M:%S", strict=False
                ),
                pl.col("ended_at").str.to_datetime(
                    format="%Y-%m-%d %H:%M:%S", strict=False
                ),
            ) \
            .with_columns(
                pl.lit(str(csv_file.name)).alias("source_file")
            ).with_columns(
                pl.lit(ingested_at).alias("ingested_at")
            ) \
            .with_columns(
                pl.col("started_at").dt.year().alias("year")
            ) \
            .with_columns(
                pl.col("started_at").dt.month().alias("month")
            ) \
            .collect()
        out_path = Path(output_dir) / "bronze" / "trips" 
        clean_data.write_parquet(
            out_path,
            partition_by=["year", "month"],
            mkdir=True
        )
    if rejected:
        out_df = pl.concat(rejected, how="vertical_relaxed")
    out_path = Path(output_dir) / "bronze" / "_rejects" / "trips_rejects.parquet"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_df.write_parquet(out_path)

def main():
    run()
    trips_1 = pl.read_parquet(Path("output/bronze") / "trips" / "year=2024"/"month=1"/"*.parquet")
    rejected = pl.read_parquet(Path("output/bronze") / "_rejects" / "trips_rejects.parquet")

    print(trips_1)
    print(rejected)

if __name__ == "__main__":
    main()