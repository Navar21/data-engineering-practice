
import json
from pathlib import Path
import duckdb
from datetime import datetime, timezone
from pyiceberg.expressions import In
import polars as pl
from calendar import monthrange
from datetime import timedelta
from setup_table import GOLD_SQL, get_catalog, reset_warehouse

# Data quality gates: a file that breaks any of these must not be committed.
MAX_REJECT_RATE = 0.01
MAX_NEGATIVE_DURATION_RATE = 0.005
MIN_ROWS = 1_000

# Table property on bronze.trips that records which incoming files are already loaded.
PROCESSED_PROPERTY = "pipeline.processed_files"

class DataQualityError(Exception):
    """Raised when an incoming file fails one or more data quality gates."""

def parse_file(csv_file, incoming_dir, raw_schema, ingested_at):
    """Parse a CSV file and separate rejected rows from clean rows."""

    lazy_df = pl.scan_csv(Path(incoming_dir) / csv_file)

    expected_cols = list(raw_schema.keys())
    actual_cols = lazy_df.collect_schema().names()

    unknown_cols = set(actual_cols) - set(expected_cols)
    missing_cols = set(expected_cols) - set(actual_cols)

    if unknown_cols or missing_cols:
        raise ValueError(
            f"Schema mismatch: \n"
            f"Unknown columns {sorted(unknown_cols)} \n"
            f"Missing columns {sorted(missing_cols)} from {csv_file}"
        )

    ride_id_invalid = pl.col("ride_id").is_null()

    started_at_invalid = (
        pl.col("started_at")
        .str.to_datetime("%Y-%m-%d %H:%M:%S", strict=False)
        .is_null()
    )

    ended_at_invalid = (
        pl.col("ended_at")
        .str.to_datetime("%Y-%m-%d %H:%M:%S", strict=False)
        .is_null()
    )

    reject_columns = expected_cols + [
        "reject_reason",
        "source_file",
        "ingested_at",
    ]

    rejected_rows = (
        lazy_df.filter(
            ride_id_invalid | started_at_invalid | ended_at_invalid
        )
        .with_columns(
            pl.when(ride_id_invalid)
            .then(pl.lit("missing_ride_id"))
            .when(started_at_invalid)
            .then(pl.lit("invalid_started_at"))
            .otherwise(pl.lit("invalid_ended_at"))
            .alias("reject_reason")
        )
        .with_columns(
            pl.lit(str(csv_file)).alias("source_file")
        )
        .with_columns(
            pl.lit(ingested_at).alias("ingested_at")
        )
        .select(reject_columns)
    )

    cleaned_columns = expected_cols + [
        "source_file",
        "ingested_at",
    ]

    clean_data = (
        lazy_df.filter(
            ~(ride_id_invalid | started_at_invalid | ended_at_invalid)
        )
        .unique(subset=["ride_id"], keep="first")
        .with_columns(
            pl.col("started_at").str.to_datetime(
                format="%Y-%m-%d %H:%M:%S",
                strict=False
            ),
            pl.col("ended_at").str.to_datetime(
                format="%Y-%m-%d %H:%M:%S",
                strict=False
            ),
        )
        .with_columns(
            pl.lit(str(csv_file)).alias("source_file")
        )
        .with_columns(
            pl.lit(ingested_at).alias("ingested_at")
        )
        .select(cleaned_columns)
    )

    return clean_data, rejected_rows

def check_quality(csv_file, lazy_df, clean_data, rejected_rows):
    """Check whether a file passes all data quality gates."""

    rejected_count = rejected_rows.select(pl.len()).collect().item()
    raw_count = lazy_df.select(pl.len()).collect().item()

    reject_rate = rejected_count / raw_count

    good_rows_filtered = (
        clean_data
        .filter(pl.col("ended_at") < pl.col("started_at"))
        .select(pl.len())
        .collect()
        .item()
    )

    good_rows = clean_data.select(pl.len()).collect().item()
    negative_duration_rate = good_rows_filtered / good_rows

    failures = []

    if reject_rate > MAX_REJECT_RATE:
        failures.append(
            f"reject_rate={round(reject_rate, 3)} > {MAX_REJECT_RATE}"
        )

    if negative_duration_rate > MAX_NEGATIVE_DURATION_RATE:
        failures.append(
            f"negative_duration_rate={round(negative_duration_rate, 4)} "
            f"> {MAX_NEGATIVE_DURATION_RATE}"
        )

    if good_rows < MIN_ROWS:
        failures.append(
            f"good_rows={int(good_rows)} < {MIN_ROWS}"
        )

    if failures:
        raise DataQualityError(f"{csv_file}: " + "; ".join(failures))

def dedupe_file(incoming_df, bronze_table):
    """Remove ride IDs that already exist in the Bronze table."""

    incoming_ride_ids = incoming_df["ride_id"].to_list()

    if incoming_ride_ids:
        arrow_table = bronze_table.scan(
            row_filter=In("ride_id", incoming_ride_ids),
            selected_fields=("ride_id",)
        ).to_arrow()

        existing_ids_df = pl.from_arrow(arrow_table)

        new_rows_df = incoming_df.join(
            existing_ids_df,
            on="ride_id",
            how="anti"
        )
    else:
        new_rows_df = incoming_df

    return new_rows_df

def commit_file(new_rows_df, bronze_table, processed_files, csv_file):
    """Append new Bronze rows and update the processed-files property."""
    updated_processed_files = [*processed_files, csv_file]
    with bronze_table.transaction() as txn:
        arrow_schema = bronze_table.schema().as_arrow()
        arrow_table = new_rows_df.to_arrow().cast(arrow_schema)
        temp_arrow_table = arrow_table

        if not new_rows_df.is_empty():
            txn.append(
                df=arrow_table,
                snapshot_properties={
                    "pipeline.source_file": csv_file
                },
            )

        txn.set_properties(
            **{
                PROCESSED_PROPERTY: json.dumps(updated_processed_files)
            }
        )

    return temp_arrow_table, updated_processed_files

def refresh_gold(temp_arrow_table, bronze_table, gold_table):
    """Refresh the Gold partition affected by the newly committed rows."""

    if temp_arrow_table.num_rows > 0:
        con = duckdb.connect()

        con.register("temp_table", temp_arrow_table)

        month_start_date = con.sql("""
            SELECT
                MIN(DATE(started_at))
            FROM temp_table
        """).fetchone()[0]

        next_month_start_date = month_start_date + timedelta(
            days=monthrange(
                month_start_date.year,
                month_start_date.month
            )[1]
        )

        filtered_source = f"""(
            SELECT *
            FROM iceberg_scan('{bronze_table.metadata_location}')
            WHERE DATE(started_at) >= '{month_start_date}'
            AND DATE(started_at) < '{next_month_start_date}'
        )"""

        data = con.sql(
            GOLD_SQL.format(source=filtered_source)
        ).to_arrow_table()

        gold_table.dynamic_partition_overwrite(data)

def run(
    incoming_dir: str = "data/incoming",
    warehouse_dir: str = "warehouse"
) -> dict:
    """Load every not-yet-processed file into Bronze, then refresh Gold."""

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

    catalog = get_catalog(warehouse_dir)

    bronze_table = catalog.load_table("bronze.trips")

    value = bronze_table.properties.get(PROCESSED_PROPERTY, "[]")
    processed_files = json.loads(value)

    gold_table = catalog.load_table("gold.daily_station_metrics")

    incoming_data = sorted(Path(incoming_dir).glob("*.csv"))

    if not incoming_data:
        raise ValueError("There is no incoming data")

    csv_files = [file.name for file in incoming_data]

    skipped_files = []
    to_be_processed = []

    for csv_file in csv_files:
        if csv_file in processed_files:
            skipped_files.append(csv_file)
            continue

        to_be_processed.append(csv_file)

    rejected = []
    updated_processed_files = []
    ingested_at = datetime.now(timezone.utc)

    for csv_file in to_be_processed:

        # 1. Parse the incoming file.
        clean_data, rejected_rows = parse_file(
            csv_file,
            incoming_dir,
            RAW_SCHEMA,
            ingested_at
        )

        rejected.append(rejected_rows.collect())

        lazy_df = pl.scan_csv(Path(incoming_dir) / csv_file)

        # 2. Check the data quality gates.
        check_quality(
            csv_file,
            lazy_df,
            clean_data,
            rejected_rows
        )

        # 3. Collect and deduplicate the incoming rows.
        incoming_df = clean_data.collect()

        new_rows_df = dedupe_file(
            incoming_df,
            bronze_table
        )

        # 4. Commit the new rows and processed-file property.
        temp_arrow_table, updated_processed_files = commit_file(
            new_rows_df,
            bronze_table,
            processed_files,
            csv_file
        )

        # 5. Refresh the affected Gold partition.
        refresh_gold(
            temp_arrow_table,
            bronze_table,
            gold_table
        )

    return {
        "processed": updated_processed_files,
        "skipped": skipped_files
    }

def main():
    if not Path("warehouse/catalog.db").exists():
        reset_warehouse()

    try:
        files = run()
        print(files)
    except DataQualityError as e:
        print(e)

if __name__ == "__main__":
    main()
