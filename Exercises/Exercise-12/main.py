from pathlib import Path
import polars as pl
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import (
    DoubleType, NestedField, StringType, TimestampType, TimestamptzType,
)

def get_catalog(warehouse_dir: str = "warehouse") -> SqlCatalog:
    """Open (or create) the local Iceberg catalog. Provided for you: don't change it.

    The catalog itself is a SQLite file at <warehouse_dir>/catalog.db.
    Table data and metadata files are written under <warehouse_dir>.
    """
    warehouse = Path(warehouse_dir).resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "lakehouse",
        uri=f"sqlite:///{warehouse / 'catalog.db'}",
        warehouse=warehouse.as_uri(),
    )

def run(bronze_dir: str = "data/bronze/trips", warehouse_dir: str = "warehouse") -> None:
    """Load the bronze Parquet partitions into the Iceberg table `bronze.trips`.

    See README.md for the required schema, partitioning and snapshot rules.
    The tests call this function directly, so keep this signature.
    """
    catalog = get_catalog(warehouse_dir)
    namespace = "bronze"
    identifier = ("bronze", "trips")
    if not catalog.namespace_exists(namespace):
        catalog.create_namespace(namespace)
    # your code here
    schema = Schema(
        NestedField(field_id=1, name="ride_id", field_type=StringType(), required=True),
        NestedField(field_id=2, name="rideable_type", field_type=StringType(), required=False),
        NestedField(field_id=3, name="started_at", field_type=TimestampType(), required=True),
        NestedField(field_id=4, name="ended_at", field_type=TimestampType(), required=True),
        NestedField(field_id=5, name="start_station_name", field_type=StringType(), required=False),
        NestedField(field_id=6, name="start_station_id", field_type=StringType(), required=False),
        NestedField(field_id=7, name="end_station_name", field_type=StringType(), required=False),
        NestedField(field_id=8, name="end_station_id", field_type=StringType(), required=False),
        NestedField(field_id=9, name="start_lat", field_type=DoubleType(), required=False),
        NestedField(field_id=10, name="start_lng", field_type=DoubleType(), required=False),
        NestedField(field_id=11, name="end_lat", field_type=DoubleType(), required=False),
        NestedField(field_id=12, name="end_lng", field_type=DoubleType(), required=False),
        NestedField(field_id=13, name="member_casual", field_type=StringType(), required=False),
        NestedField(field_id=14, name="source_file", field_type=StringType(), required=False),
        NestedField(field_id=15, name="ingested_at", field_type=TimestamptzType(), required=False),
        identifier_field_ids=[1],
    )

    partition_spec = PartitionSpec(
        PartitionField(
            source_id=3,
            field_id=1000,
            transform=MonthTransform(),
            name="started_at_month",
        )
    )
    if catalog.table_exists(identifier):
        catalog.drop_table(identifier)
    
    print(f"Table {'.'.join(identifier)} has been dropped")

    table = catalog.create_table(
        identifier=identifier,
        schema=schema,
        partition_spec=partition_spec,
    )
    print(f"Table {'.'.join(identifier)} has been created")

    bronze_path = Path(bronze_dir)
    month_dirs = sorted(
        (path for path in bronze_path.glob("year=*/month=*") if path.is_dir()),
        key=lambda path: (
            int(path.parent.name.split("=")[1]),
            int(path.name.split("=")[1]),
        ),
    )
    if not month_dirs:
        raise FileNotFoundError(f"No year/month partitions found in {bronze_path}")

    for month_dir in month_dirs:
        partition = month_dir.relative_to(bronze_path).as_posix()
        month_df = pl.scan_parquet(
            str(month_dir / "*.parquet"),
            hive_partitioning=True,
        ) \
        .drop("year", "month", strict=False) \
        .collect()

        # Converts Polars df to a PyArrow table in order to adjust 
        # the table's schema to match Iceberg's table schema
        arrow_table = month_df.to_arrow().cast(table.schema().as_arrow())
        table.append(
            arrow_table,
            snapshot_properties = {"bronze.partition" : partition}
        )

    row_count = table.scan().to_arrow().num_rows
    print(f"Current bronze.trips row count: {row_count}")

def main():
    run()

if __name__ == "__main__":
    main()