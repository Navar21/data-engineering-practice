from pathlib import Path
import duckdb
from pyiceberg.exceptions import NoSuchTableError
from setup_table import get_catalog

SQL_DIR = Path(__file__).resolve().parent / "sql"

# Iceberg table name -> SQL file that builds it, in the order they must run.
MODELS = {
    "silver.trips": "silver_trips.sql",
    "gold.daily_station_metrics": "gold_daily_station_metrics.sql",
    "gold.top_routes": "gold_top_routes.sql",
    "gold.daily_rides_rolling": "gold_daily_rides_rolling.sql",
}

def run(warehouse_dir: str = "warehouse") -> None:
    """Build the silver and gold Iceberg tables from `bronze.trips` using DuckDB SQL.

    See README.md for the spec of each model.
    The tests call this function directly, so keep this signature.
    """
    catalog = get_catalog(warehouse_dir)
    con = duckdb.connect()
    con.sql("LOAD iceberg")

    bronze = catalog.load_table("bronze.trips")
    con.sql(
        "CREATE OR REPLACE VIEW bronze_trips AS "
        f"SELECT * FROM iceberg_scan('{bronze.metadata_location}')"
    )

    catalog.create_namespace_if_not_exists("silver")
    catalog.create_namespace_if_not_exists("gold")

    for table_name, sql_file in MODELS.items():
        query = (SQL_DIR / sql_file).read_text()
        view_name = table_name.replace(".", "_")
        con.sql(f"CREATE OR REPLACE TABLE {view_name} AS {query}")

        data = con.table(view_name).fetch_arrow_table()
        try:
            catalog.drop_table(table_name)
        except NoSuchTableError:
            pass

        catalog.create_table(table_name, schema=data.schema).append(data)

    for table_name in MODELS:
        if table_name.startswith("gold."):
            view_name = table_name.replace(".", "_")
            print(f"\n{table_name} (first 10 rows):")
            con.sql(f"SELECT * FROM {view_name}").show()

    con.close()

def main():
    run()

if __name__ == "__main__":
    main()