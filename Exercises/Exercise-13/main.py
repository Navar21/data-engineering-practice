import polars as pl
from pathlib import Path
from pyiceberg.expressions import In
from setup_table import get_catalog
from pyiceberg.types import TimestamptzType

def run(warehouse_dir: str = "warehouse", corrections_dir: str = "data/corrections") -> dict:
    """Apply the corrections in `corrections_dir` to the Iceberg table `bronze.trips`.

    See README.md for the steps and the dict this function must return.
    The tests call this function directly, so keep this signature.
    """
    try:
        table = get_catalog(warehouse_dir).load_table("bronze.trips")

        # Retrieve's the row count for the snapshot
        rows_before = table.scan().to_arrow().num_rows

        # Bookmarks the snapshot id
        pre_snap_id = table.current_snapshot().snapshot_id
        if pre_snap_id is None:
            raise ValueError("Table is empty and has no current snapshot to tag")

        table.manage_snapshots().create_tag(
            snapshot_id=pre_snap_id, 
            tag_name="pre_corrections"
        ).commit()
        # your code here
        
        # Evolves the schema for the table with column corrected_at
        table.update_schema().add_column("corrected_at", TimestamptzType()).commit()

        # Deletes matching ride_id rows from the deletes.csv 
        deletes_arrow = pl.read_csv(
            Path(corrections_dir) / "deletes.csv"
        ).to_arrow()
        delete_ids = deletes_arrow["ride_id"].to_pylist()
        delete_filter = In("ride_id", delete_ids)
        deleted_count = table.scan(row_filter=delete_filter).to_arrow().num_rows
        table.delete(delete_filter=delete_filter)

        updates_arrow = pl.read_parquet(
            Path(corrections_dir) / "ride_updates.parquet"
        ).to_arrow()
        # Convert Arrow schema to Iceberg's field types
        target_arrow_schema = table.schema().as_arrow()
        updates_arrow = updates_arrow.cast(target_arrow_schema)
        upsert_res = table.upsert(
            df=updates_arrow, 
            join_cols=["ride_id"]
        )
        
        compacted_data = table.scan().to_arrow()
        table.overwrite(compacted_data)

        # Create a snapshot with tag for post corrections
        post_snap_id = table.current_snapshot().snapshot_id
        table.manage_snapshots().create_tag(
            snapshot_id=post_snap_id,
            tag_name="post_corrections"
        ).commit()
        rows_after = table.scan().to_arrow().num_rows
        
        refs_table = table.inspect.refs()
        referenced_ids = set(refs_table["snapshot_id"].to_pylist())
        all_snapshot_ids = {snap.snapshot_id for snap in table.snapshots()}
        unreferenced_ids = list(all_snapshot_ids - referenced_ids)

        if unreferenced_ids:
            expire_builder = table.maintenance.expire_snapshots()
            for snap_id in unreferenced_ids:
                expire_builder = expire_builder.by_id(snap_id)
            expire_builder.commit()

        return {
            "rows_before" : rows_before,
            "rows_after" : rows_after,
            "updated" : upsert_res.rows_updated,
            "inserted" : upsert_res.rows_inserted,
            "deleted" : deleted_count
        }

    except Exception as e:
        print(f"Failed due to {e}")

def main():
    summary_dict = run()
    print(summary_dict)

if __name__ == "__main__":
    main()