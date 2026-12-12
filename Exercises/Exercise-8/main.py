import duckdb
from pathlib import Path

def perform_queries(conn):
    print("Electric cars per city")
    cars_per_city = conn.execute("""
        SELECT CITY, COUNT(*) AS cars_per_city 
        FROM electric_cars
        GROUP BY CITY
        ORDER BY cars_per_city DESC
        """
    ).fetchall()
    for row in cars_per_city:
        car = row[0]
        count = row[1]
        print(f"{car} - {count}")
    print("\n")

    print("Top 3 most popular electric vehicles")
    top_3_electric_vehicles = conn.execute("""
        WITH TEMP AS (
            SELECT DISTINCT MAKE, 
            COUNT(*) OVER (PARTITION BY MAKE) AS total_vehicles
            FROM electric_cars
        )
        SELECT *
        FROM TEMP
        ORDER BY total_vehicles DESC
        LIMIT 3
        """
    ).fetchall()
    for row in top_3_electric_vehicles:
        car = row[0]
        count = row[1]
        print(f"{car} - {count}")
    print("\n")

    print("Most popular vehicle per postal code")
    most_popular_car_per_pc = conn.execute("""
        SELECT "POSTAL CODE", MAKE, MODEL
        FROM (
            SELECT MAKE, MODEL, "POSTAL CODE",
            COUNT(*) AS car_count,
            ROW_NUMBER() OVER (PARTITION BY "POSTAL CODE" ORDER BY COUNT(*) DESC) AS rank
            FROM electric_cars
            GROUP BY MAKE, MODEL, "POSTAL CODE"
        )
        WHERE rank = 1
        """
    ).fetchall()
    for row in most_popular_car_per_pc:
        make = row[0]
        model = row[1]
        postal_code = row[2]
        print(f"{make} {model} {postal_code}")
    print("\n")

    no_of_vehicles_per_my = conn.sql("""
        SELECT "MODEL YEAR" AS model_year, COUNT(*) AS cars_per_model_year
        FROM electric_cars
        GROUP BY "MODEL YEAR"
        ORDER BY "MODEL YEAR"
    """)

    output_path = Path(__file__).resolve().parent / "output"
    output_path.mkdir(parents=True, exist_ok=True)
    no_of_vehicles_per_my.write_parquet(
        str(output_path),
        partition_by=["model_year"],
        overwrite=True,
    )
    
    conn.close()

def truncate_and_load(conn, csv_file):
    # Keep reruns from appending duplicate rows
    conn.execute("TRUNCATE TABLE electric_cars")
    conn.execute("""
        INSERT INTO electric_cars
        SELECT *
        FROM read_csv(?, header = true, all_varchar = true, nullstr = '')
    """, [str(csv_file)])
    return conn

def create_table():
    exercise_dir = Path(__file__).parent
    csv_file = next((exercise_dir / "data").glob("*.csv"))
    db_path = exercise_dir / "electric_cars.duckdb"

    conn = duckdb.connect(str(db_path))

    conn.execute("""
        CREATE TABLE IF NOT EXISTS electric_cars (
            "VIN (1-10)" VARCHAR,
            "County" VARCHAR,
            "City" VARCHAR,
            "State" VARCHAR,
            "Postal Code" VARCHAR,
            "Model Year" SMALLINT,
            "Make" VARCHAR,
            "Model" VARCHAR,
            "Electric Vehicle Type" VARCHAR,
            "Clean Alternative Fuel Vehicle (CAFV) Eligibility" VARCHAR,
            "Electric Range" INTEGER,
            "Base MSRP" BIGINT,
            "Legislative District" SMALLINT,
            "DOL Vehicle ID" BIGINT,
            "Vehicle Location" VARCHAR,
            "Electric Utility" VARCHAR,
            "2020 Census Tract" VARCHAR
        )
    """)
    return conn, csv_file

if __name__ == "__main__":
    conn, csv_file = create_table()
    conn = truncate_and_load(conn, csv_file)
    perform_queries(conn)