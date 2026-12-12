import csv
import io
import psycopg2
from pathlib import Path

def create_tables(cur, conn):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS accounts (
            customer_id INTEGER PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            address_1 TEXT,
            address_2 TEXT,
            city TEXT,
            state TEXT,
            zip_code INTEGER,
            join_date DATE
        )
    """)
    print("Successfully created accounts table")

    cur.execute("""
        CREATE TABLE IF NOT EXISTS products (
            product_id TEXT PRIMARY KEY,
            product_code INTEGER,
            product_description TEXT
        )
    """)
    print("Successfully created products table")

    cur.execute("""
        CREATE TABLE IF NOT EXISTS transactions (
            transaction_id TEXT PRIMARY KEY,
            transaction_date DATE,
            product_id TEXT,
            product_code INTEGER,
            product_description TEXT,
            quantity INTEGER,
            account_id INTEGER,
            FOREIGN KEY (product_id) REFERENCES products(product_id),
            FOREIGN KEY (account_id) REFERENCES accounts(customer_id)
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_transactions_product_id
        ON transactions(product_id);
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_transactions_account_id
        ON transactions(account_id);
    """)
    print("Successfully created transactions table and indexes")
    return

def connect_to_postgres(csv_files):
    host = "postgres"
    database = "postgres"
    user = "postgres"
    pas = "postgres"
    conn = psycopg2.connect(
        host=host,
        database=database,
        user=user, 
        password=pas
    )
    # your code here
    try:
        cur = conn.cursor()
        create_tables(cur, conn)
        cur.execute("TRUNCATE TABLE transactions, products, accounts")
        for csv_file in csv_files:
            print(f"Inserting data from {csv_file} into PostgreSQL...")
            table_name = str(csv_file).split("/")[-1].split(".")[0]
            with open(csv_file, "r", encoding="utf-8", newline="") as f:
                normalized_csv = io.StringIO()
                csv.writer(normalized_csv).writerows(
                    csv.reader(f, skipinitialspace=True)
                )
                normalized_csv.seek(0)
                cur.copy_expert(
                    f"COPY {table_name} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)",
                    normalized_csv,
                )
                conn.commit()

    except Exception as e:
        print(f"Error occurred: {e}")
        conn.rollback()

    finally:
        cur.close()
        conn.close()

def fetch_csv_files():
    # your code here
    data_dir = Path(__file__).parent / "data"
    csv_files = [file for file in data_dir.rglob("*.csv")]
    return csv_files

if __name__ == "__main__":
    csv_files = fetch_csv_files()
    connect_to_postgres(csv_files)