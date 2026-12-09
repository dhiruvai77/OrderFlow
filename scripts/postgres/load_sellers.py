
import os
from pathlib import Path

import psycopg
import pyarrow.parquet as pq
from dotenv import load_dotenv


# ================================================
# 1. CONFIGURATION
# ================================================

ROOT = Path(__file__).resolve().parents[2]

GOLD_PATH = ROOT / "data" / "gold" / "olist" / "dim_seller"

load_dotenv(ROOT / ".env")

DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}

missing = [
    key for key, value in DB_CONFIG.items()
    if not value
]

if missing:
    raise ValueError(
        "Missing database settings: " + ", ".join(missing)
    )


# ================================================
# 2. READ GOLD PARQUET
# ================================================

print("=" * 60)
print("ORDERFLOW - LOAD DIM_SELLER INTO POSTGRESQL")
print("=" * 60)

if not GOLD_PATH.is_dir():
    raise FileNotFoundError(
        f"Gold dataset not found: {GOLD_PATH}"
    )

columns = [
    "seller_id",
    "zip_code_prefix",
    "city",
    "state",
]

table = pq.read_table(GOLD_PATH)

if table.column_names != columns:
    raise ValueError(
        f"Unexpected Gold schema: {table.column_names}"
    )

rows = [
    tuple(record[column] for column in columns)
    for record in table.to_pylist()
]

source_count = len(rows)

print(f"\nGold Parquet records: {source_count:,}")


# ================================================
# 3. VALIDATE SOURCE
# ================================================

if source_count != 3095:
    raise ValueError(
        f"Unexpected seller count: {source_count}"
    )

seller_ids = [row[0] for row in rows]

if any(
    not isinstance(seller_id, str)
    or not seller_id.strip()
    for seller_id in seller_ids
):
    raise ValueError("Invalid seller IDs detected")

if len(set(seller_ids)) != source_count:
    raise ValueError("Duplicate seller IDs detected")

if any(
    len(row[0]) > 32
    or (
        row[3] is not None
        and len(row[3]) > 2
    )
    for row in rows
):
    raise ValueError(
        "Source values exceed PostgreSQL column limits"
    )

print("Source validation: PASSED")


# ================================================
# 4. CONNECT TO POSTGRESQL
# ================================================

with psycopg.connect(**DB_CONFIG) as conn:

    with conn.cursor() as cursor:

        cursor.execute(
            "SELECT current_database(), current_user"
        )

        database, user = cursor.fetchone()

        print(f"\nConnected database: {database}")
        print(f"Connected user: {user}")

        if database != "orderflow":
            raise ValueError("Unexpected database")

        # ========================================
        # 5. CREATE TABLE
        # ========================================

        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS
            analytics.dim_seller (
                seller_id VARCHAR(32) PRIMARY KEY,
                zip_code_prefix TEXT,
                city TEXT,
                state VARCHAR(2)
            )
            """
        )

        print("\nTable: analytics.dim_seller")

        # ========================================
        # 6. FULL-REFRESH LOADING
        # ========================================

        cursor.execute(
            "TRUNCATE TABLE analytics.dim_seller"
        )

        loaded_count = 0

        with cursor.copy(
            """
            COPY analytics.dim_seller
            (seller_id, zip_code_prefix, city, state)
            FROM STDIN
            """
        ) as copy:

            for row in rows:
                copy.write_row(row)
                loaded_count += 1

        print(f"Rows transferred: {loaded_count:,}")

        # ========================================
        # 7. VALIDATE POSTGRESQL DATA
        # ========================================

        cursor.execute(
            """
            SELECT
                COUNT(*),
                COUNT(DISTINCT seller_id)
            FROM analytics.dim_seller
            """
        )

        target_count, unique_count = cursor.fetchone()

        print("\nPOSTGRESQL VALIDATION")

        print(f"Source records: {source_count:,}")
        print(f"Target records: {target_count:,}")
        print(f"Unique seller IDs: {unique_count:,}")

        if (
            loaded_count != source_count
            or target_count != source_count
            or unique_count != source_count
        ):
            raise ValueError(
                "Seller row-count or key validation failed"
            )

        # Compare actual source and destination rows.
        cursor.execute(
            """
            SELECT
                seller_id,
                zip_code_prefix,
                city,
                state
            FROM analytics.dim_seller
            """
        )

        target_rows = cursor.fetchall()

        if set(target_rows) != set(rows):
            raise ValueError(
                "PostgreSQL data differs from Gold Parquet"
            )

        print("Source-to-target data comparison: PASSED")

    # Successful transaction is committed here.
    # An exception causes rollback instead.

print("\n" + "=" * 60)
print("DIM_SELLER POSTGRESQL LOAD COMPLETED")
print("=" * 60)
