
import argparse
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import psycopg
from psycopg import sql
from dotenv import load_dotenv


# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = ROOT / "data" / "gold" / "olist"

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


# ==================================================
# 2. GOLD TABLE CONFIGURATION
# ==================================================

# Each table's primary key reflects its Gold grain.

PRIMARY_KEYS = {
    "dim_customer": ["customer_id"],
    "dim_seller": ["seller_id"],
    "dim_product": ["product_id"],
    "dim_date": ["date_key"],
    "fct_order_items": ["order_id", "order_item_id"],
    "fct_payments": ["order_id", "payment_sequential"],
    "fct_orders": ["order_id"],
    "fct_reviews": ["review_id", "order_id"],
}

EXPECTED_COUNTS = {
    "dim_customer": 99441,
    "dim_seller": 3095,
    "dim_product": 32951,
    "dim_date": 774,
    "fct_order_items": 112650,
    "fct_payments": 103886,
    "fct_orders": 99441,
    "fct_reviews": 99224,
}

BATCH_SIZE = 2000


# ==================================================
# 3. PARQUET TO POSTGRESQL TYPE MAPPING
# ==================================================

def postgres_type(arrow_type):

    if pa.types.is_string(arrow_type):
        return "TEXT"

    if pa.types.is_large_string(arrow_type):
        return "TEXT"

    if pa.types.is_int32(arrow_type):
        return "INTEGER"

    if pa.types.is_int64(arrow_type):
        return "BIGINT"

    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"

    if pa.types.is_float64(arrow_type):
        return "DOUBLE PRECISION"

    if pa.types.is_date(arrow_type):
        return "DATE"

    if pa.types.is_timestamp(arrow_type):
        if arrow_type.tz is not None:
            return "TIMESTAMPTZ"

        return "TIMESTAMP"

    if pa.types.is_decimal(arrow_type):
        return (
            f"NUMERIC({arrow_type.precision}, "
            f"{arrow_type.scale})"
        )

    raise TypeError(
        f"Unsupported Parquet type: {arrow_type}"
    )


# ==================================================
# 4. CREATE TABLE FROM PARQUET SCHEMA
# ==================================================

def create_table(cursor, table_name, schema):

    primary_keys = PRIMARY_KEYS[table_name]

    column_definitions = []

    for field in schema:

        data_type = postgres_type(field.type)

        definition = sql.SQL("{} {}").format(
            sql.Identifier(field.name),
            sql.SQL(data_type),
        )

        if field.name in primary_keys or not field.nullable:
            definition += sql.SQL(" NOT NULL")

        column_definitions.append(definition)

    pk_columns = sql.SQL(", ").join(
        sql.Identifier(key)
        for key in primary_keys
    )

    column_definitions.append(
        sql.SQL("PRIMARY KEY ({})").format(pk_columns)
    )

    query = sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} ({})"
    ).format(
        sql.Identifier("analytics", table_name),
        sql.SQL(", ").join(column_definitions),
    )

    cursor.execute(query)


# ==================================================
# 5. LOAD AND VALIDATE ONE GOLD TABLE
# ==================================================

def load_table(table_name):

    print("\n" + "=" * 65)
    print(f"LOADING: analytics.{table_name}")
    print("=" * 65)

    parquet_path = GOLD_DIR / table_name

    if not parquet_path.is_dir():
        raise FileNotFoundError(
            f"Missing Gold dataset: {parquet_path}"
        )

    dataset = ds.dataset(
        str(parquet_path),
        format="parquet",
    )

    schema = dataset.schema
    column_names = schema.names
    primary_keys = PRIMARY_KEYS[table_name]

    if not set(primary_keys).issubset(column_names):
        raise ValueError(
            f"Missing primary key columns in {table_name}"
        )

    source_count = dataset.count_rows()

    if source_count != EXPECTED_COUNTS[table_name]:
        raise ValueError(
            f"Unexpected Gold row count for {table_name}: "
            f"{source_count}"
        )

    print(f"Source rows: {source_count:,}")

    # The transaction is committed only after
    # every validation succeeds.

    with psycopg.connect(**DB_CONFIG) as conn:

        with conn.cursor() as cursor:

            cursor.execute(
                "SELECT current_database(), current_user"
            )

            db_name, db_user = cursor.fetchone()

            if (
                db_name != "orderflow"
                or db_user != "orderflow_app"
            ):
                raise ValueError(
                    "Unexpected database or database user"
                )

            create_table(
                cursor,
                table_name,
                schema,
            )

            target = sql.Identifier(
                "analytics",
                table_name,
            )

            cursor.execute(
                sql.SQL("TRUNCATE TABLE {}").format(target)
            )

            # Build the COPY statement safely
            # using PostgreSQL identifiers.

            columns_sql = sql.SQL(", ").join(
                sql.Identifier(name)
                for name in column_names
            )

            copy_query = sql.SQL(
                "COPY {} ({}) FROM STDIN"
            ).format(
                target,
                columns_sql,
            )

            loaded_count = 0
            seen_keys = set()

            # Stream batches rather than loading
            # the entire dataset into memory.

            with cursor.copy(copy_query) as copy:

                for batch in dataset.to_batches(
                    batch_size=BATCH_SIZE
                ):

                    for record in batch.to_pylist():

                        key = tuple(
                            record[name]
                            for name in primary_keys
                        )

                        if any(
                            value is None
                            or (
                                isinstance(value, str)
                                and not value.strip()
                            )
                            for value in key
                        ):
                            raise ValueError(
                                f"Invalid primary key "
                                f"in {table_name}: {key}"
                            )

                        if key in seen_keys:
                            raise ValueError(
                                f"Duplicate primary key "
                                f"in {table_name}: {key}"
                            )

                        seen_keys.add(key)

                        row = tuple(
                            record[name]
                            for name in column_names
                        )

                        copy.write_row(row)
                        loaded_count += 1

            # --------------------------------------
            # TARGET VALIDATION
            # --------------------------------------

            cursor.execute(
                sql.SQL("SELECT COUNT(*) FROM {}").format(
                    target
                )
            )

            target_count = cursor.fetchone()[0]

            if (
                loaded_count != source_count
                or target_count != source_count
                or len(seen_keys) != source_count
            ):
                raise ValueError(
                    f"Validation failed for {table_name}"
                )

            print(f"Transferred rows: {loaded_count:,}")
            print(f"PostgreSQL rows: {target_count:,}")
            print(f"Unique primary keys: {len(seen_keys):,}")
            print("Validation: PASSED")

    print(f"COMPLETED: analytics.{table_name}")


# ==================================================
# 6. COMMAND-LINE ENTRY POINT
# ==================================================

def main():

    parser = argparse.ArgumentParser(
        description="Load OrderFlow Gold Parquet into PostgreSQL"
    )

    parser.add_argument(
        "--tables",
        nargs="+",
        required=True,
        choices=list(PRIMARY_KEYS),
        help="Gold tables to load",
    )

    args = parser.parse_args()

    print("=" * 65)
    print("ORDERFLOW - REUSABLE POSTGRESQL GOLD LOADER")
    print("=" * 65)

    for table_name in args.tables:
        load_table(table_name)

    print("\n" + "=" * 65)
    print("ALL REQUESTED GOLD LOADS COMPLETED")
    print("=" * 65)


if __name__ == "__main__":
    main()
