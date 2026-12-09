
import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv


# ================================================
# 1. PROJECT CONFIGURATION
# ================================================

ROOT = Path(__file__).resolve().parents[2]

load_dotenv(ROOT / ".env")


# ================================================
# 2. DATABASE CONNECTION SETTINGS
# ================================================

connection_settings = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}

missing_settings = [
    key
    for key, value in connection_settings.items()
    if not value
]

if missing_settings:
    raise ValueError(
        "Missing database configuration: "
        + ", ".join(missing_settings)
    )


# ================================================
# 3. TEST POSTGRESQL CONNECTION
# ================================================

try:
    print("=" * 60)
    print("ORDERFLOW - PYTHON POSTGRESQL CONNECTION TEST")
    print("=" * 60)

    with psycopg.connect(
        **connection_settings,
        connect_timeout=10,
    ) as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                """
                SELECT
                    current_database(),
                    current_user,
                    version()
                """
            )

            database, user, version = cursor.fetchone()

            print(f"\nDatabase: {database}")
            print(f"User: {user}")
            print(f"PostgreSQL: {version.split(',')[0]}")

            cursor.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name IN (
                    'staging',
                    'analytics',
                    'marts'
                )
                ORDER BY schema_name
                """
            )

            schemas = cursor.fetchall()

            print("\nAvailable OrderFlow schemas:")

            for schema in schemas:
                print(f"  - {schema[0]}")

            if len(schemas) != 3:
                raise ValueError(
                    "Expected three project schemas"
                )

    print("\nPOSTGRESQL CONNECTION TEST PASSED")

except psycopg.Error as error:
    print(
        "\nPOSTGRESQL CONNECTION TEST FAILED"
    )
    print(
        f"Error type: {type(error).__name__}"
    )
    raise SystemExit(1)
