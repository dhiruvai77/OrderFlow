
import os
from decimal import Decimal
from pathlib import Path

import psycopg
from dotenv import load_dotenv


# ============================================
# 1. DATABASE CONFIGURATION
# ============================================

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / ".env")

DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}

if any(not value for value in DB_CONFIG.values()):
    raise ValueError("Missing PostgreSQL configuration")


# ============================================
# 2. EXPECTED GOLD COUNTS
# ============================================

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

# These relationships reflect the Gold model.
# Null foreign keys are checked separately
# only if the business rules prohibit them.

RELATIONSHIPS = [
    ("fct_order_items", "order_id", "fct_orders", "order_id"),
    ("fct_order_items", "customer_id", "dim_customer", "customer_id"),
    ("fct_order_items", "product_id", "dim_product", "product_id"),
    ("fct_order_items", "seller_id", "dim_seller", "seller_id"),
    ("fct_order_items", "purchase_date_key", "dim_date", "date_key"),

    ("fct_payments", "order_id", "fct_orders", "order_id"),
    ("fct_payments", "customer_id", "dim_customer", "customer_id"),
    ("fct_payments", "purchase_date_key", "dim_date", "date_key"),

    ("fct_orders", "customer_id", "dim_customer", "customer_id"),
    ("fct_orders", "purchase_date_key", "dim_date", "date_key"),

    ("fct_reviews", "order_id", "fct_orders", "order_id"),
    ("fct_reviews", "customer_id", "dim_customer", "customer_id"),
    ("fct_reviews", "purchase_date_key", "dim_date", "date_key"),
]


# ============================================
# 3. VALIDATION HELPERS
# ============================================

checks_passed = 0
failures = []


def check(name, actual, expected):
    global checks_passed

    if actual == expected:
        checks_passed += 1
        print(f"[PASS] {name}: {actual}")
    else:
        failures.append((name, actual, expected))
        print(
            f"[FAIL] {name}: "
            f"actual={actual}, expected={expected}"
        )


def scalar(cursor, query):
    cursor.execute(query)
    return cursor.fetchone()[0]


# ============================================
# 4. CONNECT AND VALIDATE
# ============================================

print("=" * 65)
print("ORDERFLOW - POSTGRESQL WAREHOUSE VALIDATION")
print("=" * 65)

with psycopg.connect(**DB_CONFIG) as conn:
    with conn.cursor() as cursor:

        cursor.execute(
            "SELECT current_database(), current_user"
        )
        database, user = cursor.fetchone()

        if database != "orderflow" or user != "orderflow_app":
            raise ValueError("Incorrect database connection")

        # ------------------------------------
        # A. ROW COUNTS
        # ------------------------------------

        print("\n1. TABLE ROW COUNTS")
        print("-" * 65)

        for table, expected in EXPECTED_COUNTS.items():
            # Names come from the fixed trusted
            # dictionary above, not user input.
            actual = scalar(
                cursor,
                f"SELECT COUNT(*) FROM analytics.{table}",
            )
            check(table, actual, expected)

        # ------------------------------------
        # B. FOREIGN-KEY RELATIONSHIPS
        # ------------------------------------

        print("\n2. FOREIGN-KEY RELATIONSHIPS")
        print("-" * 65)

        for child, child_key, parent, parent_key in RELATIONSHIPS:

            query = f"""
                SELECT COUNT(*)
                FROM analytics.{child} AS c
                WHERE c.{child_key} IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM analytics.{parent} AS p
                      WHERE p.{parent_key} = c.{child_key}
                  )
            """

            orphan_count = scalar(cursor, query)

            check(
                f"{child}.{child_key} -> {parent}",
                orphan_count,
                0,
            )

        # ------------------------------------
        # C. FINANCIAL VALIDATION
        # ------------------------------------

        print("\n3. FINANCIAL VALIDATION")
        print("-" * 65)

        financial_checks = [
            (
                "Item merchandise total",
                """
                SELECT SUM(price)
                FROM analytics.fct_order_items
                """,
                Decimal("13591643.70"),
            ),
            (
                "Item freight total",
                """
                SELECT SUM(freight_value)
                FROM analytics.fct_order_items
                """,
                Decimal("2251909.54"),
            ),
            (
                "Item listed total",
                """
                SELECT SUM(total_item_value)
                FROM analytics.fct_order_items
                """,
                Decimal("15843553.24"),
            ),
            (
                "Payment total",
                """
                SELECT SUM(payment_value)
                FROM analytics.fct_payments
                """,
                Decimal("16008872.12"),
            ),
        ]

        for name, query, expected in financial_checks:
            check(name, scalar(cursor, query), expected)

        # Compare item-level and order-level totals.
        # This checks that Gold order aggregation
        # preserved the financial amounts.

        aggregate_checks = [
            (
                "Merchandise aggregation",
                """
                SELECT (
                    (SELECT SUM(price)
                     FROM analytics.fct_order_items)
                    =
                    (SELECT SUM(merchandise_value)
                     FROM analytics.fct_orders)
                )
                """,
            ),
            (
                "Freight aggregation",
                """
                SELECT (
                    (SELECT SUM(freight_value)
                     FROM analytics.fct_order_items)
                    =
                    (SELECT SUM(freight_value)
                     FROM analytics.fct_orders)
                )
                """,
            ),
            (
                "Listed-value aggregation",
                """
                SELECT (
                    (SELECT SUM(total_item_value)
                     FROM analytics.fct_order_items)
                    =
                    (SELECT SUM(total_listed_value)
                     FROM analytics.fct_orders)
                )
                """,
            ),
            (
                "Payment aggregation",
                """
                SELECT (
                    (SELECT SUM(payment_value)
                     FROM analytics.fct_payments)
                    =
                    (SELECT SUM(total_payment_value)
                     FROM analytics.fct_orders)
                )
                """,
            ),
        ]

        for name, query in aggregate_checks:
            check(name, scalar(cursor, query), True)

        # ------------------------------------
        # D. ORDER PAYMENT RECONCILIATION
        # ------------------------------------

        print("\n4. ORDER PAYMENT RECONCILIATION")
        print("-" * 65)

        cursor.execute(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE is_payment_reconciled IS TRUE
                ),
                COUNT(*) FILTER (
                    WHERE is_payment_reconciled IS FALSE
                ),
                COUNT(*) FILTER (
                    WHERE is_payment_reconciled IS NULL
                )
            FROM analytics.fct_orders
            """
        )

        reconciled, mismatched, not_comparable = cursor.fetchone()

        check("Reconciled orders", reconciled, 98362)
        check("Mismatched orders", mismatched, 303)
        check("Not comparable", not_comparable, 776)

        # ------------------------------------
        # E. REVIEW DISTRIBUTION
        # ------------------------------------

        print("\n5. REVIEW DISTRIBUTION")
        print("-" * 65)

        cursor.execute(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE review_score >= 4
                ),
                COUNT(*) FILTER (
                    WHERE review_score = 3
                ),
                COUNT(*) FILTER (
                    WHERE review_score <= 2
                )
            FROM analytics.fct_reviews
            """
        )

        positive, neutral, negative = cursor.fetchone()

        check("Positive reviews", positive, 76470)
        check("Neutral reviews", neutral, 8179)
        check("Negative reviews", negative, 14575)


# ============================================
# 5. FINAL RESULTS
# ============================================

print("\n" + "=" * 65)
print("WAREHOUSE VALIDATION SUMMARY")
print("=" * 65)

print(f"Checks passed: {checks_passed}")
print(f"Checks failed: {len(failures)}")

if failures:
    print("\nFAILED CHECKS:")
    for name, actual, expected in failures:
        print(
            f"- {name}: "
            f"actual={actual}, expected={expected}"
        )

    raise SystemExit(1)

print("\nALL POSTGRESQL WAREHOUSE VALIDATIONS PASSED")
