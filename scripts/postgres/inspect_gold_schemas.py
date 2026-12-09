
from pathlib import Path
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
GOLD_DIR = ROOT / "data" / "gold" / "olist"

DATASETS = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fct_order_items",
    "fct_payments",
    "fct_orders",
    "fct_reviews",
]

print("=" * 65)
print("ORDERFLOW - GOLD SCHEMA INSPECTION")
print("=" * 65)

for dataset in DATASETS:
    path = GOLD_DIR / dataset

    if not path.is_dir():
        print(f"\nMISSING DATASET: {dataset}")
        continue

    parquet = pq.ParquetDataset(path)
    schema = parquet.schema

    row_count = sum(
        fragment.count_rows()
        for fragment in parquet.fragments
    )

    print(f"\nDATASET: {dataset}")
    print(f"ROWS: {row_count:,}")
    print("-" * 65)

    for field in schema:
        print(
            f"{field.name:<38} "
            f"{str(field.type):<22} "
            f"nullable={field.nullable}"
        )

print("\nSCHEMA INSPECTION COMPLETED")
