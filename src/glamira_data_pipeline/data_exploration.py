import pandas as pd
from bson import json_util

from glamira_data_pipeline.config import SAMPLE_DATA_PATH


def load_sample() -> pd.DataFrame:
    with SAMPLE_DATA_PATH.open("r", encoding="utf-8") as file:
        documents = [json_util.loads(line) for line in file]

    return pd.DataFrame(documents)


def explore_data(df: pd.DataFrame) -> None:
    print("\n=== DATA SHAPE ===")
    print(f"Rows: {df.shape[0]:,}")
    print(f"Columns: {df.shape[1]}")

    print("\n=== COLUMN NAMES ===")
    print(df.columns.tolist())

    print("\n=== DATA TYPES ===")
    print(df.dtypes.to_string())

    print("\n=== SAMPLE RECORDS ===")
    fields = [
        field
        for field in ["collection", "time_stamp", "product_id"]
        if field in df.columns
    ]
    print(df[fields].head().to_string(index=False))

    print("\n=== EVENT DISTRIBUTION ===")
    print(df["collection"].value_counts(dropna=False))

    print("\n=== TIME RANGE ===")

    timestamps = pd.to_datetime(
        df["time_stamp"], unit="s", utc=True
    )

    print(f"Min: {timestamps.min()}")
    print(f"Max: {timestamps.max()}")
    print(f"Duration: {timestamps.max() - timestamps.min()}")

    print("\n=== UNIQUE IP ADDRESSES ===")
    for field in ["ip", "user_ip"]:
        if field in df.columns:
            print(f"{field}: {df[field].nunique():,}")

def analyze_nulls(df: pd.DataFrame) -> None:
    print("\n=== OVERALL NULL RATE (%) ===")

    null_rate = df.isna().mean() * 100

    print(
        null_rate.sort_values(
            ascending=False
        ).round(2).to_string()
    )

    print("\n=== FIELDS WITHOUT NULL ===")

    print(null_rate[null_rate == 0].index.tolist())

    print("\n=== NULL RATE BY EVENT TYPE (%) ===")

    fields = [
        "product_id",
        "order_id",
        "cart_products",
        "price",
        "currency",
        "ip",
    ]

    null_by_event = (
        df[fields]
        .isna()
        .groupby(df["collection"])
        .mean()
        .mul(100)
        .round(2)
    )

    print(null_by_event.to_string())

def main() -> None:
    df = load_sample()
    explore_data(df)
    analyze_nulls(df)


if __name__ == "__main__":
    main()