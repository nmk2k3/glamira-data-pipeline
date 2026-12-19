import pandas as pd
import re
from decimal import Decimal

from glamira_data_pipeline.data_exploration import load_sample


def check_nulls(df: pd.DataFrame) -> None:
    null_rate = df.isna().mean() * 100

    print("\n=== NULL RATE (%) ===")
    print(null_rate.round(2).to_string())

    print("\n=== HIGH NULL RATE (>50%) ===")
    print(null_rate[null_rate > 50].round(2).to_string())

def check_duplicates(df: pd.DataFrame) -> None:
    print("\n=== DUPLICATE DETECTION ===")

    duplicate_ids = df.duplicated(
        subset=["_id"]
    ).sum()

    duplicate_ip_timestamp = df.duplicated(
        subset=["ip", "time_stamp"]
    ).sum()

    print(f"Duplicate document IDs: {duplicate_ids:,}")
    print(f"Duplicate ID rate: {duplicate_ids / len(df) * 100:.2f}%")

    print(f"Duplicate IP-timestamp pairs: {duplicate_ip_timestamp:,}")
    print(f"Duplicate pair rate: {duplicate_ip_timestamp / len(df) * 100:.2f}%")

def check_date_range(df: pd.DataFrame) -> None:
    print("\n=== DATE RANGE VALIDATION ===")

    timestamps = pd.to_datetime(
        df["time_stamp"],
        unit="s",
        utc=True,
    )

    now = pd.Timestamp.now(tz="UTC")
    future_dates = timestamps > now

    print(f"Min timestamp: {timestamps.min()}")
    print(f"Max timestamp: {timestamps.max()}")
    print(f"Future dates: {future_dates.sum():,}")

def parse_price(value: str) -> Decimal | None:
    if not isinstance(value, str):
        return None

    value = value.strip()

    # Format: 1,924.00 or 880.00
    if re.fullmatch(r"-?(\d+|\d{1,3}(,\d{3})+)\.\d{2}", value):
        return Decimal(value.replace(",", ""))

    # Format: 1.836,00 or 343,00
    if re.fullmatch(r"-?(\d+|\d{1,3}(\.\d{3})+),\d{2}", value):
        return Decimal(value.replace(".", "").replace(",", "."))

    return None

def check_revenue(df: pd.DataFrame) -> None:
    print("\n=== REVENUE SANITY CHECK ===")

    checkout = df[df["collection"] == "checkout_success"]

    orders = []
    skipped_orders = 0

    for cart in checkout["cart_products"]:
        if not isinstance(cart, list) or not cart:
            skipped_orders += 1
            continue

        prices = [parse_price(item.get("price")) for item in cart]

        currencies = {
            item.get("currency") for item in cart
        }

        if (
            None in prices
            or len(currencies) != 1
            or None in currencies
            or "" in currencies
            or any(item.get("amount") != 1 for item in cart)
        ):
            skipped_orders += 1
            continue

        orders.append({
            "order_amount": sum(prices),
            "currency": currencies.pop(),
        })

    revenue = pd.DataFrame(
        orders, columns=["order_amount", "currency"]
    )

    print(f"Checkout events: {len(checkout)}")
    print(f"Calculated orders: {len(revenue)}")
    print(f"Skipped orders: {skipped_orders}")

    print(f"Negative orders: {(revenue['order_amount'] < 0).sum()}")

    print("\n=== ORDER AMOUNT BY CURRENCY ===")

    print(
        revenue.groupby("currency")["order_amount"]
        .agg(["count", "min", "max"])
        .to_string()
    )

def check_currencies(df: pd.DataFrame) -> None:
    print("\n=== CURRENCY LIST ===")

    currencies = set(df["currency"].dropna().unique())

    for cart in df["cart_products"]:
        if isinstance(cart, list):
            for item in cart:
                currency = item.get("currency")

                if isinstance(currency, str):
                    currencies.add(currency)

    print(f"Distinct currency values: {len(currencies)}")

    for currency in sorted(currencies):
        print(repr(currency))

def check_ip_addresses(df: pd.DataFrame) -> None:
    print("\n=== IP ADDRESS CHECK ===")

    non_null_rate = df["ip"].notna().mean() * 100

    print(f"Non-NULL IP rate: {non_null_rate:.2f}%")

    print("\nSample IP addresses:")
    print(
        df["ip"]
        .dropna()
        .sample(n=10, random_state=42)
        .to_string(index=False)
    )

def main() -> None:
    df = load_sample()
    check_nulls(df)
    check_duplicates(df)
    check_date_range(df)
    check_revenue(df)
    check_currencies(df)
    check_ip_addresses(df)

if __name__ == "__main__":
    main()