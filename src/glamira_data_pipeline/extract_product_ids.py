import csv
from collections.abc import Iterator

from pymongo.collection import Collection

from glamira_data_pipeline.config import (
    MONGODB_DATABASE,
    PRODUCT_URLS_CSV_PATH,
)
from glamira_data_pipeline.load_data_to_mongodb import connect_mongodb

PRODUCT_EVENTS = [
    "view_product_detail",
    "select_product_option",
    "select_product_option_quality",
    "add_to_cart_action",
    "product_detail_recommendation_visible",
    "product_detail_recommendation_noticed",
    "back_to_product_action",
    "view_all_recommend",
]

SPECIAL_EVENT = "product_view_all_recommend_clicked"

def iter_products(collection: Collection) -> Iterator[tuple]:
    # Extract from standard events
    with collection.find(
        {"collection": {"$in": PRODUCT_EVENTS}},
        {
            "_id": 0,
            "product_id": 1,
            "current_url": 1,
        },
    ) as cursor:
        for document in cursor:
            product_id = document.get("product_id")
            url = document.get("current_url")

            if product_id is not None and url:
                yield product_id, url

    # Extract from special event
    with collection.find(
        {"collection": SPECIAL_EVENT},
        {
            "_id": 0,
            "viewing_product_id": 1,
            "referrer_url": 1,
        },
    ) as cursor:
        for document in cursor:
            product_id = document.get("viewing_product_id")
            url = document.get("referrer_url")

            if product_id is not None and url:
                yield product_id, url

def extract_products(collection: Collection) -> set[tuple]:
    products = set()
    total_processed = 0

    for product_id, url in iter_products(collection):
        products.add((product_id, url))
        total_processed += 1

        if total_processed % 100_000 == 0:
            print(
                f"Processed: {total_processed:,} | "
                f"Unique pairs: {len(products):,}"
            )

    print(f"Total processed: {total_processed:,}")

    return products

def export_csv(products: set[tuple]) -> None:
    PRODUCT_URLS_CSV_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with PRODUCT_URLS_CSV_PATH.open(
        "w", encoding="utf-8", newline=""
    ) as file:
        writer = csv.writer(file)
        writer.writerow(["product_id", "url"])
        writer.writerows(products)

    print(f"CSV exported: {PRODUCT_URLS_CSV_PATH}")

def main() -> None:
    with connect_mongodb() as client:
        client.admin.command("ping")

        collection = client[MONGODB_DATABASE]["summary"]

        print("Extracting product IDs and URLs...")

        products = extract_products(collection)

        unique_product_ids = {
            product_id for product_id, _ in products
        }

        print(f"Unique product-URL pairs: {len(products):,}")
        print(f"Unique product IDs: {len(unique_product_ids):,}")

        export_csv(products)


if __name__ == "__main__":
    main()