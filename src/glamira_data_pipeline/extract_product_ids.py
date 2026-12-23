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
    queries = [
        (
            {"collection": {"$in": PRODUCT_EVENTS}},
            "product_id",
            "current_url",
        ),
        (
            {"collection": SPECIAL_EVENT},
            "viewing_product_id",
            "referrer_url",
        ),
    ]

    total_read = 0
    missing_id = 0
    missing_url = 0
    missing_both = 0

    for query, id_field, url_field in queries:
        projection = {
            "_id": 0,
            id_field: 1,
            url_field: 1,
        }

        with collection.find(query, projection) as cursor:
            for document in cursor:
                total_read += 1

                product_id = document.get(id_field)
                url = document.get(url_field)

                if product_id is None and not url:
                    missing_both += 1
                    continue

                if product_id is None:
                    missing_id += 1
                    continue

                if not url:
                    missing_url += 1
                    continue

                yield product_id, url

    total_skipped = missing_id + missing_url + missing_both

    print(f"Total read: {total_read:,}")
    print(f"Skipped - Missing product ID: {missing_id:,}")
    print(f"Skipped - Missing URL: {missing_url:,}")
    print(f"Skipped - Missing both: {missing_both:,}")
    print(f"Total skipped: {total_skipped:,}")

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