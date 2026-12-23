from glamira_data_pipeline.config import MONGODB_DATABASE
from glamira_data_pipeline.load_data_to_mongodb import connect_mongodb
from collections.abc import Iterator

from pymongo.collection import Collection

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

    for product_id, url in iter_products(collection):
        products.add((product_id, url))

    return products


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


if __name__ == "__main__":
    main()