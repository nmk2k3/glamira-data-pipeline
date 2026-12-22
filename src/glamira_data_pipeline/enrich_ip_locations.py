from glamira_data_pipeline.config import MONGODB_DATABASE
from glamira_data_pipeline.load_data_to_mongodb import connect_mongodb
from collections.abc import Iterator

from pymongo.collection import Collection

def iter_unique_ips(collection: Collection) -> Iterator[str]:
    pipeline = [
        {"$match": {"ip": {"$type": "string", "$ne": ""}}},
        {"$group": {"_id": "$ip"}},
    ]

    with collection.aggregate(
        pipeline,
        allowDiskUse=True,
    ) as cursor:
        for document in cursor:
            yield document["_id"]

def main() -> None:
    with connect_mongodb() as client:
        client.admin.command("ping")

        collection = client[MONGODB_DATABASE]["summary"]

        total_ips = 0

        print("Extracting unique IPs...")

        for ip in iter_unique_ips(collection):
            total_ips += 1

        print(f"Total unique IPs: {total_ips:,}")


if __name__ == "__main__":
    main()