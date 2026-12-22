from glamira_data_pipeline.config import MONGODB_DATABASE
from glamira_data_pipeline.load_data_to_mongodb import connect_mongodb
from collections.abc import Iterator

from pymongo.collection import Collection
from ipaddress import ip_address

import IP2Location

from glamira_data_pipeline.config import IP2LOCATION_DB_PATH
from glamira_data_pipeline.config import BATCH_SIZE
import csv

from glamira_data_pipeline.config import IP_LOCATIONS_CSV_PATH

FAILED_IPS_CSV_PATH = IP_LOCATIONS_CSV_PATH.with_name(
    "failed_ips.csv"
)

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

def lookup_ip(
    database: IP2Location.IP2Location,
    ip: str,
) -> dict | None:
    try:
        ip_address(ip)
    except ValueError:
        return None

    result = database.get_all(ip)

    if result.country_long in ("", "-", None):
        return None

    return {
        "ip": ip,
        "country_name": result.country_long,
        "city_name": (
            None if result.city in ("", "-") else result.city
        ),
        "latitude": result.latitude,
        "longitude": result.longitude,
    }

def store_ip_locations(
    source: Collection,
    target: Collection,
    database: IP2Location.IP2Location,
) -> None:
    if target.find_one({}, {"_id": 1}) is not None:
        raise RuntimeError("Target collection is not empty")

    batch = []
    total_processed = 0
    total_inserted = 0
    total_failed = 0

    FAILED_IPS_CSV_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with FAILED_IPS_CSV_PATH.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.writer(file)
        writer.writerow(["ip", "reason"])

        for ip in iter_unique_ips(source):
            total_processed += 1

            location = lookup_ip(database, ip)

            if location is None:
                total_failed += 1
                writer.writerow([ip, get_failure_reason(ip)])
                continue

            batch.append(location)

            if len(batch) >= BATCH_SIZE:
                result = target.insert_many(batch)
                total_inserted += len(result.inserted_ids)
                batch.clear()

                print(f"Inserted: {total_inserted:,}")

        if batch:
            result = target.insert_many(batch)
            total_inserted += len(result.inserted_ids)

    print(f"Total processed: {total_processed:,}")
    print(f"Total inserted: {total_inserted:,}")
    print(f"Total failed: {total_failed:,}")
    print(f"Failed IPs exported: {FAILED_IPS_CSV_PATH}")

def export_csv(collection: Collection) -> None:
    fields = [
        "ip",
        "country_name",
        "city_name",
        "latitude",
        "longitude",
    ]

    IP_LOCATIONS_CSV_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with IP_LOCATIONS_CSV_PATH.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()

        with collection.find({}, {"_id": 0}) as cursor:
            writer.writerows(cursor)

    print(f"CSV exported: {IP_LOCATIONS_CSV_PATH}")

def create_index(collection: Collection) -> None:
    index_name = collection.create_index("ip")

    print(f"Index created: {index_name}")

def validate_coverage(collection: Collection) -> None:
    total_events = collection.count_documents({}, hint="_id_")

    if total_events == 0:
        raise RuntimeError("Source collection is empty")

    pipeline = [
        {"$match": {"ip": {"$type": "string", "$ne": ""}}},
        {
            "$group": {
                "_id": "$ip",
                "event_count": {"$sum": 1},
            }
        },
        {
            "$lookup": {
                "from": "ip_locations",
                "localField": "_id",
                "foreignField": "ip",
                "as": "location",
            }
        },
        {"$match": {"location.0": {"$exists": True}}},
        {
            "$group": {
                "_id": None,
                "covered_events": {"$sum": "$event_count"},
            }
        },
    ]

    with collection.aggregate(
        pipeline, allowDiskUse=True
    ) as cursor:
        result = next(cursor, {"covered_events": 0})

    covered_events = result["covered_events"]
    coverage = covered_events / total_events * 100

    print(f"Total events: {total_events:,}")
    print(f"Covered events: {covered_events:,}")
    print(f"Uncovered events: {total_events - covered_events:,}")
    print(f"Coverage: {coverage:.2f}%")

    if coverage < 80:
        raise RuntimeError("Coverage validation FAILED")

    print("Coverage validation PASSED")

def get_failure_reason(ip: str) -> str:
    try:
        ip_address(ip)
    except ValueError:
        return "INVALID_IP"

    return "LOCATION_NOT_FOUND"

def main() -> None:
    with connect_mongodb() as client:
        client.admin.command("ping")

        db = client[MONGODB_DATABASE]

        database = IP2Location.IP2Location(
            str(IP2LOCATION_DB_PATH)
        )

        store_ip_locations(
            source=db["summary"],
            target=db["ip_locations"],
            database=database,
        )

        export_csv(db["ip_locations"])

        create_index(db["ip_locations"])

        validate_coverage(db["summary"])


if __name__ == "__main__":
    main()