from pymongo import MongoClient

from glamira_data_pipeline.config import (
    MONGODB_HOST,
    MONGODB_PORT,
    MONGODB_DATABASE,
    MONGODB_USERNAME,
    MONGODB_PASSWORD,
    BATCH_SIZE,
    RAW_DATA_PATH,
    BSON_FILENAME,
)

import tarfile
from itertools import islice
from pathlib import Path

from bson import decode_file_iter
from datetime import datetime, timezone
from pymongo.collection import Collection
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)

def connect_mongodb() -> MongoClient:
    if not MONGODB_PASSWORD:
        raise ValueError("MONGODB_PASSWORD is required")

    return MongoClient(
        host=MONGODB_HOST,
        port=MONGODB_PORT,
        username=MONGODB_USERNAME,
        password=MONGODB_PASSWORD,
        authSource=MONGODB_DATABASE,
        serverSelectionTimeoutMS=5000,
    )

def iter_batches():
    if BATCH_SIZE <= 0:
        raise ValueError("BATCH_SIZE must be positive")

    with tarfile.open(RAW_DATA_PATH, "r|gz") as archive:
        for member in archive:
            if not member.isfile():
                continue

            if Path(member.name).name != BSON_FILENAME:
                continue

            source = archive.extractfile(member)

            if source is None:
                raise RuntimeError(f"Cannot read {member.name}")

            with source:
                documents = decode_file_iter(source)

                while batch := list(islice(documents, BATCH_SIZE)):
                    yield batch

            return

    raise FileNotFoundError(f"{BSON_FILENAME} not found")

def add_metadata(batch: list[dict]) -> None:
    loaded_at = datetime.now(timezone.utc)

    for document in batch:
        document["_loaded_at"] = loaded_at
        document["_source_file"] = RAW_DATA_PATH.name

def insert_batch(collection: Collection, batch: list[dict]) -> int:
    result = collection.insert_many(batch, ordered=True)

    return len(result.inserted_ids)

def verify_row_count(
    collection: Collection,
    total_read: int,
    total_inserted: int,
) -> None:
    actual_count = collection.count_documents({})

    logger.info("Source count: %s", f"{total_read:,}")
    logger.info("Inserted count: %s", f"{total_inserted:,}")
    logger.info("MongoDB count: %s", f"{actual_count:,}")

    if total_read == 0 or not (
        total_read == total_inserted == actual_count
    ):
        raise RuntimeError("Row count validation failed")

    logger.info("Row count validation PASSED")

def create_indexes(collection: Collection) -> None:
    for field in ("collection", "product_id"):
        logger.info("Creating index on %s", field)

        index_name = collection.create_index(field)

        logger.info("Index created: %s", index_name)

def main() -> None:
    with connect_mongodb() as client:
        client.admin.command("ping")

        collection = client[MONGODB_DATABASE]["summary"]

        if collection.find_one({}, {"_id": 1}) is not None:
            raise RuntimeError("Target collection is not empty")

        total_read = 0
        total_inserted = 0

        logger.info("Starting data loading")

        for batch in iter_batches():
            total_read += len(batch)

            add_metadata(batch)

            inserted = insert_batch(collection, batch)
            total_inserted += inserted

            if total_inserted % 100_000 < inserted:
                logger.info(
                    "Inserted %s documents",
                    f"{total_inserted:,}",
                )

        verify_row_count(
            collection,
            total_read,
            total_inserted,
        )

        create_indexes(collection)

        logger.info("Full data loading completed")


if __name__ == "__main__":
    main()