from pymongo import MongoClient

from glamira_data_pipeline.config import (
    MONGODB_HOST,
    MONGODB_PORT,
    MONGODB_DATABASE,
    MONGODB_USERNAME,
    MONGODB_PASSWORD,
)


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


def main() -> None:
    with connect_mongodb() as client:
        client.admin.command("ping")

        db = client[MONGODB_DATABASE]

        print("MongoDB connection successful")
        print(f"Database: {db.name}")
        print(f"Collections: {db.list_collection_names()}")


if __name__ == "__main__":
    main()