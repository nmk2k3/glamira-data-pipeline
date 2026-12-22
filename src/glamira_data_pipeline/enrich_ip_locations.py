from glamira_data_pipeline.config import MONGODB_DATABASE
from glamira_data_pipeline.load_data_to_mongodb import connect_mongodb


def main() -> None:
    with connect_mongodb() as client:
        client.admin.command("ping")

        db = client[MONGODB_DATABASE]

        print("MongoDB connection successful")
        print(f"Database: {db.name}")
        print(f"Collections: {db.list_collection_names()}")


if __name__ == "__main__":
    main()