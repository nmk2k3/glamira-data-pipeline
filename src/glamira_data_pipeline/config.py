import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

RAW_DATA_PATH = PROJECT_ROOT / os.environ["RAW_DATA_PATH"]
SAMPLE_DATA_PATH = PROJECT_ROOT / os.environ["SAMPLE_DATA_PATH"]
SAMPLE_SIZE = int(os.environ["SAMPLE_SIZE"])
BSON_FILENAME = os.environ["BSON_FILENAME"]
MONGODB_HOST = os.getenv("MONGODB_HOST", "127.0.0.1")
MONGODB_PORT = int(os.getenv("MONGODB_PORT", "27017"))
MONGODB_DATABASE = os.getenv("MONGODB_DATABASE", "glamira")
MONGODB_USERNAME = os.getenv("MONGODB_USERNAME", "glamira_pipeline")
MONGODB_PASSWORD = os.getenv("MONGODB_PASSWORD")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10000"))
IP2LOCATION_DB_PATH = PROJECT_ROOT / os.getenv(
    "IP2LOCATION_DB_PATH",
    "data/reference/IP2LOCATION-LITE-DB5.IPV6.BIN",
)
IP_LOCATIONS_CSV_PATH = PROJECT_ROOT / os.getenv(
    "IP_LOCATIONS_CSV_PATH",
    "data/backup/ip_locations.csv",
)
PRODUCT_URLS_CSV_PATH = PROJECT_ROOT / os.getenv(
    "PRODUCT_URLS_CSV_PATH",
    "data/intermediate/product_urls.csv",
)
PRODUCTS_CSV_PATH = PROJECT_ROOT / os.getenv(
    "PRODUCTS_CSV_PATH",
    "data/backup/products.csv",
)

FAILED_PRODUCTS_CSV_PATH = PROJECT_ROOT / os.getenv(
    "FAILED_PRODUCTS_CSV_PATH",
    "data/backup/failed_products.csv",
)