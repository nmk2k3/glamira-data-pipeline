import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

RAW_DATA_PATH = PROJECT_ROOT / os.environ["RAW_DATA_PATH"]
SAMPLE_DATA_PATH = PROJECT_ROOT / os.environ["SAMPLE_DATA_PATH"]
SAMPLE_SIZE = int(os.environ["SAMPLE_SIZE"])
BSON_FILENAME = os.environ["BSON_FILENAME"]