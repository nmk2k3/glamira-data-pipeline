import tarfile
from itertools import islice

from bson import decode_file_iter, json_util

from glamira_data_pipeline.config import (
    BSON_FILENAME,
    RAW_DATA_PATH,
    SAMPLE_DATA_PATH,
    SAMPLE_SIZE,
)


def extract_sample():
    SAMPLE_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)

    with tarfile.open(RAW_DATA_PATH, "r|gz") as archive:
        for member in archive:
            if not member.isfile():
                continue

            if not member.name.endswith(f"/{BSON_FILENAME}") and member.name != BSON_FILENAME:
                continue

            source = archive.extractfile(member)

            if source is None:
                raise RuntimeError(f"Cannot read {member.name}")

            with source, SAMPLE_DATA_PATH.open("w", encoding="utf-8") as output:
                documents = decode_file_iter(source)

                count = 0

                for document in islice(documents, SAMPLE_SIZE):
                    output.write(json_util.dumps(document) + "\n")
                    count += 1

            print(f"Extracted {count:,} documents")
            print(f"Output: {SAMPLE_DATA_PATH}")

            return

    raise FileNotFoundError(f"{BSON_FILENAME} not found")


if __name__ == "__main__":
    extract_sample()