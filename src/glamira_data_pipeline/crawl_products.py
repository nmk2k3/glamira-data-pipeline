import csv
from urllib.parse import urlsplit

from glamira_data_pipeline.config import PRODUCT_URLS_CSV_PATH

def load_products() -> dict[str, set[str]]:
    products: dict[str, set[str]] = {}

    total_read = 0
    invalid_urls = 0

    with PRODUCT_URLS_CSV_PATH.open(
        encoding="utf-8", newline=""
    ) as file:
        for row in csv.DictReader(file):
            total_read += 1

            product_id = row["product_id"]
            domains = products.setdefault(product_id, set())

            try:
                url = urlsplit(row["url"])

                if url.scheme in ("http", "https") and url.hostname:
                    domains.add(url.hostname)
                else:
                    invalid_urls += 1

            except ValueError:
                invalid_urls += 1

            if total_read % 1_000_000 == 0:
                print(
                    f"Processed: {total_read:,} | "
                    f"Unique products: {len(products):,}"
                )

    print(f"Total read: {total_read:,}")
    print(f"Invalid URLs: {invalid_urls:,}")

    return products

def main() -> None:
    products = load_products()

    all_domains = {
        domain
        for domains in products.values()
        for domain in domains
    }

    print(f"Unique product IDs: {len(products):,}")
    print(f"Unique domains: {len(all_domains):,}")

    print(
        "Products without domains:",
        sum(not domains for domains in products.values()),
    )

    print("\nDomains:")
    for domain in sorted(all_domains):
        print(domain)


if __name__ == "__main__":
    main()