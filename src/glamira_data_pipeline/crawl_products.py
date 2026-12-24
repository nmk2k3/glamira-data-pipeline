import csv
from urllib.parse import urlsplit

import requests

from glamira_data_pipeline.config import PRODUCT_URLS_CSV_PATH


GLAMIRA_SUFFIXES = """
ae africa al at az be bg ca ch cl cn
co.cr co.id co.nz co.th co.uk co.za
com com.ar com.au com.bo com.br com.co
com.do com.ec com.gt com.kw com.mt com.mx
com.my com.pa com.pe com.ph com.pr com.py
com.sv com.tr com.tw com.ua com.uy
cz de dk ee es fi fr hk hn hr hu ie in
is it jp kr lt lv md nl no pl pt ro rs
se sg si sk store vn
""".split()

ALLOWED_DOMAINS = {
    f"www.glamira.{suffix}"
    for suffix in GLAMIRA_SUFFIXES
}


def load_products() -> dict[str, set[str]]:
    products: dict[str, set[str]] = {}

    total_read = 0
    invalid_urls = 0
    excluded_urls = 0
    excluded_domains = set()

    with PRODUCT_URLS_CSV_PATH.open(
        encoding="utf-8", newline=""
    ) as file:
        for row in csv.DictReader(file):
            total_read += 1

            product_id = row["product_id"]
            domains = products.setdefault(product_id, set())

            try:
                url = urlsplit(row["url"])

                if url.scheme not in ("http", "https") or not url.hostname:
                    invalid_urls += 1
                    continue

                domain = url.hostname.rstrip(".")

                if not domain.startswith("www."):
                    domain = f"www.{domain}"

                if domain not in ALLOWED_DOMAINS:
                    excluded_urls += 1
                    excluded_domains.add(domain)
                    continue

                domains.add(domain)

            except ValueError:
                invalid_urls += 1

            if total_read % 1_000_000 == 0:
                print(
                    f"Processed: {total_read:,} | "
                    f"Unique products: {len(products):,}"
                )

    print(f"Total read: {total_read:,}")
    print(f"Invalid URLs: {invalid_urls:,}")
    print(f"Excluded URLs: {excluded_urls:,}")
    print(f"Excluded domains: {len(excluded_domains):,}")

    return products


def build_product_url(product_id: str, domain: str) -> str:
    if domain not in ALLOWED_DOMAINS:
        raise ValueError(f"Unsupported domain: {domain}")

    if not product_id.isascii() or not product_id.isdigit():
        raise ValueError(f"Invalid product ID: {product_id}")

    return f"https://{domain}/catalog/product/view/id/{product_id}"


def fetch_product(url: str) -> requests.Response:
    response = requests.get(
        url,
        timeout=(5, 20),
        allow_redirects=False,
    )

    return response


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