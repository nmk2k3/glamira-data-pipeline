import csv
from urllib.parse import urlsplit

import requests

from glamira_data_pipeline.config import PRODUCT_URLS_CSV_PATH

import json
import re
from html import unescape

from bs4 import BeautifulSoup

from decimal import Decimal, InvalidOperation
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from glamira_data_pipeline.config import (
    PRODUCT_URLS_CSV_PATH,
    PRODUCTS_CSV_PATH,
    FAILED_PRODUCTS_CSV_PATH,
)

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

PRODUCT_FIELDS = (
    "product_id",
    "product_name",
    "category",
    "price",
    "currency",
    "description",
    "image_url",
    "source_url",
    "crawled_at",
)

FAILED_PRODUCT_FIELDS = (
    "product_id",
    "source_url",
    "reason",
)


def load_products() -> dict[str, set[str]]:
    products: dict[str, set[str]] = {}

    total_read = 0
    invalid_urls = 0
    excluded_urls = 0
    excluded_paths = 0
    excluded_domains = set()

    with PRODUCT_URLS_CSV_PATH.open(
        encoding="utf-8", newline=""
    ) as file:
        for row in csv.DictReader(file):
            total_read += 1

            product_id = row["product_id"]
            urls = products.setdefault(product_id, set())

            try:
                url = urlsplit(row["url"])

                if url.scheme not in ("http", "https") or not url.hostname:
                    invalid_urls += 1

                else:
                    domain = url.hostname.rstrip(".")

                    if not domain.startswith("www."):
                        domain = f"www.{domain}"

                    if domain not in ALLOWED_DOMAINS:
                        excluded_urls += 1
                        excluded_domains.add(domain)

                    elif not url.path.lower().endswith(".html"):
                        excluded_paths += 1

                    else:
                        normalized_url = f"https://{domain}{url.path}"
                        urls.add(normalized_url)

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
    print(f"Excluded paths: {excluded_paths:,}")

    return products


def fetch_product(url: str) -> requests.Response:
    try:
        response = requests.get(
            url,
            timeout=(5, 20),
            allow_redirects=False,
        )

        response.raise_for_status()

        if response.status_code != 200:
            raise ValueError(
                f"Unexpected HTTP status: {response.status_code}"
            )

        return response

    finally:
        time.sleep(random.uniform(1.5, 4.2))

def parse_product(html: str) -> dict:
    soup = BeautifulSoup(html, "html.parser")

    product = None

    for script in soup.select('script[type="application/ld+json"]'):
        try:
            data = json.loads(script.get_text())
        except json.JSONDecodeError:
            continue

        if not isinstance(data, dict):
            continue

        candidate = data.get("mainEntity", data)

        if (
            isinstance(candidate, dict)
            and candidate.get("@type") == "Product"
        ):
            product = candidate
            break

    if product is None:
        raise ValueError("Product JSON-LD not found")

    product_id = re.search(
        r"window\.product\.id\s*=\s*(\d+)", html
    )

    title = soup.select_one('meta[property="og:title"]')
    offers = product.get("offers") or {}
    images = product.get("image") or []

    if isinstance(images, str):
        images = [images]

    return {
        "product_id": product_id.group(1) if product_id else None,
        "product_name": title.get("content") if title else product.get("name"),
        "category": product.get("category"),
        "price": offers.get("price"),
        "currency": offers.get("priceCurrency"),
        "description": unescape(product.get("description") or ""),
        "image_url": images[0] if images else None,
    }

def validate_product(product: dict, expected_id: str) -> None:
    if product.get("product_id") != expected_id:
        raise ValueError("Product ID mismatch")

    for field in ("product_name", "category"):
        value = product.get(field)

        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Missing or invalid {field}")

    price = product.get("price")

    if price is not None:
        try:
            amount = Decimal(str(price))
        except InvalidOperation:
            raise ValueError("Invalid price") from None

        if not amount.is_finite() or amount < 0:
            raise ValueError("Invalid price")

        currency = product.get("currency")

        if not isinstance(currency, str) or not currency.strip():
            raise ValueError("Missing currency")

def crawl_product(product_id: str, url: str) -> dict:
    response = fetch_product(url)

    product = parse_product(response.text)

    validate_product(product, product_id)

    product["source_url"] = url
    product["crawled_at"] = datetime.now(timezone.utc).isoformat()

    return product

def append_csv(
    path: Path,
    fieldnames: tuple[str, ...],
    row: dict,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)

        if file.tell() == 0:
            writer.writeheader()

        writer.writerow(row)

def load_completed_ids(path: Path) -> set[str]:
    if not path.exists():
        return set()

    with path.open(encoding="utf-8", newline="") as file:
        return {
            row["product_id"]
            for row in csv.DictReader(file)
        }
        
def main() -> None:
    products = load_products()

    total_urls = sum(
        len(urls) for urls in products.values()
    )

    products_without_urls = sum(
        not urls for urls in products.values()
    )

    print(f"Unique product IDs: {len(products):,}")
    print(f"Unique normalized pairs: {total_urls:,}")
    print(f"Products without URLs: {products_without_urls:,}")

    print("\nSample URLs for product 99968:")

    for url in sorted(products.get("99968", set()))[:10]:
        print(url)


if __name__ == "__main__":
    main()