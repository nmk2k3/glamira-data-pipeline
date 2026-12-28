"""Local, resumable product crawler. Run one process at a time on WSL/Linux."""

import argparse
import csv
import fcntl
import json
import logging
import os
import re
import signal
import threading
import time

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from email.utils import parsedate_to_datetime
from html import unescape
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

from glamira_data_pipeline.config import (
    FAILED_PRODUCTS_CSV_PATH,
    PRODUCT_URLS_CSV_PATH,
    PRODUCTS_CSV_PATH,
    PROJECT_ROOT,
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

DEFAULT_DOMAIN = "www.glamira.lt"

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

LOG_PATH = PROJECT_ROOT / "data/logs/crawl_products.log"

STATUS_PATH = PRODUCTS_CSV_PATH.with_name("crawl_status.csv")
HOLD_PATH = PRODUCTS_CSV_PATH.with_name("crawl_access_hold.json")
LOCK_PATH = PRODUCTS_CSV_PATH.with_suffix(".lock")

MAX_RETRIES = 3

BATCH_SIZE = 500
BATCH_PAUSE = 3

MIN_INTERVAL = 3.0
TIMEOUT = (5, 20)

LOGGER = logging.getLogger(__name__)

ID_FALLBACK_DOMAINS: set[str] = set()


class CrawlStopped(Exception):
    pass


class AccessRestricted(CrawlStopped):
    """A request was explicitly denied by the remote service."""


class RobotsDenied(ValueError):
    pass


def setup_logging() -> None:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)

    LOGGER.setLevel(logging.INFO)
    LOGGER.propagate = False

    for handler in list(LOGGER.handlers):
        handler.close()
        LOGGER.removeHandler(handler)

    formatter = logging.Formatter(
        "%(asctime)sZ | %(levelname)s | %(message)s"
    )

    formatter.converter = time.gmtime

    handlers = (
        logging.StreamHandler(),
        logging.FileHandler(LOG_PATH, encoding="utf-8"),
    )

    for handler in handlers:
        handler.setFormatter(formatter)
        LOGGER.addHandler(handler)


def load_products() -> dict[str, set[str]]:
    products: dict[str, set[str]] = {}

    total_read = 0
    invalid_urls = 0
    excluded_urls = 0
    excluded_paths = 0
    excluded_domains = set()

    with PRODUCT_URLS_CSV_PATH.open(
        encoding="utf-8",
        newline="",
    ) as file:

        for row in csv.DictReader(file):
            total_read += 1

            product_id = row["product_id"]
            urls = products.setdefault(product_id, set())

            try:
                url = urlsplit(row["url"])

                if (
                    url.scheme not in ("http", "https")
                    or not url.hostname
                ):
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
                        urls.add(f"https://{domain}{url.path}")

            except ValueError:
                invalid_urls += 1

            if total_read % 1_000_000 == 0:
                LOGGER.info(
                    "Processed: %s | Unique products: %s",
                    f"{total_read:,}",
                    f"{len(products):,}",
                )

    LOGGER.info(
        "Total read: %s | Invalid: %s | "
        "Excluded URLs: %s | Excluded domains: %s | "
        "Excluded paths: %s",
        f"{total_read:,}",
        invalid_urls,
        excluded_urls,
        len(excluded_domains),
        excluded_paths,
    )

    return products


def select_urls(
    product_id: str,
    urls: set[str],
    domains: tuple[str, ...],
) -> list[str]:

    groups = {domain: [] for domain in domains}

    for url in sorted(
        urls,
        key=lambda u: (urlsplit(u).path.count("/"), u),
    ):
        host = urlsplit(url).hostname

        if host in groups:
            groups[host].append(url)

    candidates = []

    max_urls = max(
        (len(group) for group in groups.values()),
        default=0,
    )

    for index in range(max_urls):
        for domain in domains:
            if index < len(groups[domain]):
                candidates.append(groups[domain][index])

    if re.fullmatch(r"[0-9]+", product_id):
        for domain in domains:
            if domain in ID_FALLBACK_DOMAINS:
                candidates.append(
                    f"https://{domain}"
                    f"/catalog/product/view/id/{product_id}"
                )

    return list(dict.fromkeys(candidates))


def parse_product(html: str) -> dict:
    soup = BeautifulSoup(html, "html.parser")

    product = None

    for script in soup.select(
        'script[type="application/ld+json"]'
    ):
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
        r"window\.product\.id\s*=\s*(\d+)",
        html,
    )

    title = soup.select_one('meta[property="og:title"]')

    offers = product.get("offers") or {}

    if not isinstance(offers, dict):
        raise ValueError("Unsupported offers structure")

    images = product.get("image") or []

    if isinstance(images, str):
        images = [images]

    if not isinstance(images, list):
        images = []

    description = product.get("description")

    return {
        "product_id": (
            product_id.group(1) if product_id else None
        ),
        "product_name": (
            title.get("content") if title else None
        ) or product.get("name"),
        "category": product.get("category"),
        "price": offers.get("price"),
        "currency": offers.get("priceCurrency"),
        "description": (
            unescape(description)
            if isinstance(description, str)
            else ""
        ),
        "image_url": (
            images[0]
            if images and isinstance(images[0], str)
            else None
        ),
    }


def validate_product(
    product: dict,
    expected_id: str,
) -> None:

    if product.get("product_id") != expected_id:
        raise ValueError("Product ID mismatch")

    name = product.get("product_name")

    if not isinstance(name, str) or not name.strip():
        raise ValueError("Missing or invalid product_name")

    category = product.get("category")

    if not isinstance(category, str) or not category.strip():
        product["category"] = None

    price = product.get("price")

    if price is not None and price != "":
        try:
            amount = Decimal(str(price))

        except InvalidOperation:
            raise ValueError("Invalid price") from None

        if not amount.is_finite() or amount < 0:
            raise ValueError("Invalid price")

        currency = product.get("currency")

        if (
            not isinstance(currency, str)
            or not currency.strip()
        ):
            raise ValueError("Missing currency")


def read_csv(
    path: Path,
    fields: tuple[str, ...],
) -> list[dict]:

    if not path.exists() or path.stat().st_size == 0:
        return []

    with path.open("rb") as file:
        file.seek(-1, os.SEEK_END)

        if file.read(1) != b"\n":
            raise ValueError(
                f"Possible incomplete CSV record: {path}; "
                "inspect before resuming"
            )

    with path.open(
        encoding="utf-8",
        newline="",
    ) as file:

        reader = csv.DictReader(file, strict=True)

        if reader.fieldnames != list(fields):
            raise ValueError(f"Unexpected CSV header: {path}")

        rows = []

        for row in reader:
            if None in row or any(
                value is None for value in row.values()
            ):
                raise ValueError(
                    f"Invalid CSV row at line "
                    f"{reader.line_num}: {path}"
                )

            rows.append(row)

    return rows


def load_completed_ids(path: Path) -> set[str]:
    ids = set()

    for row in read_csv(path, PRODUCT_FIELDS):
        product_id = row["product_id"]

        if not product_id or product_id in ids:
            raise ValueError(
                f"Empty or duplicate product_id "
                f"in checkpoint: {product_id!r}"
            )

        validate_product(row, product_id)

        if not row["source_url"] or not row["crawled_at"]:
            raise ValueError(
                f"Missing checkpoint metadata: {product_id}"
            )

        datetime.fromisoformat(row["crawled_at"])

        ids.add(product_id)

    return ids


def append_csv(
    path: Path,
    fieldnames: tuple[str, ...],
    row: dict,
) -> None:

    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open(
        "a",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
        )

        if file.tell() == 0:
            writer.writeheader()

        writer.writerow(row)

        file.flush()
        os.fsync(file.fileno())


def write_status(
    products,
    completed,
    failures,
    candidates,
) -> Counter:

    temp = STATUS_PATH.with_suffix(".tmp")
    counts = Counter()

    with temp.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=(
                "product_id",
                "status",
                "reason",
            ),
        )

        writer.writeheader()

        for pid in sorted(products):
            if pid in completed:
                status, reason = "completed", ""

            elif pid in failures:
                status, reason = "failed", failures[pid]

            elif candidates[pid]:
                status, reason = "pending", "Not completed"

            elif not products[pid]:
                status, reason = "no_url", "No eligible URL"

            else:
                status = "out_of_scope"
                reason = "No URL in selected storefronts"

            counts[status] += 1

            writer.writerow({
                "product_id": pid,
                "status": status,
                "reason": reason,
            })

        file.flush()
        os.fsync(file.fileno())

    temp.replace(STATUS_PATH)

    return counts


def retry_after_seconds(
    value: str | None,
) -> float | None:

    if not value:
        return None

    try:
        return max(0.0, float(int(value)))

    except ValueError:
        try:
            date = parsedate_to_datetime(value)

            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)

            return max(
                0.0,
                (
                    date - datetime.now(timezone.utc)
                ).total_seconds(),
            )

        except (
            ValueError,
            TypeError,
            OverflowError,
        ):
            return None


class RobotsRules:

    def __init__(
        self,
        text: str,
        user_agent: str,
    ):
        self.rules = []
        self.interval = MIN_INTERVAL

        agents = []
        seen_directive = False

        for raw in text.splitlines():
            line = raw.split("#", 1)[0].strip()

            if ":" not in line:
                continue

            key, value = (
                part.strip()
                for part in line.split(":", 1)
            )

            key = key.lower()

            if key == "user-agent":
                if seen_directive:
                    agents = []
                    seen_directive = False

                agents.append(value.lower())
                continue

            if key not in (
                "allow",
                "disallow",
                "crawl-delay",
                "request-rate",
            ):
                continue

            seen_directive = True

            if not any(
                agent == "*"
                or (
                    agent
                    and agent in user_agent.lower()
                )
                for agent in agents
            ):
                continue

            if key in ("allow", "disallow") and value:
                pattern = value.rstrip("$").replace("'", "%27")

                expression = (
                    "^"
                    + re.escape(pattern).replace(r"\*", ".*")
                )

                if value.endswith("$"):
                    expression += "$"

                self.rules.append((
                    len(pattern.replace("*", "")),
                    key == "allow",
                    re.compile(expression),
                ))

            elif key in ("crawl-delay", "request-rate"):
                try:
                    if key == "crawl-delay":
                        interval = float(value)

                    else:
                        count, seconds = value.split("/", 1)

                        interval = float(seconds) / float(count)

                    if 0 < interval < float("inf"):
                        self.interval = max(
                            self.interval,
                            interval,
                        )

                except (ValueError, ZeroDivisionError):
                    pass

    def allows(self, url: str) -> bool:
        parts = urlsplit(url)

        path = parts.path or "/"

        if parts.query:
            path += "?" + parts.query

        path = path.replace("'", "%27")

        if "%" in path.replace("%27", "") or any(
            part in (".", "..")
            for part in parts.path.split("/")
        ):
            return False

        matches = [
            (length, allow)
            for length, allow, regex in self.rules
            if regex.search(path)
        ]

        return max(matches, default=(0, True))[1]


class Crawler:

    def __init__(self):
        self.stop = threading.Event()

        self.rate_lock = threading.Lock()
        self.robots_lock = threading.Lock()
        self.hold_lock = threading.Lock()

        self.failed_urls = {}
        self.failed_urls_lock = threading.Lock()

        self.next_request = 0.0
        self.interval = MIN_INTERVAL

        self.local = threading.local()

        self.sessions = []
        self.robots = {}

        self.stop_reason = ""

    def session(self):
        if not hasattr(self.local, "session"):
            self.local.session = requests.Session()

            with self.rate_lock:
                self.sessions.append(self.local.session)

        return self.local.session

    def close(self):
        for session in self.sessions:
            session.close()

    def wait(self, seconds):
        if self.stop.wait(max(0.0, seconds)):
            raise CrawlStopped(
                self.stop_reason or "Stopped"
            )

    def acquire_rate_slot(self):
        while True:
            with self.rate_lock:
                if self.stop.is_set():
                    raise CrawlStopped(
                        self.stop_reason or "Stopped"
                    )

                delay = self.next_request - time.monotonic()

                if delay <= 0:
                    self.next_request = (
                        time.monotonic() + self.interval
                    )

                    return

            self.wait(delay)

    def pause_requests(self, seconds):
        with self.rate_lock:
            self.next_request = max(
                self.next_request,
                time.monotonic() + seconds,
            )

    def restrict(self, response, reason=None):
        status = response.status_code

        seconds = retry_after_seconds(
            response.headers.get("Retry-After")
        )

        if status == 429:
            seconds = max(
                60,
                seconds if seconds is not None else 3600,
            )

        until = (
            time.time() + seconds
            if seconds is not None
            and status not in (401, 403)
            else None
        )

        if reason is None:
            reason = (
                f"HTTP {status}; Retry-After="
                f"{response.headers.get('Retry-After', 'not supplied')}"
            )

        else:
            until = None

        self.stop_reason = reason
        self.stop.set()

        with self.hold_lock:
            existing = (
                json.loads(
                    HOLD_PATH.read_text(encoding="utf-8")
                )
                if HOLD_PATH.exists()
                else None
            )

            if existing and (
                existing["until"] is None
                or (
                    until is not None
                    and existing["until"] > until
                )
            ):
                return

            temp = HOLD_PATH.with_suffix(".tmp")

            temp.write_text(
                json.dumps(
                    {
                        "reason": reason,
                        "until": until,
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )

            temp.replace(HOLD_PATH)

        LOGGER.warning(
            "Access restricted; stopping all "
            "new requests: %s",
            reason,
        )

    def request(self, url):
        session = self.session()

        for attempt in range(MAX_RETRIES + 1):
            self.acquire_rate_slot()
            if self.stop.is_set():
                raise CrawlStopped(self.stop_reason or "Stopped")

            try:
                response = session.get(
                    url,
                    timeout=TIMEOUT,
                    allow_redirects=False,
                )

            except requests.exceptions.SSLError:
                raise

            except (
                requests.Timeout,
                requests.ConnectionError,
                requests.exceptions.ChunkedEncodingError,
            ) as error:

                if attempt == MAX_RETRIES:
                    raise

                delay = 2 ** (attempt + 1)

                LOGGER.warning(
                    "Retry %d/%d | %s | %s | wait=%ss",
                    attempt + 1,
                    MAX_RETRIES,
                    url,
                    error,
                    delay,
                )

                self.wait(delay)
                continue

            if response.status_code in (401, 403):
                try:
                    self.restrict(
                        response,
                        reason=f"HTTP {response.status_code}: {url}",
                    )
                finally:
                    response.close()

                raise AccessRestricted(self.stop_reason)

            if response.status_code == 429:
                seconds = retry_after_seconds(
                    response.headers.get("Retry-After")
                )

                delay = max(
                    60,
                    seconds if seconds is not None else 3600,
                )

                self.pause_requests(delay)

                LOGGER.warning(
                    "Rate limited | %s | cooldown=%ss",
                    url,
                    delay,
                )

                if attempt == MAX_RETRIES:
                    try:
                        response.raise_for_status()
                    finally:
                        response.close()

                response.close()
                continue

            if response.status_code in (
                500, 502, 503, 504,
            ):
                retry_after = retry_after_seconds(
                    response.headers.get("Retry-After")
                )

                if retry_after is not None:
                    self.pause_requests(retry_after)

                if attempt < MAX_RETRIES:
                    delay = max(
                        2 ** (attempt + 1),
                        retry_after or 0,
                    )

                    LOGGER.warning(
                        "Retry %d/%d | %s | HTTP %s | wait=%ss",
                        attempt + 1,
                        MAX_RETRIES,
                        url,
                        response.status_code,
                        delay,
                    )

                    response.close()

                    self.wait(delay)
                    continue

            return response

        raise AssertionError("Unreachable retry state")

    def check_robots(self, url):
        host = urlsplit(url).hostname

        if host not in ALLOWED_DOMAINS:
            raise RobotsDenied("Unsupported storefront")

        with self.robots_lock:
            if host not in self.robots:
                try:
                    response = self.request(
                        f"https://{host}/robots.txt"
                    )

                except requests.RequestException as error:
                    if self.stop.is_set():
                        raise CrawlStopped(self.stop_reason) from error

                    reason = (
                        f"Cannot verify robots.txt for {host}: "
                        f"{error}"
                    )

                    self.robots[host] = reason

                    LOGGER.warning(
                        "Storefront skipped | %s",
                        reason,
                    )

                    raise RobotsDenied(reason) from error

                try:
                    self.check_access_page(
                        response, f"https://{host}/robots.txt"
                    )
                    user_agent = self.session().headers["User-Agent"]

                    if response.status_code == 404:
                        rules = RobotsRules("", user_agent)

                    elif (
                        response.status_code == 200
                        and "html" not in response.headers.get(
                            "Content-Type", ""
                        ).lower()
                        and not response.text.lstrip().startswith("<")
                    ):
                        rules = RobotsRules(response.text, user_agent)

                    else:
                        reason = (
                            f"Cannot verify robots.txt for {host}: "
                            f"HTTP {response.status_code}"
                        )
                        if response.is_redirect:
                            reason += (
                                f"; redirect to {response.headers.get('Location')}"
                            )

                        self.robots[host] = reason
                        LOGGER.warning("Storefront skipped | %s", reason)
                        raise RobotsDenied(reason)
                finally:
                    response.close()

                self.robots[host] = rules

                with self.rate_lock:
                    self.interval = max(
                        self.interval,
                        rules.interval,
                    )

                    self.next_request = max(
                        self.next_request,
                        time.monotonic() + self.interval,
                    )

            rules = self.robots[host]

            if isinstance(rules, str):
                raise RobotsDenied(rules)

        if not rules.allows(url):
            raise RobotsDenied(
                "URL not permitted by robots rules"
            )

    def check_access_page(self, response, url):
        """Distinguish an access challenge from missing product data."""
        if response.status_code != 200:
            return

        soup = BeautifulSoup(response.text, "html.parser")
        page_text = " ".join(
            soup.get_text(" ", strip=True).lower().split()
        )

        if "powered and protected by privacy" in page_text:
            self.restrict(response, reason=f"Access protection page: {url}")
            raise AccessRestricted(self.stop_reason)

    def fetch_product(self, url):
        original_host = urlsplit(url).netloc
        current = url

        if urlsplit(url).path.startswith(
            "/catalog/product/view/id/"
        ):
            LOGGER.info("ID fallback | %s", url)

        for hop in range(4):
            self.check_robots(current)

            with self.failed_urls_lock:
                cached_status = self.failed_urls.get(current)

            if cached_status is not None:
                raise ValueError(
                    f"Cached HTTP {cached_status}: {current}"
                )

            response = self.request(current)

            if response.status_code in (404, 410):
                with self.failed_urls_lock:
                    self.failed_urls[current] = response.status_code

            try:
                response.raise_for_status()
            except requests.HTTPError:
                response.close()
                raise

            if response.status_code == 200:
                try:
                    self.check_access_page(response, current)
                except BaseException:
                    response.close()
                    raise
                return response

            if response.status_code not in (
                301, 302, 303, 307, 308,
            ):
                raise ValueError(
                    f"Unexpected HTTP status: "
                    f"{response.status_code}"
                )

            location = response.headers.get("Location")

            response.close()

            if not location or hop == 3:
                raise ValueError(
                    "Missing redirect location "
                    "or redirect limit reached"
                )

            target = urljoin(current, location)
            parts = urlsplit(target)

            if (
                parts.scheme != "https"
                or parts.netloc != original_host
            ):
                raise ValueError(
                    "Redirect outside original HTTPS storefront"
                )

            LOGGER.info(
                "Redirect | %s -> %s",
                current,
                target,
            )

            current = target

    def crawl_product(self, product_id, url):
        response = self.fetch_product(url)

        try:
            product = parse_product(response.text)
        finally:
            response.close()

        validate_product(product, product_id)

        if product["category"] is None:
            LOGGER.warning(
                "Missing category | %s | %s",
                product_id,
                url,
            )

        product["source_url"] = url

        product["crawled_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        return product

    def process(self, product_id, urls):
        errors = []

        for url in urls:
            if self.stop.is_set():
                return "aborted", None

            try:
                return "success", self.crawl_product(
                    product_id,
                    url,
                )

            except AccessRestricted as error:
                errors.append((url, str(error)))
                LOGGER.warning(
                    "Access restricted product | %s | %s | %s",
                    product_id, url, error,
                )
                break

            except CrawlStopped:
                return "aborted", None

            except RobotsDenied as error:
                errors.append((url, str(error)))

                LOGGER.warning(
                    "Robots denied | %s | %s | %s",
                    product_id,
                    url,
                    error,
                )

                if self.stop.is_set():
                    return "aborted", None

            except requests.HTTPError as error:
                status = (
                    error.response.status_code
                    if error.response is not None
                    else None
                )

                errors.append((url, str(error)))

                LOGGER.warning(
                    "Candidate failed | %s | %s | %s",
                    product_id,
                    url,
                    error,
                )

                if (
                    status not in (404, 410)
                    or self.stop.is_set()
                ):
                    break

            except requests.RequestException as error:
                errors.append((url, str(error)))

                LOGGER.warning(
                    "Request failed | %s | %s | %s",
                    product_id,
                    url,
                    error,
                )

                break

            except (
                ValueError,
                TypeError,
                AttributeError,
            ) as error:

                errors.append((url, str(error)))

                LOGGER.warning(
                    "Candidate failed | %s | %s | %s",
                    product_id,
                    url,
                    error,
                )

        if not errors:
            return "aborted", None

        return "failed", {
            "product_id": product_id,
            "source_url": errors[-1][0],
            "reason": " | ".join(
                f"{url}: {reason}"
                for url, reason in errors
            ),
        }


def verify_access_hold():
    if not HOLD_PATH.exists():
        return

    hold = json.loads(
        HOLD_PATH.read_text(encoding="utf-8")
    )

    until = hold["until"]

    if until is None or time.time() < until:
        resume = (
            "after access has been explicitly restored"
            if until is None
            else datetime.fromtimestamp(
                until,
                timezone.utc,
            ).isoformat()
        )

        raise CrawlStopped(
            f"Access hold: {hold['reason']}. "
            f"Resume {resume}."
        )

    HOLD_PATH.unlink()


def run(
    limit,
    workers,
    domains,
    retry_failed,
):
    verify_access_hold()

    completed = load_completed_ids(
        PRODUCTS_CSV_PATH
    )

    failures = {
        row["product_id"]: row["reason"]
        for row in read_csv(
            FAILED_PRODUCTS_CSV_PATH,
            FAILED_PRODUCT_FIELDS,
        )
    }

    products = load_products()

    if completed - products.keys():
        raise ValueError(
            "Checkpoint contains product IDs "
            "absent from the current input"
        )

    candidates = {
        product_id: select_urls(
            product_id,
            urls,
            domains,
        )
        for product_id, urls in products.items()
    }

    pending = [
        product_id
        for product_id in sorted(products)
        if product_id not in completed
        and candidates[product_id]
        and (
            retry_failed
            or product_id not in failures
        )
    ]

    if limit is not None:
        pending = pending[:limit]

    LOGGER.info(
        "Total=%d | Completed=%d | Selected=%d | "
        "Workers=%d | Domains=%s",
        len(products),
        len(completed),
        len(pending),
        workers,
        ",".join(domains),
    )

    crawler = Crawler()
    previous_handlers = {}

    def stop_handler(signum, frame):
        crawler.stop_reason = "Interrupted by user"
        crawler.stop.set()

    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[sig] = signal.signal(
                sig,
                stop_handler,
            )

    start = time.perf_counter()

    attempted = 0
    success = 0
    failed = 0

    try:
        with ThreadPoolExecutor(
            max_workers=workers,
        ) as executor:

            for offset in range(
                0,
                len(pending),
                BATCH_SIZE,
            ):
                if crawler.stop.is_set():
                    break

                batch = pending[offset:offset + BATCH_SIZE]

                futures = {
                    executor.submit(
                        crawler.process,
                        product_id,
                        candidates[product_id],
                    ): product_id
                    for product_id in batch
                }

                try:
                    for future in as_completed(futures):
                        status, row = future.result()

                        if status == "aborted":
                            continue

                        attempted += 1

                        if status == "success":
                            append_csv(
                                PRODUCTS_CSV_PATH,
                                PRODUCT_FIELDS,
                                row,
                            )

                            completed.add(row["product_id"])

                            success += 1

                        else:
                            append_csv(
                                FAILED_PRODUCTS_CSV_PATH,
                                FAILED_PRODUCT_FIELDS,
                                row,
                            )

                            failures[row["product_id"]] = row["reason"]

                            failed += 1

                            LOGGER.warning(
                                "Failed | %s | %s",
                                row["product_id"],
                                row["reason"],
                            )

                        if attempted % 10 == 0:
                            LOGGER.info(
                                "Attempted=%d/%d | "
                                "Success=%d | Failed=%d",
                                attempted,
                                len(pending),
                                success,
                                failed,
                            )

                except BaseException:
                    crawler.stop.set()
                    raise

                write_status(
                    products,
                    completed,
                    failures,
                    candidates,
                )

                if offset + BATCH_SIZE < len(pending):
                    crawler.stop.wait(BATCH_PAUSE)

    finally:
        crawler.stop.set()
        crawler.close()

        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)

        completed = load_completed_ids(
            PRODUCTS_CSV_PATH
        )

        failures = {
            row["product_id"]: row["reason"]
            for row in read_csv(
                FAILED_PRODUCTS_CSV_PATH,
                FAILED_PRODUCT_FIELDS,
            )
        }

        counts = write_status(
            products,
            completed,
            failures,
            candidates,
        )

        LOGGER.info(
            "Run ended | Attempted=%d | "
            "Success=%d | Failed=%d | "
            "Completed=%d/%d | "
            "Elapsed=%.2fs | Stop=%s",
            attempted,
            success,
            failed,
            len(completed),
            len(products),
            time.perf_counter() - start,
            crawler.stop_reason or "normal",
        )

        LOGGER.info(
            "Remaining=%d | Status counts=%s | "
            "Status report: %s",
            len(products) - len(completed),
            dict(counts),
            STATUS_PATH,
        )

    if crawler.stop_reason:
        return 2

    return int(
        limit is None
        and len(completed) != len(products)
    )


def main(
    limit: int | None = 100,
    workers: int = 1,
    domains: tuple[str, ...] = (DEFAULT_DOMAIN,),
    retry_failed: bool = False,
) -> int:

    if (
        workers < 1
        or workers > 4
        or (limit is not None and limit < 1)
    ):
        raise ValueError(
            "workers must be 1–4; "
            "limit must be positive"
        )

    if not domains or any(
        domain not in ALLOWED_DOMAINS
        for domain in domains
    ):
        raise ValueError("Invalid storefront selection")

    LOCK_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with LOCK_PATH.open("a") as lock:
        try:
            fcntl.flock(
                lock,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

        except BlockingIOError:
            raise SystemExit(
                "Another crawler process is already running"
            ) from None

        setup_logging()

        try:
            return run(
                limit,
                workers,
                domains,
                retry_failed,
            )

        except CrawlStopped as error:
            LOGGER.warning("%s", error)

            return 2

        except Exception:
            LOGGER.exception(
                "Crawler terminated unexpectedly"
            )

            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    group = parser.add_mutually_exclusive_group()

    group.add_argument(
        "--limit",
        type=int,
        default=100,
    )

    group.add_argument(
        "--full",
        action="store_true",
    )

    parser.add_argument(
        "--workers",
        type=int,
        default=1,
    )

    storefronts = parser.add_mutually_exclusive_group()

    storefronts.add_argument(
        "--domain",
        action="append",
        help="Approved storefront; repeat to add others",
    )

    storefronts.add_argument(
        "--all-domains",
        action="store_true",
        help="Use all listed storefronts only if within approved access scope",
    )

    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Include previously failed IDs",
    )

    args = parser.parse_args()

    domains = (
        (
            DEFAULT_DOMAIN,
            *sorted(
                ALLOWED_DOMAINS - {DEFAULT_DOMAIN}
            ),
        )
        if args.all_domains
        else tuple(
            dict.fromkeys(
                args.domain or [DEFAULT_DOMAIN]
            )
        )
    )

    raise SystemExit(
        main(
            None if args.full else args.limit,
            args.workers,
            domains,
            args.retry_failed,
        )
    )