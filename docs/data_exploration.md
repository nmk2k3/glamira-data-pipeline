# Data Exploration — Glamira Project 05

## 1. Sample Overview

| Metric | Result |
|---|---|
| Sampling method | First 100,000 BSON documents |
| Total documents | 100,000 |
| Total fields | 31 |
| Distinct event types | 21 |
| Unique IP addresses | 13,725 |
| Start time (UTC) | 2020-06-04 06:38:29 |
| End time (UTC) | 2020-06-04 10:21:32 |
| Sample duration | 3 hours 43 minutes 3 seconds |
| Checkout success events | 101 |

## 2. Schema Findings

The dataset uses a flexible document schema. Different event types contain different attributes depending on their business purposes.

| Event type | Key event-specific fields |
|---|---|
| view_product_detail | product_id |
| select_product_option | product_id |
| select_product_option_quality | product_id |
| add_to_cart_action | product_id, price, currency |
| view_shopping_cart | cart_products |
| checkout | order_id, cart_products |
| checkout_success | order_id, cart_products |

Data types inferred by Pandas may change depending on sample size and available values. Therefore, inferred data types should not be treated as the definitive schema of the full dataset.

## 3. NULL Analysis

| Field | Overall NULL rate |
|---|---:|
| product_id | 45.61% |
| order_id | 99.61% |
| cart_products | 98.69% |
| price | 99.50% |
| currency | 99.50% |
| ip | 0.00% |
| cat_id | 100.00% (rounded) |
| is_paypal | 99.99% |

- High NULL rates do not necessarily indicate poor data quality.
- NULL patterns depend on the business purpose of each event type.
- Fourteen fields have no missing values in the sample.
- The `isna()` check does not identify empty strings or placeholder values.
- Rounded NULL percentages may hide rare non-null values.

## 4. Key Findings

- The dataset supports a schema-on-read approach.
- Data quality rules should be defined by event type rather than globally.
- The `checkout_success` event contains `order_id` and `cart_products`, but no non-null top-level product_id, price or currency values.
- The nested `cart_products` structure requires further investigation before revenue calculation.
- IP addresses are available in every sampled document, supporting potential IP geolocation enrichment.
- The `add_to_cart_action` event has a 2.17% missing rate for both price and currency, representing 11 missing values per field. This requires further investigation.
- Increasing the sample from 10,000 to 100,000 documents revealed three additional event types and changes in inferred data types.

## 5. Limitations

- The sample is sequential rather than randomly selected.
- The sample covers approximately 3 hours and 43 minutes of activity on a single day.
- Only 101 successful checkout events are available for transaction analysis.
- Findings cannot yet be generalized to the full dataset.
- Missing fields and explicitly null values have not been analyzed separately.
- Empty strings, invalid values and duplicate events have not yet been assessed.