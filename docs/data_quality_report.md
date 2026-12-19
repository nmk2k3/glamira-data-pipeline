# Data Quality Report — Sample (100K rows)

## Summary

| Check | Result | Action Needed |
|---|---|---|
| Columns with NULL rate > 50% | 14/31 | Review by event type |
| Duplicate document IDs | 0 (0.00%) | No |
| Repeated IP-timestamp pairs | 1,397 (1.40%) | Investigate before deduplication |
| Future dates | 0 | No |
| Negative revenue | 0/98 evaluated orders | Review 3 skipped orders |
| Unusually large order amounts | Not confirmed | Define currency-specific thresholds |
| NULL IP rate | 0.00% | No |
| Sample IP format | 10/10 valid IPv4 addresses | Validate full dataset later |
| Distinct raw currency values | 29, including an empty string | Standardization and FX conversion in Project 07 |

## Key Findings

- **Completeness:** 14 out of 31 fields have a NULL rate greater than 50%. Most high NULL rates are expected due to the flexible schema and event-specific attributes.
- **Uniqueness:** No duplicate document IDs were detected. Repeated IP-timestamp pairs do not necessarily represent duplicate events.
- **Date range:** Events range from 2020-06-04 06:38:29 UTC to 2020-06-04 10:21:32 UTC. No future timestamps were detected.
- **Revenue:** The `order_amount` field is not present in the sample. Order amounts were derived from nested `cart_products` prices.
- **Revenue validation:** 98 out of 101 checkout success events were evaluated successfully (97.03%). No negative order amounts were detected among the evaluated events. Three events were skipped.
- **Price format:** Prices use different decimal and thousands separators, such as `1,924.00` and `1.836,00`.
- **Quantity:** All 112 cart items in checkout success events have `amount = 1`. The meaning of `price` as unit price or line-item total remains unconfirmed.
- **Currency:** 29 distinct raw currency values were identified. These include empty strings, inconsistent representations and ambiguous currency symbols. Currency standardization and FX conversion are required in Project 07.
- **IP addresses:** All sampled documents contain non-null IP values. Ten randomly selected IP addresses have valid IPv4 formats.

## Risks for Full Dataset (41M rows)

- The sample contains the first 100,000 documents and covers approximately 3 hours and 43 minutes. It may not represent the full dataset.
- Additional event types, fields and data types may exist outside the sample.
- The existence of `order_amount` in the full dataset has not been verified.
- Additional price formats and quantities greater than one may require different revenue calculation logic.
- Unusually large order amounts cannot be confirmed without appropriate business thresholds.
- Ambiguous or missing currency values may affect revenue calculations.
- A 100% non-null IP rate does not guarantee valid IP addresses or successful geolocation.
- Data quality findings must be revalidated against the full dataset.