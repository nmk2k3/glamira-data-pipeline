# Scope Confirmation — Glamira Project 05

## Question 1: Is IP Location Required?

- Dashboard requires Revenue by Country/Region: YES
- IP location available in raw data: NO (based on the sample)
- Decision: **BUILD**
- Reason:
  - Country and city fields are not present in the 100,000-document sample.
  - IP addresses have a 100% non-null rate in the sample.
  - IP geolocation is required to support geographic performance analysis.

## Question 2: Is Product Crawling Required?

- Dashboard requires product category/name: YES
- Product information available in raw events: NO (based on the sample)
- Decision: **BUILD**
- Reason:
  - Product IDs and URLs are available in raw events.
  - Product names and categories are not present in the sample.
  - Product metadata enrichment is required to support product performance analysis.

## Question 3: How Much Data Should Be Loaded?

- Full dataset: Approximately 41 million documents.
- Sample dataset: 100,000 documents.
- Decision: **FULL**
- Reason:
  - The sample covers only approximately 0.24% of the full dataset.
  - The sample covers approximately 3 hours and 43 minutes of activity.
  - Full data loading is required to achieve complete dataset coverage and practice large-scale data processing.
  - A GCP VM with MongoDB will be used according to the project plan.

## GO / NO-GO Decision

- [x] **GO: Proceed to Phase 1 infrastructure.**

Confirmed scope:

| Component | Decision |
|---|---|
| IP Location | YES |
| Product Crawling | YES |
| Full Data Loading | YES |

Decisions are based on the business requirements and findings from the 100,000-document sample. Schema availability and data quality findings must be revalidated against the full dataset.