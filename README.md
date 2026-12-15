# FMCG Lakehouse on Databricks

End-to-end data engineering project on Databricks: a large retail company acquires a smaller one, and data from both is consolidated into a single lakehouse, ending in a BI dashboard.

## Architecture

Amazon S3 (landing) → **Bronze** (raw Delta) → **Silver** (cleaned) → **Gold** (fact/dimension tables) → Parent company monthly fact → Dashboard + Genie

## Tech Stack

Databricks | PySpark | SQL | Delta Lake | Amazon S3 | Unity Catalog

## Project Structure

| Folder | Purpose |
|---|---|
| `1_setup` | Shared utilities, schema and catalog setup |
| `2_dimension_data_processing` | Customer, product and pricing dimensions |
| `3_fact_data_processing` | Orders fact: historical and incremental loads |

## Key Design Decisions

- **Medallion architecture** with Delta Lake and Change Data Feed enabled
- **File lifecycle:** CSVs ingested from an S3 landing folder, then moved to a processed folder
- **Date cleaning:** 4 mixed formats (including "Thursday, July 03, 2025") parsed with `try_to_date` + `coalesce`
- **Data quality:** null quantities filtered, invalid customer IDs defaulted, deduplication on a composite key
- **Idempotent MERGE upserts** at the silver, gold and parent layers, so reruns don't create duplicates
- **Daily → monthly rollup** to match the parent company's grain

## Dashboard

Total revenue 105B, 34M units sold, 54 customers. The Retailer channel drives about 78% of revenue, and revenue peaks in November.

See [fmcg_dashboard.pdf](fmcg_dashboard.pdf).

## Lessons Learned

- Validate after every transformation
- MERGE keys silently break on NULLs
- Make every step safe to re-run
