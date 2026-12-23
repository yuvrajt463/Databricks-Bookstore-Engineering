# Changelog

This file tracks material changes to the canonical Databricks Lakeflow and dbt workflow. Supplemental notebooks and the original nine-task implementation are documented only when their behavior changes.

## Unreleased — reliability and incremental-processing upgrade

### Silver data quality

- Replaced the misleading order-quarantine expectation with explicit valid and quarantine paths.
- Added persistent `orders_quarantine` and `books_quarantine` tables.
- Added stable, machine-readable quarantine reasons.

Order reasons:

- `MISSING_ORDER_ID`
- `MISSING_ORDER_TIMESTAMP`
- `MISSING_CUSTOMER_ID`
- `NON_POSITIVE_ORDER_QUANTITY`
- `ORDER_TOTAL_OUT_OF_RANGE`
- `ORDER_DATE_BEFORE_2020`
- `ORDER_DATE_IN_FUTURE`
- `ORDER_HAS_NO_LINES`
- `ORDER_LINE_MISSING_BOOK_ID`
- `NON_POSITIVE_LINE_QUANTITY`
- `NEGATIVE_LINE_SUBTOTAL`
- `ORDER_QUANTITY_DOES_NOT_MATCH_LINES`

Book reasons:

- `MISSING_BOOK_ID`
- `MISSING_BOOK_TITLE`
- `MISSING_BOOK_AUTHOR`
- `MISSING_BOOK_PRICE`
- `BOOK_PRICE_OUT_OF_RANGE`
- `MISSING_BOOK_UPDATED_AT`
- `BOOK_UPDATED_BEFORE_2020`

- Added a seven-day order-event watermark and deduplication on `(order_id, order_timestamp)` before publication to `orders_silver`.
- Retained the dbt duplicate-order test as an independent check of the published Silver table. Orders that arrive behind the watermark are dropped, so dbt cannot see them.
- Routed only valid book records into the SCD Type 2 Auto CDC flow.
- Added `_loaded_at` timestamps to customer and book CDC records for downstream change detection.
- Excluded `_loaded_at` from SCD Type 2 history tracking so unchanged resent books do not open new versions.
- Fixed `authors_stats`, which aggregated the string literals `"order_id"` and `"quantity"` instead of the columns and omitted `AS`.
- Expanded order validation to cover nested line identifiers, quantities, subtotals, and order-to-line quantity reconciliation.

Affected components:

- `Bookstore Pipeline/transformations/2_expectations.py`
- `Bookstore Pipeline/transformations/3_auto_cdc.py`
- `Bookstore Pipeline/transformations/4_auto_cdc.sql`

### dbt sources and contracts

- Expanded dbt from three to five declared sources by adding the two quarantine tables.
- Added accepted-value tests for every stable quarantine reason.
- Added required `_loaded_at` contracts for customers and SCD2 book versions.
- Removed `is_quarantined` from `books_silver`; invalid books no longer enter the canonical Silver history.
- Expanded the source-schema contract test to cover Silver and quarantine interfaces.
- Changed the contract test to compare `full_data_type`, because `data_type` reports only `ARRAY` for the nested `books` column.
- Preserved strict error severity and zero tolerated failures for all data tests.
- Increased validation coverage from 51 to 58 data tests.

Affected components:

- `dbt_bookstore/models/sources.yml`
- `dbt_bookstore/tests/assert_silver_source_contract.sql`
- `dbt_bookstore/tests/assert_valid_book_versions.sql`
- `dbt_bookstore/tests/assert_valid_order_values.sql`

### Incremental Gold processing

- Changed intermediate load lineage from a single order timestamp to explicit order and book load timestamps.
- Added the customer load timestamp to `stg_customers`.
- Added the SCD2 book-version load timestamp to `stg_books_history`.
- Updated `fct_order_line` so its `loaded_at` value represents the latest contributing order, book, or customer change.
- Added an `is_incremental()` filter to the merge-based fact model.
- Added a configurable 24-hour processing-time reprocessing window.
- Added a configurable seven-day event-time late-arrival window.
- Ensured historical orders newly loaded into `orders_silver` qualify through load time even when their event date is old.
- Ensured customer and book updates reprocess affected historical order lines when source load metadata advances.
- Retained `--full-refresh` as the recovery path for out-of-band corrections that do not advance source load metadata.
- Added a fourth dbt unit test verifying that the fact watermark uses the latest contributing source change.
- Changed three unit-test expectations from partial SQL rows, which dbt could not execute, to `dict` rows.
- Changed the `order_line_id` hash to use epoch microseconds so keys do not depend on the session time zone.

Affected components:

- `dbt_bookstore/dbt_project.yml`
- `dbt_bookstore/models/staging/stg_customers.sql`
- `dbt_bookstore/models/staging/stg_books_history.sql`
- `dbt_bookstore/models/staging/staging.yml`
- `dbt_bookstore/models/intermediate/int_order_lines.sql`
- `dbt_bookstore/models/intermediate/int_order_lines_priced.sql`
- `dbt_bookstore/models/intermediate/intermediate.yml`
- `dbt_bookstore/models/intermediate/unit_tests.yml`
- `dbt_bookstore/models/marts/fct_order_line.sql`
- `dbt_bookstore/models/marts/marts.yml`

### Audit and freshness behavior

- Fixed custom audit-schema handling so stored test failures and `ops_dbt_validation_results` use the same configured schema.
- Verified the fix by parsing with a non-default `custom_validation_audit` schema.
- Removed `audit_schema` from the project `vars:` block, where an edit would have split audit output across two schemas; override it with `--vars`.
- Disabled stored failures for the `customers_silver` `not_null` tests, which would have copied customer PII into the audit schema.
- Made the validation report fail when the dbt task did not succeed. Databricks derives the job result from leaf tasks, so a successful report previously hid a dbt failure.
- Changed order freshness to a warning after 24 hours.
- Removed the blocking freshness error because the public demo bundle does not declare an expected delivery schedule.
- Removed `--warn-error` from the source-freshness command so warnings remain visible without causing false failures.
- Updated the validation report to match the 24-hour warning policy.
- Removed `--fail-fast` from source and Gold validation so the audit report can retain complete independent failure evidence.
- Added quarantine-source validation to the Databricks dbt task.

Affected components:

- `dbt_bookstore/dbt_project.yml`
- `dbt_bookstore/models/sources.yml`
- `resources/bookstore.job.yml`
- `Validation/DBT Validation Report.py`

### Continuous integration

- Added a public GitHub Actions workflow for pushes to `main` and pull requests.
- Added Python syntax validation for the canonical pipeline and validation report.
- Added dbt dependency resolution, strict parsing, and unit-test discovery.
- Added Databricks bundle JSON-schema validation.
- Added YAML syntax validation.
- Added Gitleaks secret scanning of the commits in each pull request or push.
- Used a non-secret placeholder dbt profile for static CI.
- Pinned the Databricks CLI setup action to `v0.299.1`.

Affected component:

- `.github/workflows/ci.yml`

### Documentation

- Reframed the repository around one canonical Lakeflow-to-dbt workflow.
- Separated supplemental notebook and nine-task-job demonstrations from canonical production claims.
- Added quarantine paths to the architecture diagram.
- Documented event-time deduplication, stable reason codes, historical pricing, incremental windows, CI checks, and configurable audit storage.
- Updated the dbt project documentation with the exact production command sequence and incremental policy.

Affected components:

- `README.md`
- `dbt_bookstore/README.md`

### Upgrade notes

A new deployment needs none of these steps. An environment that already ran commit `00b064f` needs:

- A full refresh of `orders_silver`, `customers_silver`, and `books_silver`. Deduplication adds a stateful operator that is incompatible with the old checkpoint, and existing customer and book rows have no `_loaded_at` value.
- `dbt build --full-refresh` for `fct_order_line`, because its `order_line_id` values change.

### Known limitations

- Orders that arrive behind the seven-day watermark are dropped without a quarantine record. The first load and full refreshes are exposed too if files are read out of event-time order.
- `orders_silver` and `orders_quarantine` evaluate `ORDER_DATE_IN_FUTURE` separately against the current time, so an order stamped slightly ahead of the clock can land in both tables or neither.
- Quarantine rows keep parsed fields only. Malformed JSON appears as `MISSING_ORDER_ID` or `MISSING_BOOK_ID` with no pointer to the Bronze event.
- Customer delete events are ignored.
- A late price correction fails the subtotal test unless the source subtotal already used the corrected price.
- Gold data tests run after their model is written, so a failing `fct_order_line` test blocks `agg_author_daily` but not the fact itself.
- If dbt does not start, the validation report shows results from an earlier run before it fails.

### Verification completed

- `dbt parse --warn-error --no-partial-parse` passes with `dbt-databricks==1.12.2`.
- Default and custom audit-schema parsing passes.
- Manifest discovery reports seven models, 58 data tests, four unit tests, and five source tables.
- All four unit tests are selected by the Gold validation selector.
- All four unit tests pass, and repeated Gold builds of a one-order sample keep one fact row, on local open-source Spark with Delta Lake through `dbt-spark`. Nothing has run on Databricks.
- Python syntax validation passes.
- YAML parsing passes.
- Databricks bundle JSON-schema validation passes.
- `git diff --check` passes.
- Repository scanning found no Databricks tokens, workspace URLs, personal email addresses, or local absolute paths in deliverables.
- `databricks-bookstore.md` and `databricks-bookstore-testing.md` remain local and Git-ignored.

### Environment-dependent verification remaining

- Deploy the bundle to a Databricks workspace.
- Run the complete Lakeflow and dbt job against a SQL warehouse.
- Confirm the behavior implemented from Databricks documentation only: `full_data_type` spellings in the contract test, `TRACK HISTORY` updates, and the job result after a dbt failure.
- Capture sanitized successful and intentionally failed validation results.
- Confirm replay, checkpoint recovery, and late-arrival behavior with persisted Delta tables.
- Record runtime and throughput measurements before making quantified performance claims.

## 2026-07-18 — strict dbt validation foundation

Commit: `00b064f feat: add strict dbt validation workflow`

### Added

- Added `_loaded_at` to `orders_silver` for ingestion-based freshness.
- Added a complete `dbt_bookstore` project using `dbt-databricks==1.12.2`.
- Added Silver sources for orders, customers, and SCD2 book history.
- Added typed staging views for orders, customers, and books.
- Added order-array explosion with deterministic SHA-256 order-line identifiers.
- Added point-in-time SCD2 price selection using start-inclusive and end-exclusive validity windows.
- Added incremental `fct_order_line` and Delta `agg_author_daily` Gold models.
- Added enforced contracts for published Gold models.
- Added source, relationship, uniqueness, range, reconciliation, and SCD2 tests.
- Added three dbt SQL unit tests for nested order arrays, historical price boundaries, and daily author aggregation.
- Added stored test failures in a dedicated audit schema.
- Added sanitized dbt invocation persistence to `ops_dbt_validation_results`.
- Added a read-only Databricks validation report that runs on both successful and failed dbt executions.
- Added source-controlled Databricks pipeline and job resources.
- Added a native Databricks dbt task executed through a SQL warehouse.
- Added repository ignore rules for dbt artifacts, Databricks bundle state, local profiles, and private planning notes.

### Initial job flow

```text
Lakeflow Silver pipeline
    → dbt source freshness
    → strict Silver source tests
    → dbt unit tests and Gold build
    → validation report on success or failure
```

## 2026-07-18 — public project documentation

Commit: `8a0a7f0 docs: update project README`

- Replaced the original minimal README with a public project description.
- Added medallion architecture, pipeline layers, technologies, repository structure, and deployment instructions.
- Removed resume planning notes and unrelated private context from public documentation.
