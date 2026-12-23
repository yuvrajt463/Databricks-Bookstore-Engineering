# Bookstore dbt validation

This dbt project validates the declarative Databricks Silver tables and builds a small, governed Gold layer. It is designed to run as the `strict_dbt_validation` task defined by the repository's Databricks bundle.

## Inputs

- `orders_silver`
- `customers_silver`
- `books_silver`
- `orders_quarantine` and `books_quarantine` for reason-code validation

The sources are read from the catalog selected by the dbt target and the schema supplied through the `source_schema` variable.

## Outputs

- `fct_order_line`: one row per order-array position, priced from the book version valid at order time.
- `agg_author_daily`: daily author sales metrics derived from the validated fact.
- `ops_dbt_validation_results`: sanitized execution results in the audit schema.

## Databricks commands

The native dbt task runs these commands in order:

```text
dbt deps
dbt parse --warn-error --no-partial-parse
dbt source freshness --select source:bookstore_silver
dbt test --select "source:bookstore_silver source:bookstore_quarantine tag:source_validation"
dbt build --select tag:gold_validation --warn-error
```

Source failures, unit-test failures, contract violations, and Gold data-test failures return a nonzero status and block downstream publication. Because the public demo bundle has no declared delivery schedule, order freshness is warning-only after 24 hours; a scheduled production target should set an error threshold that matches its delivery SLA. Static CI verifies that all unit tests remain parseable and discoverable before the complete suite executes in Databricks.

`fct_order_line` uses a merge-based incremental strategy. Each run reprocesses records changed during the configured load-time lookback and all orders inside the event-time late-arrival window. New late orders qualify by load time regardless of their event date, and customer or book changes advance the watermark for affected historical lines. A full refresh remains available for out-of-band corrections that do not advance source load metadata.

For local development, copy `profiles.example.yml` outside the repository, export the referenced environment variables, and pass its directory with `--profiles-dir`. Never commit credentials or a populated profile.
