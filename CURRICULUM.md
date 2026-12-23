# Databricks Bookstore Engineering Curriculum

This curriculum teaches the project in the order that data and control move through the canonical application. It is derived from [CHANGELOG.md](CHANGELOG.md) and focuses on what was implemented, why each decision was made, and how to explain it in an interview.

## Learning outcome

After completing the curriculum, you should be able to:

- Explain the complete Lakeflow-to-dbt architecture without relying on the README.
- Trace one order, customer update, and book-price change through every layer.
- Explain why invalid records are quarantined instead of silently dropped.
- Explain how event-time deduplication differs from dbt uniqueness validation.
- Explain SCD Type 1 and Type 2 CDC and the point-in-time price join.
- Explain how dbt sources, models, contracts, data tests, and unit tests work together.
- Explain why the Gold fact is genuinely incremental and how late-arriving data is handled.
- Explain how dbt failures are stored without exposing customer PII.
- Deploy and run the workflow through a Databricks bundle.
- Defend every technology and design choice on a resume or in an interview.

## Recommended pace

Complete one lesson at a time. Most lessons should take 45–90 minutes.

```text
Foundation
    → Bronze ingestion
    → Quarantine and validation
    → Streaming deduplication
    → Customer and book CDC
    → dbt sources and staging
    → Order-line modeling
    → Historical pricing
    → Incremental Gold
    → dbt testing
    → Auditing and freshness
    → Databricks orchestration
    → GitHub Actions CI
    → Runtime validation
    → Interview capstone
```

## Lesson 1 — Understand the canonical architecture

### Goal

Understand which parts form the deployable application and which parts are supplemental demonstrations.

### Canonical workflow

```text
JSON event files
    → Auto Loader
    → Bronze Delta table
    → Lakeflow Silver processing
    → dbt validation gate
    → incremental Gold fact
    → daily author aggregate
    → validation report
```

The canonical workflow is defined by:

- [`Bookstore Pipeline/`](Bookstore%20Pipeline/)
- [`dbt_bookstore/`](dbt_bookstore/)
- [`resources/`](resources/)
- [`Validation/`](Validation/)
- [`databricks.yml`](databricks.yml)

The following directories demonstrate additional techniques but are not dependencies of the canonical workflow:

- [`Multiple Task Jobs/`](Multiple%20Task%20Jobs/)
- [`Modeling Data/`](Modeling%20Data/)
- [`Processing Data/`](Processing%20Data/)
- [`Data Governance/`](Data%20Governance/)

### Why this distinction matters

A portfolio project becomes confusing when its README claims every technique in the repository is part of one production path. Separating canonical and supplemental code makes the architecture defensible: you can identify exactly what deploys and what exists for focused learning.

### Exercise

Draw the canonical workflow from memory. For every box, name the repository file or directory that implements it.

### Checkpoint

You are ready to continue when you can answer:

1. What is the source of truth for Silver?
2. Which tool publishes Gold?
3. Which files define deployment and task order?
4. Why are the original notebooks still useful even though they are supplemental?

## Lesson 2 — Ingest events with Auto Loader and Delta Lake

### Goal

Understand how raw JSON files become an incremental Bronze table.

### Implementation

Open [`Bookstore Pipeline/transformations/1_data_ingestion.py`](Bookstore%20Pipeline/transformations/1_data_ingestion.py).

The pipeline reads the dataset path from bundle configuration:

```python
dataset_path = spark.conf.get("dataset_path")
```

Auto Loader is enabled with the `cloudFiles` source:

```python
spark.readStream \
    .format("cloudFiles") \
    .option("cloudFiles.format", "json") \
    .schema(schema) \
    .load(f"{dataset_path}/kafka-raw-etl")
```

The ingestion schema preserves Kafka-style metadata:

- `key`
- `value`
- `topic`
- `partition`
- `offset`
- `timestamp`

The raw table is append-only and partitioned by topic and month:

```python
@dp.table(
    name="bronze",
    partition_cols=["topic", "year_month"],
    table_properties={
        "delta.appendOnly": "true",
        "pipelines.reset.allowed": "false",
    },
)
```

### Why it was implemented this way

- Auto Loader discovers new files incrementally.
- Bronze preserves the raw payload for replay and debugging.
- An explicit schema prevents accidental inference changes.
- Append-only storage protects the raw event history.
- Topic and month partitioning supports common filtering patterns.

### Exercise

Trace how a millisecond Unix timestamp becomes a Spark timestamp and how `year_month` is derived.

### Checkpoint

Explain the difference between Auto Loader incremental file discovery and Structured Streaming record processing.

## Lesson 3 — Parse records and create real quarantine paths

### Goal

Understand how invalid records are retained without entering canonical Silver tables.

### Implementation

Open [`Bookstore Pipeline/transformations/2_expectations.py`](Bookstore%20Pipeline/transformations/2_expectations.py).

Orders and books are parsed from the raw `value` field with explicit schemas. Each parsed record receives an ingestion timestamp:

```python
.withColumn("_loaded_at", F.current_timestamp())
```

A deterministic `when` chain assigns the first matching reason code:

```python
.withColumn(
    "quarantine_reason",
    F.when(F.col("order_id").isNull(), F.lit("MISSING_ORDER_ID"))
    .when(F.col("order_timestamp").isNull(), F.lit("MISSING_ORDER_TIMESTAMP"))
    .when(
        F.col("quantity").isNull() | (F.col("quantity") <= 0),
        F.lit("NON_POSITIVE_ORDER_QUANTITY"),
    ),
)
```

Valid and invalid records are then split into separate outputs:

```python
spark.readStream.table("orders_parsed") \
    .filter(F.col("quarantine_reason").isNull())
```

```python
spark.readStream.table("orders_parsed") \
    .filter(F.col("quarantine_reason").isNotNull())
```

The same pattern is used for books. Only `books_valid` feeds the SCD2 flow.

### Stable order reasons

- Missing order, event, or customer keys.
- Non-positive order quantity.
- Invalid total or event date.
- Empty order arrays.
- Missing nested book identifiers.
- Non-positive line quantities.
- Negative line subtotals.
- Order quantity not reconciling to line quantities.

### Stable book reasons

- Missing book, title, author, price, or update timestamp.
- Price outside the supported range.
- Update timestamp before the supported history boundary.

### Why it was implemented this way

The earlier implementation marked invalid books but still allowed them into `books_silver`. The new design creates an actual quarantine boundary:

- The parsed fields of invalid data remain available for investigation. The raw payload stays in Bronze; quarantine rows do not carry a pointer back to it.
- Clean Silver contracts remain true.
- dbt does not need to treat expected quarantine records as polluted Silver data.
- Stable reason codes can drive reports, alerts, and remediation workflows.

### Exercise

Create three example invalid orders. Determine which reason each receives and explain why the ordering of the `when` clauses matters.

### Checkpoint

Explain why `quarantine_reason IS NULL` is more useful than a generic Boolean flag such as `is_invalid`.

## Lesson 4 — Deduplicate orders with event time

### Goal

Understand stateful streaming deduplication and why dbt still tests uniqueness afterward.

### Implementation

Valid orders are processed with:

```python
.withWatermark("order_timestamp", "7 days")
.dropDuplicates(["order_id", "order_timestamp"])
```

The watermark tells Spark how long it must retain state for late events. The deduplication grain matches the dbt uniqueness rule:

```text
(order_id, order_timestamp)
```

### Why there are two controls

Lakeflow resolves expected duplicates during processing. dbt independently verifies the published Silver invariant.

```text
Streaming deduplication = corrective control
dbt uniqueness test     = detective control
```

The watermark also acts as a lateness cutoff. Any order that arrives behind it is dropped, whether it is a duplicate or a valid order seen for the first time. A dropped order reaches neither `orders_silver` nor `orders_quarantine`, so dbt cannot detect it. The first load and any full refresh are exposed too: if files are read out of event-time order, a newer file can advance the watermark past older valid orders.

### Exercise

For each scenario, predict the outcome:

1. The same order arrives twice five minutes apart.
2. The same order arrives again six days later.
3. The same order arrives again eight days after the event-time watermark.
4. Two orders share an ID but have different event timestamps.

### Checkpoint

Explain why an infinite watermark would improve deduplication completeness but create an unbounded state-management problem.

## Lesson 5 — Process customer CDC with Auto CDC Type 1

### Goal

Understand how the pipeline maintains current customer state.

### Implementation

Open [`Bookstore Pipeline/transformations/3_auto_cdc.py`](Bookstore%20Pipeline/transformations/3_auto_cdc.py).

Customer events are parsed and filtered to supported operations:

```python
.filter(F.col("row_status").isin(["insert", "update"]))
```

The pipeline enriches customers with a broadcast country lookup:

```python
.join(
    F.broadcast(country_lookup_df),
    F.col("country_code") == F.col("code"),
    "inner",
)
```

Load metadata is added for downstream change detection:

```python
.withColumn("_loaded_at", F.current_timestamp())
```

Auto CDC maintains the latest customer record:

```python
dp.create_auto_cdc_flow(
    target="customers_silver",
    source="customers_bronze_cdc",
    keys=["customer_id"],
    sequence_by=F.col("row_time"),
    except_column_list=["row_status", "row_time"],
)
```

### Type 1 meaning

The latest customer version replaces the previous state. The project does not publish historical customer versions in this flow.

### Exercise

Given three updates for one customer arriving out of order, determine which row Auto CDC retains and why `sequence_by` matters.

### Checkpoint

Explain why `_loaded_at` and `row_time` represent different clocks.

## Lesson 6 — Maintain historical book prices with SCD Type 2

### Goal

Understand how the project preserves book-price history.

### Implementation

Open [`Bookstore Pipeline/transformations/4_auto_cdc.sql`](Bookstore%20Pipeline/transformations/4_auto_cdc.sql).

Only validated books enter the flow:

```sql
CREATE FLOW books_flow
AS AUTO CDC INTO books_silver
FROM stream(books_valid)
KEYS (book_id)
SEQUENCE BY updated
COLUMNS * EXCEPT (updated)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (_loaded_at);
```

`TRACK HISTORY` keeps `_loaded_at` out of version comparison, so a resent book with an unchanged title, author, and price does not open a new version.

Databricks manages two history columns:

- `__START_AT`: inclusive beginning of the version.
- `__END_AT`: exclusive end of the version; null for the current version.

dbt normalizes them in [`stg_books_history.sql`](dbt_bookstore/models/staging/stg_books_history.sql):

```sql
cast(`__START_AT` as timestamp) as valid_from,
cast(`__END_AT` as timestamp) as valid_to,
cast(`__END_AT` is null as boolean) as is_current
```

### Exercise

Create a timeline for a book priced at $10, then $12, then $15. Write the three expected validity windows.

### Checkpoint

Explain why a historical sales fact must join to SCD2 history instead of the current book row.

## Lesson 7 — Understand the dbt project structure

### Goal

Understand how dbt organizes interfaces, transformations, tests, and operational hooks.

### Implementation map

| Path | Responsibility |
|---|---|
| [`dbt_project.yml`](dbt_bookstore/dbt_project.yml) | Project defaults, schemas, tags, materializations, and hooks |
| [`models/sources.yml`](dbt_bookstore/models/sources.yml) | Silver and quarantine source contracts |
| [`models/staging/`](dbt_bookstore/models/staging/) | Typed source interfaces |
| [`models/intermediate/`](dbt_bookstore/models/intermediate/) | Reusable transformation logic |
| [`models/marts/`](dbt_bookstore/models/marts/) | Published Gold models and contracts |
| [`tests/`](dbt_bookstore/tests/) | Singular business-rule tests |
| [`macros/`](dbt_bookstore/macros/) | Audit routing and result persistence |

All data tests are configured as blocking errors:

```yaml
data_tests:
  bookstore:
    +severity: error
    +error_if: ">0"
    +warn_if: ">0"
    +store_failures: true
    +schema: "{{ var('audit_schema', 'bookstore_dbt_audit') }}"
```

### Audit-schema fix

The earlier project hardcoded the stored-failure schema. It now renders the same `audit_schema` variable used by the bundle and audit macro. This prevents failures and invocation results from being split across different schemas. Override it with `--vars`, as the bundle does: dbt cannot read the `vars:` block of `dbt_project.yml` while rendering that same file.

### Exercise

Run `dbt ls` and group the discovered nodes into sources, models, data tests, unit tests, and operations.

### Checkpoint

Explain the difference between a dbt source, model, data test, unit test, and macro.

## Lesson 8 — Build secure staging interfaces

### Goal

Understand why staging models are more than renamed source tables.

### Implemented staging models

[`stg_orders.sql`](dbt_bookstore/models/staging/stg_orders.sql):

- Casts business keys and timestamps.
- Converts the order total to `DECIMAL(18,2)`.
- Retains the nested line array.
- Exposes the order load timestamp.

[`stg_customers.sql`](dbt_bookstore/models/staging/stg_customers.sql):

- Exposes customer ID, country, and load time.
- Excludes name, email address, gender, street, and city.

[`stg_books_history.sql`](dbt_bookstore/models/staging/stg_books_history.sql):

- Normalizes managed SCD2 fields.
- Converts prices to `DECIMAL(18,2)`.
- Exposes the book-version load timestamp.

### Why it was implemented this way

- Downstream models consume stable interfaces instead of raw source layouts.
- Monetary calculations use fixed-precision decimals.
- Gold never needs access to customer contact information.
- Load lineage is available for incremental processing.

### Exercise

List every customer field in Silver, then list every customer field available to Gold. Explain each exclusion.

### Checkpoint

Explain why hiding PII in the final fact is better than merely asking analysts not to select it.

## Lesson 9 — Convert nested orders into deterministic fact rows

### Goal

Understand array explosion, fact grain, and deterministic identifiers.

### Implementation

Open [`int_order_lines.sql`](dbt_bookstore/models/intermediate/int_order_lines.sql).

`posexplode` returns both the array position and line value:

```sql
lateral view posexplode(orders.books)
exploded as order_line_position, book
```

The line key is generated from stable inputs:

```sql
sha2(
    concat_ws(
        '||',
        orders.order_id,
        cast(unix_micros(orders.order_timestamp) as string),
        cast(exploded.order_line_position as string)
    ),
    256
) as order_line_id
```

The timestamp is hashed as epoch microseconds because its string form depends on the session time zone. A string would give the same order line a different key in another time zone, and the merge would insert it twice.

### Why array position is part of the key

One order can contain the same book more than once. Using `order_id + book_id` would collapse valid repeated lines. Array position preserves the exact source grain.

### Exercise

Calculate the logical keys for an order containing the same book at positions zero and two. Explain why the hashes remain different.

### Checkpoint

State the exact grain of `fct_order_line` in one sentence.

## Lesson 10 — Select the historical price with a point-in-time join

### Goal

Understand temporal joins against SCD2 history.

### Implementation

Open [`int_order_lines_priced.sql`](dbt_bookstore/models/intermediate/int_order_lines_priced.sql).

```sql
left join {{ ref('stg_books_history') }} as books
    on lines.book_id = books.book_id
    and lines.order_timestamp >= books.valid_from
    and (books.valid_to is null or lines.order_timestamp < books.valid_to)
```

The interval is:

```text
[valid_from, valid_to)
```

Start is inclusive and end is exclusive. This prevents one timestamp from matching two adjacent versions.

The calculated subtotal is:

```sql
cast(lines.quantity * books.price as decimal(18, 2))
```

### Exercise

For a price change at midnight, determine which price applies one second before, exactly at, and one second after the boundary.

### Checkpoint

Explain how the SCD overlap test protects this join from producing duplicate fact rows.

## Lesson 11 — Build a genuinely incremental Delta fact

### Goal

Understand dbt incremental materialization, merge keys, change watermarks, and late-arriving data.

### Materialization configuration

Open [`fct_order_line.sql`](dbt_bookstore/models/marts/fct_order_line.sql).

```sql
{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='order_line_id',
        file_format='delta',
        on_schema_change='fail'
    )
}}
```

### Latest contributing change

The fact watermark is the latest load time from its three contributing records:

```sql
greatest(
    priced.order_loaded_at,
    priced.book_loaded_at,
    customers.loaded_at
) as loaded_at
```

This means:

- A new order updates the fact.
- A late book version can update historically affected lines.
- A customer update can refresh the denormalized country value.

### Incremental filter

The filter only renders when the target table already exists and the run is not a full refresh:

```sql
{% if is_incremental() %}
where loaded_at >= (
    select timestampadd(
        HOUR,
        -{{ var('incremental_reprocess_hours', 24) }},
        coalesce(max(loaded_at), timestamp('1900-01-01'))
    )
    from {{ this }}
)
or order_timestamp >= timestampadd(
    DAY,
    -{{ var('late_arriving_lookback_days', 7) }},
    current_timestamp()
)
{% endif %}
```

### Two lateness strategies

1. **Processing-time lookback:** reprocess records whose contributing source changed near the last fact watermark.
2. **Event-time lookback:** continuously reconsider recent business events for late updates and corrections.

An old order that reaches `orders_silver` still qualifies through `_loaded_at`, even when its event timestamp is older than seven days. This applies only to orders that pass the Lesson 4 watermark; an order behind it never reaches dbt.

A late book version reprices the affected lines, but `assert_order_line_subtotals` then fails unless the source subtotal already used the corrected price.

### Exercise

Predict whether each record is selected on an incremental run:

1. An order from yesterday loaded yesterday.
2. An order from two years ago loaded into `orders_silver` five minutes ago.
3. A two-year-old order whose book version changed ten minutes ago.
4. An unchanged two-year-old order.

### Checkpoint

Explain why adding `materialized='incremental'` without an `is_incremental()` filter does not reduce source transformation work.

## Lesson 12 — Build and test the daily author aggregate

### Goal

Understand aggregate grain and reconciliation.

### Implementation

Open [`agg_author_daily.sql`](dbt_bookstore/models/marts/agg_author_daily.sql).

The model groups by:

```text
(order_date, author)
```

It calculates:

- Distinct orders.
- Total units sold.
- Gross sales from calculated historical subtotals.

The Gold tests verify:

- The aggregate grain is unique.
- Units reconcile to the fact.
- Gross sales reconcile within one cent.
- Distinct order counts reconcile to the fact.

### Exercise

Manually aggregate four fact rows spanning two orders, two authors, and two dates.

### Checkpoint

Explain why counting fact rows is not necessarily the same as counting orders.

## Lesson 13 — Understand dbt data tests and unit tests

### Goal

Understand what each test category proves and when it runs.

### Data tests

The project currently discovers 58 data tests. These query real source or model data and return invalid rows.

Examples:

- `not_null` and `unique` tests.
- Source-to-customer relationships.
- Duplicate-order events.
- Accepted quarantine reasons.
- SCD2 overlap and current-version rules.
- Order and line subtotal reconciliation.
- Fact-to-aggregate reconciliation.

Singular tests return safe keys and reason codes:

```sql
select
    order_line_id as record_key,
    'LINE_SUBTOTAL_MISMATCH' as reason
from {{ ref('fct_order_line') }}
where abs(source_subtotal - calculated_subtotal) > cast(0.01 as decimal(18, 2))
```

### Unit tests

The project currently discovers four SQL unit tests using static fixtures:

1. Nested arrays, repeated books, and stable line keys.
2. Historical price boundaries and unknown books.
3. Daily author aggregation across dates.
4. Latest source-change timestamp selection for the incremental fact.

### Key distinction

```text
Unit test = does the SQL logic produce the expected result for controlled inputs?
Data test = does the real dataset satisfy its contract right now?
```

### Exercise

Choose one production data test and redesign it as a unit test. Then explain what evidence would be lost by using only the unit test.

### Checkpoint

Explain why a project needs both test categories.

## Lesson 14 — Persist safe failure evidence

### Goal

Understand how test failures and invocation results are retained for investigation.

### Stored failures

All data tests use this setting by default:

```yaml
+store_failures: true
```

Failures are stored in the configured audit schema. Singular tests store keys and reason codes, but dbt's built-in `not_null` test stores the whole failing row. The `customers_silver` `not_null` tests therefore set `store_failures: false`, which keeps customer PII out of the audit schema; their failure counts are still recorded. The custom [`generate_schema_name.sql`](dbt_bookstore/macros/generate_schema_name.sql) macro prevents dbt from prefixing the audit schema with the development target schema.

### Invocation results

Open [`persist_validation_results.sql`](dbt_bookstore/macros/persist_validation_results.sql).

The `on-run-end` hook writes:

- Invocation ID.
- dbt command.
- Node ID and resource type.
- Status and failure count.
- Execution duration.
- Generation timestamp.
- Sanitized message.

It deliberately does not persist raw adapter messages that might contain environment details.

### Validation report

Open [`Validation/DBT Validation Report.py`](Validation/DBT%20Validation%20Report.py).

The report:

- Validates widget values before using them as SQL identifiers.
- Shows the latest invocation.
- Shows failed nodes.
- Shows order freshness.
- Displays nonempty failure tables with a row limit.
- Runs even when dbt fails, then raises an error if the dbt task did not succeed.

### Exercise

Trace how a subtotal mismatch moves from a dbt test query into a stored failure table and then into the report.

### Checkpoint

Databricks derives the job result from leaf tasks. Explain why the report uses `run_if: ALL_DONE`, and why it must raise an error for the overall job to be marked failed.

## Lesson 15 — Apply a realistic source-freshness policy

### Goal

Understand why freshness thresholds must match a real delivery schedule.

### Implementation

Orders use `_loaded_at` rather than event time:

```yaml
config:
  loaded_at_field: _loaded_at
  freshness:
    warn_after: {count: 24, period: hour}
```

The public demo has no declared delivery schedule, so stale data produces a warning without blocking the job. A scheduled production target should add an error threshold derived from its actual service-level agreement.

Customer and book freshness is not enforced because those event-driven dimensions may legitimately receive no changes during a batch.

### Exercise

Design freshness thresholds for hourly, daily, and weekly source deliveries. Explain when a warning should become an error.

### Checkpoint

Explain why `order_timestamp` would be the wrong field for measuring ingestion freshness.

## Lesson 16 — Orchestrate the workflow with a Databricks bundle

### Goal

Understand how source-controlled YAML creates the pipeline and job graph.

### Bundle variables

Open [`databricks.yml`](databricks.yml).

The bundle parameterizes:

- Catalog.
- Silver source schema.
- Gold target schema.
- Audit schema.
- SQL warehouse ID.

### Pipeline resource

Open [`resources/bookstore.pipeline.yml`](resources/bookstore.pipeline.yml).

It configures:

- Serverless Lakeflow execution.
- Unity Catalog target.
- Dataset volume path.
- Python and SQL transformation libraries.

### Job resource

Open [`resources/bookstore.job.yml`](resources/bookstore.job.yml).

The task graph is:

```text
refresh_silver_pipeline
    → strict_dbt_validation
    → validation_report (ALL_DONE)
```

The dbt task executes:

```text
dbt deps
dbt parse
dbt source freshness
dbt test for Silver and quarantine sources
dbt build for Gold validation
```

### Exercise

Follow `audit_schema` from the bundle variable into the dbt command, dbt test schema, audit macro, and report widget.

### Checkpoint

Explain the difference between a Databricks pipeline resource and a Databricks job task.

## Lesson 17 — Validate changes with GitHub Actions

### Goal

Understand what can be verified publicly without Databricks credentials.

### Implementation

Open [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

On pull requests and pushes to `main`, CI performs:

- Python syntax compilation.
- dbt dependency resolution.
- Strict dbt parsing without partial parsing.
- dbt unit-test discovery.
- Databricks bundle JSON-schema validation.
- YAML syntax validation.
- Gitleaks secret scanning of the commits in the pull request or push.

The workflow uses placeholder connection values only for dbt profile parsing. It does not connect to a workspace or execute SQL models.

### What CI proves

- Jinja, YAML, dbt resources, and Python syntax are structurally valid.
- Expected unit tests remain discoverable.
- Bundle files conform to the Databricks schema.
- The scanned commits contain no known credential patterns.

### What CI does not prove

- A workspace can deploy the bundle.
- SQL executes successfully on Databricks.
- Streaming state survives restart.
- Delta tables remain idempotent after replay.

### Exercise

For every CI step, name one defect it catches and one defect it cannot catch.

### Checkpoint

Explain why static CI and a live integration run are complementary rather than interchangeable.

## Lesson 18 — Perform the live Databricks acceptance run

### Goal

Convert static confidence into runtime evidence.

### Prerequisites

- Databricks workspace access.
- Unity Catalog privileges.
- A serverless or pro SQL warehouse.
- Permission to create the source, Gold, and audit schemas.
- Sample dataset staged in the configured volume.

### Deployment

```bash
databricks bundle validate --var warehouse_id=<warehouse-id>
databricks bundle deploy --var warehouse_id=<warehouse-id>
databricks bundle run bookstore_strict_validation --var warehouse_id=<warehouse-id>
```

### Acceptance scenarios

Run each scenario in an isolated development schema:

1. Clean data completes successfully.
2. An invalid order appears in quarantine with the expected reason.
3. An invalid book never enters SCD2 history.
4. A repeated order does not create another Silver event.
5. An SCD2 overlap causes source validation to fail.
6. A subtotal mismatch stores safe failure evidence and fails Gold validation.
7. Running the same build twice preserves fact keys and row counts.
8. A late order inside the seven-day watermark is merged into Gold; an order behind the watermark is absent from Silver and quarantine.
9. A late book-price change updates only the historically affected order lines, and the subtotal test fails unless their source subtotals already used the new price.
10. The report displays both successful and failed invocations.

### Evidence to save

- Sanitized job task results.
- Row counts for Bronze, Silver, quarantine, and Gold.
- dbt test summary.
- Replay row-count comparison.
- Validation report screenshots without workspace identifiers.
- Runtime and data-volume measurements.

### Checkpoint

Do not claim measured performance, replay reliability, or recovery behavior on a resume until this lesson has been completed and evidence has been saved.

## Lesson 19 — Interview and resume capstone

### Goal

Explain the project as an engineering system rather than a list of tools.

### Thirty-second explanation

> I built a Databricks lakehouse pipeline for bookstore events. Auto Loader and Structured Streaming ingest raw files into Delta Bronze storage. Lakeflow validates and quarantines invalid records, deduplicates orders with event-time watermarks, and uses Auto CDC for current customer state and SCD Type 2 book history. dbt then enforces Silver contracts, performs point-in-time price joins, and builds an incremental order-line fact and daily author metrics. Silver test failures block Gold, and Gold test failures stop downstream models and fail the job. The workflow is deployed through a Databricks bundle and statically validated with GitHub Actions.

### Five-minute explanation structure

1. State the business problem and output tables.
2. Walk through Bronze ingestion.
3. Explain quarantine and deduplication.
4. Contrast customer Type 1 CDC with book Type 2 history.
5. Explain the point-in-time price join.
6. Explain incremental and late-arrival handling.
7. Explain dbt test layers and auditing.
8. Explain orchestration and CI.
9. State what still requires live runtime evidence.

### Interview questions to practice

1. Why use dbt after Lakeflow already applies expectations?
2. Why store quarantine records instead of failing every invalid event?
3. How does the watermark affect duplicate handling?
4. How does a late book update change historical facts?
5. Why is the fact key based on array position?
6. What makes the fact genuinely incremental?
7. Why does the project use both processing time and event time?
8. What happens when a Silver source test fails?
9. How is PII prevented from reaching Gold?
10. What does GitHub Actions validate without workspace credentials?
11. When would a full refresh be required?
12. What runtime claims are not yet proven?

### Final mastery exercise

Without opening the repository, draw the architecture, name every published and quarantine table, state the fact and aggregate grains, explain all four dbt unit tests, and describe how one late price change reaches Gold.

## Completion checklist

- [ ] I can identify canonical and supplemental components.
- [ ] I can explain Auto Loader and Bronze storage.
- [ ] I can explain every quarantine reason category.
- [ ] I can explain watermark-based deduplication.
- [ ] I can contrast Type 1 and Type 2 CDC.
- [ ] I can write the SCD2 point-in-time join from memory.
- [ ] I can state the grain and key of `fct_order_line`.
- [ ] I can explain the incremental filter and both lookback windows.
- [ ] I can distinguish dbt data tests from unit tests.
- [ ] I can trace failure evidence into the audit report.
- [ ] I can explain the freshness policy.
- [ ] I can explain the bundle task graph.
- [ ] I can explain what CI proves and does not prove.
- [ ] I can execute the Databricks acceptance scenarios.
- [ ] I can deliver the project explanation confidently in an interview.
