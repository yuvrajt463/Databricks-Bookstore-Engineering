from pyspark import pipelines as dp
from pyspark.sql import functions as F


def parse_orders():
    json_schema = "order_id STRING, order_timestamp TIMESTAMP, customer_id STRING, quantity BIGINT, total BIGINT, books ARRAY<STRUCT<book_id STRING, quantity BIGINT, subtotal BIGINT>>"

    return (
        spark.readStream.table("bronze")
        .filter("topic = 'orders'")
        .select(F.from_json(F.col("value").cast("string"), json_schema).alias("v"))
        .select("v.*")
        .withColumn("_loaded_at", F.current_timestamp())
        .withColumn(
            "quarantine_reason",
            F.when(F.col("order_id").isNull(), F.lit("MISSING_ORDER_ID"))
            .when(F.col("order_timestamp").isNull(), F.lit("MISSING_ORDER_TIMESTAMP"))
            .when(F.col("customer_id").isNull(), F.lit("MISSING_CUSTOMER_ID"))
            .when(
                F.col("quantity").isNull() | (F.col("quantity") <= 0),
                F.lit("NON_POSITIVE_ORDER_QUANTITY"),
            )
            .when(
                F.col("total").isNull()
                | (F.col("total") < 0)
                | (F.col("total") > 100000),
                F.lit("ORDER_TOTAL_OUT_OF_RANGE"),
            )
            .when(
                F.col("order_timestamp") < F.lit("2020-01-01").cast("timestamp"),
                F.lit("ORDER_DATE_BEFORE_2020"),
            )
            .when(
                F.col("order_timestamp") > F.current_timestamp(),
                F.lit("ORDER_DATE_IN_FUTURE"),
            )
            .when(
                F.col("books").isNull() | (F.size(F.col("books")) == 0),
                F.lit("ORDER_HAS_NO_LINES"),
            )
            .when(
                F.expr("exists(books, book -> book.book_id IS NULL)"),
                F.lit("ORDER_LINE_MISSING_BOOK_ID"),
            )
            .when(
                F.expr(
                    "exists(books, book -> book.quantity IS NULL OR book.quantity <= 0)"
                ),
                F.lit("NON_POSITIVE_LINE_QUANTITY"),
            )
            .when(
                F.expr(
                    "exists(books, book -> book.subtotal IS NULL OR book.subtotal < 0)"
                ),
                F.lit("NEGATIVE_LINE_SUBTOTAL"),
            )
            .when(
                F.expr(
                    "quantity <> aggregate(books, CAST(0 AS BIGINT), "
                    "(total_quantity, book) -> total_quantity + book.quantity)"
                ),
                F.lit("ORDER_QUANTITY_DOES_NOT_MATCH_LINES"),
            ),
        )
    )


@dp.temporary_view
@dp.expect("valid_order_record", "quarantine_reason IS NULL")
def orders_parsed():
    return parse_orders()


@dp.table
def orders_silver():
    return (
        spark.readStream.table("orders_parsed")
        .filter(F.col("quarantine_reason").isNull())
        .drop("quarantine_reason")
        .withWatermark("order_timestamp", "7 days")
        .dropDuplicates(["order_id", "order_timestamp"])
    )


@dp.table
def orders_quarantine():
    return spark.readStream.table("orders_parsed").filter(
        F.col("quarantine_reason").isNotNull()
    )


def parse_books():
    schema = "book_id STRING, title STRING, author STRING, price DOUBLE, updated TIMESTAMP"

    return (
        spark.readStream.table("bronze")
        .filter("topic = 'books'")
        .select(F.from_json(F.col("value").cast("string"), schema).alias("v"))
        .select("v.*")
        .withColumn("_loaded_at", F.current_timestamp())
        .withColumn(
            "quarantine_reason",
            F.when(F.col("book_id").isNull(), F.lit("MISSING_BOOK_ID"))
            .when(F.col("title").isNull(), F.lit("MISSING_BOOK_TITLE"))
            .when(F.col("author").isNull(), F.lit("MISSING_BOOK_AUTHOR"))
            .when(F.col("price").isNull(), F.lit("MISSING_BOOK_PRICE"))
            .when(
                (F.col("price") < 0) | (F.col("price") > 100),
                F.lit("BOOK_PRICE_OUT_OF_RANGE"),
            )
            .when(F.col("updated").isNull(), F.lit("MISSING_BOOK_UPDATED_AT"))
            .when(
                F.col("updated") < F.lit("2020-01-01").cast("timestamp"),
                F.lit("BOOK_UPDATED_BEFORE_2020"),
            ),
        )
    )


@dp.temporary_view
@dp.expect("valid_book_record", "quarantine_reason IS NULL")
def books_parsed():
    return parse_books()


@dp.temporary_view
def books_valid():
    return (
        spark.readStream.table("books_parsed")
        .filter(F.col("quarantine_reason").isNull())
        .drop("quarantine_reason")
    )


@dp.table
def books_quarantine():
    return spark.readStream.table("books_parsed").filter(
        F.col("quarantine_reason").isNotNull()
    )
