# Databricks notebook source

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, round
from delta import configure_spark_with_delta_pip
import sys 
from pathlib import Path

from logger import get_logger
logger = get_logger("silver_transformation")

PROJECT_ROOT = Path.cwd()
SRC_DIR = PROJECT_ROOT / "src"

sys.path.append(str(SRC_DIR))

from config import BRONZE_PATH, SILVER_PATH

BRONZE_BASE_PATH = BRONZE_PATH
SILVER_BASE_PATH = SILVER_PATH

from delta_utils import upsert_delta_table
from spark_quality_checks import (
    check_no_nulls,
    check_not_empty,
    check_positive_values,
    check_unique_key,
)


from config import get_azure_credentials, AZURE_STORAGE_ACCOUNT

builder = (
    SparkSession.builder
    .appName("retail-silver-transformation")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# spark = SparkSession.builder.appName("retail-silver-transformation").getOrCreate()


creds = get_azure_credentials()

spark.conf.set(
    f"fs.azure.account.auth.type.{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net",
    "OAuth",
)

spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.id.{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net",
    creds["client_id"],
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.secret.{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net",
    creds["client_secret"],
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net",
    f"https://login.microsoftonline.com/{creds['tenant_id']}/oauth2/token",
)



BRONZE_BASE_PATH = "data/bronze"
SILVER_BASE_PATH = "data/silver"


def read_bronze_table(table_name: str):
    """Read a bronze Delta table."""
    return spark.read.format("delta").load(f"{BRONZE_BASE_PATH}/{table_name}")


def write_silver_table(dataframe, table_name: str, merge_key: str) -> None:
    """Write or upsert a dataframe to the silver layer as Delta."""
    upsert_delta_table(
        spark=spark,
        source_dataframe=dataframe,
        target_path=f"{SILVER_BASE_PATH}/{table_name}",
        merge_key=merge_key,
    )

def run_silver_quality_checks(dataframe, table_name: str, primary_key: str) -> None:
    """Run table-specific silver data quality checks."""
    check_not_empty(dataframe, table_name)
    check_unique_key(dataframe, primary_key, table_name)

    quality_rules = {
        "customers": {
            "not_null": ["customer_id", "email", "country"],
            "positive": [],
        },
        "products": {
            "not_null": ["product_id", "product_name", "unit_price"],
            "positive": ["unit_price"],
        },
        "orders": {
            "not_null": ["order_id", "customer_id", "order_date"],
            "positive": [],
        },
        "order_items": {
            "not_null": [
                "order_item_id",
                "order_id",
                "product_id",
                "quantity",
                "unit_price",
                "line_total",
            ],
            "positive": ["quantity", "unit_price", "line_total"],
        },
        "payments": {
            "not_null": [
                "payment_id",
                "order_id",
                "payment_method",
                "payment_status",
                "amount",
            ],
            "positive": ["amount"],
        },
    }

    rules = quality_rules[table_name]

    check_no_nulls(dataframe, rules["not_null"], table_name)

    if rules["positive"]:
        check_positive_values(dataframe, rules["positive"], table_name)

def transform_customers():
    """Clean and standardize customers table."""
    return (
        read_bronze_table("customers")
        .select(
            col("customer_id").cast("int"),
            col("first_name"),
            col("last_name"),
            col("email"),
            col("country"),
            col("city"),
            to_timestamp("created_at").alias("created_at"),
        )
        .dropDuplicates(["customer_id"])
        .filter(col("customer_id").isNotNull())
        .filter(col("email").isNotNull())
    )


def transform_products():
    """Clean and standardize products table."""
    return (
        read_bronze_table("products")
        .select(
            col("product_id").cast("int"),
            col("product_name"),
            col("category"),
            col("unit_price").cast("double"),
            to_timestamp("created_at").alias("created_at"),
        )
        .dropDuplicates(["product_id"])
        .filter(col("product_id").isNotNull())
        .filter(col("unit_price") > 0)
    )


def transform_orders():
    """Clean and standardize orders table."""
    return (
        read_bronze_table("orders")
        .select(
            col("order_id").cast("int"),
            col("customer_id").cast("int"),
            to_timestamp("order_date").alias("order_date"),
            col("order_status"),
        )
        .dropDuplicates(["order_id"])
        .filter(col("order_id").isNotNull())
        .filter(col("customer_id").isNotNull())
    )


def transform_order_items():
    """Clean and standardize order items table."""
    return (
        read_bronze_table("order_items")
        .select(
            col("order_item_id").cast("int"),
            col("order_id").cast("int"),
            col("product_id").cast("int"),
            col("quantity").cast("int"),
            col("unit_price").cast("double"),
            col("line_total").cast("double"),
        )
        .dropDuplicates(["order_item_id"])
        .filter(col("order_item_id").isNotNull())
        .filter(col("quantity") > 0)
        .filter(col("unit_price") > 0)
        .withColumn("line_total", round(col("quantity") * col("unit_price"), 2))
    )


def transform_payments():
    """Clean and standardize payments table."""
    return (
        read_bronze_table("payments")
        .select(
            col("payment_id").cast("int"),
            col("order_id").cast("int"),
            col("payment_method"),
            col("payment_status"),
            col("amount").cast("double"),
            to_timestamp("payment_date").alias("payment_date"),
        )
        .dropDuplicates(["payment_id"])
        .filter(col("payment_id").isNotNull())
        .filter(col("order_id").isNotNull())
        .filter(col("amount") > 0)
    )


def main() -> None:
    """Run silver transformations for all retail tables."""
    transformations = {
        "customers": (transform_customers, "customer_id"),
        "products": (transform_products, "product_id"),
        "orders": (transform_orders, "order_id"),
        "order_items": (transform_order_items, "order_item_id"),
        "payments": (transform_payments, "payment_id"),
    }

    logger.info("Silver transformation pipeline started.")

    for table_name, (transform_function, merge_key) in transformations.items():
        try:
            logger.info(f"Processing table: {table_name}")

            silver_df = transform_function()

            run_silver_quality_checks(
                dataframe=silver_df,
                table_name=table_name,
                primary_key=merge_key,
            )

            write_silver_table(silver_df, table_name, merge_key)

            logger.info(
                f"Silver quality checks passed and upsert completed for table: {table_name}"
            )

        except Exception as error:
            logger.exception(f"Silver transformation failed for table: {table_name}")
            raise error

    logger.info("Silver transformation pipeline completed successfully.")

if __name__ == "__main__":
    main()