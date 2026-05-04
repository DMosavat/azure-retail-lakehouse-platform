# Databricks notebook source

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, round

from delta import configure_spark_with_delta_pip

import sys
from pathlib import Path

PROJECT_ROOT = Path.cwd()
SRC_DIR = PROJECT_ROOT / "src"

sys.path.append(str(SRC_DIR))

from config import GOLD_PATH, SILVER_PATH

SILVER_BASE_PATH = SILVER_PATH
GOLD_BASE_PATH = GOLD_PATH

from logger import get_logger
logger = get_logger("gold_star_schema")

from config import get_azure_credentials, AZURE_STORAGE_ACCOUNT

builder = (
    SparkSession.builder
    .appName("retail-gold-star-schema")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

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

# spark = SparkSession.builder.appName("retail-gold-star-schema").getOrCreate()


SILVER_BASE_PATH = "data/silver"
GOLD_BASE_PATH = "data/gold"


def read_silver_table(table_name: str):
    """Read a silver Delta table."""
    return spark.read.format("delta").load(f"{SILVER_BASE_PATH}/{table_name}")


def write_gold_table(dataframe, table_name: str) -> None:
    """Write a dataframe to the gold layer as Delta."""
    (
        dataframe.write
        .mode("overwrite")
        .format("delta")
        .save(f"{GOLD_BASE_PATH}/{table_name}")
    )


def build_dim_customers():
    """Build customer dimension table."""
    return (
        read_silver_table("customers")
        .select(
            col("customer_id"),
            col("first_name"),
            col("last_name"),
            col("email"),
            col("country"),
            col("city"),
            to_date("created_at").alias("customer_created_date"),
        )
    )


def build_dim_products():
    """Build product dimension table."""
    return (
        read_silver_table("products")
        .select(
            col("product_id"),
            col("product_name"),
            col("category"),
            col("unit_price"),
            to_date("created_at").alias("product_created_date"),
        )
    )


def build_fact_orders():
    """Build order fact table."""
    return (
        read_silver_table("orders")
        .select(
            col("order_id"),
            col("customer_id"),
            to_date("order_date").alias("order_date"),
            col("order_status"),
        )
    )


def build_fact_order_items():
    """Build order item fact table."""
    return (
        read_silver_table("order_items")
        .select(
            col("order_item_id"),
            col("order_id"),
            col("product_id"),
            col("quantity"),
            col("unit_price"),
            round(col("line_total"), 2).alias("line_total"),
        )
    )


def build_fact_payments():
    """Build payment fact table."""
    return (
        read_silver_table("payments")
        .select(
            col("payment_id"),
            col("order_id"),
            col("payment_method"),
            col("payment_status"),
            round(col("amount"), 2).alias("amount"),
            to_date("payment_date").alias("payment_date"),
        )
    )


def main() -> None:
    """Build all gold star schema tables."""
    gold_tables = {
        "dim_customers": build_dim_customers,
        "dim_products": build_dim_products,
        "fact_orders": build_fact_orders,
        "fact_order_items": build_fact_order_items,
        "fact_payments": build_fact_payments,
    }

    for table_name, build_function in gold_tables.items():
        dataframe = build_function()
        write_gold_table(dataframe, table_name)
        logger.info(f"Gold star schema table created: {table_name}")


if __name__ == "__main__":
    main()