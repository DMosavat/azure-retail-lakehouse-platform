# Databricks notebook source

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, date_format, round, sum,countDistinct 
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
logger = get_logger("gold_aggregations")

from config import get_azure_credentials, AZURE_STORAGE_ACCOUNT


builder = (
    SparkSession.builder
    .appName("retail-gold-aggregations")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# spark = SparkSession.builder.appName("retail-gold-aggregations").getOrCreate()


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


def build_daily_revenue():
    """Build daily revenue metrics."""
    orders = read_silver_table("orders")
    payments = read_silver_table("payments")

    return (
        orders
        .join(payments, "order_id")
        .filter(col("order_status") == "completed")
        .filter(col("payment_status") == "paid")
        .groupBy(date_format(col("order_date"), "yyyy-MM-dd").alias("order_date"))
        .agg(
            round(sum("amount"), 2).alias("total_revenue"),
            count("order_id").alias("total_orders"),
        )
        .orderBy("order_date")
    )


def build_revenue_by_category():
    """Build revenue metrics by product category."""
    orders = read_silver_table("orders")
    order_items = read_silver_table("order_items")
    products = read_silver_table("products")

    return (
        orders
        .join(order_items, "order_id")
        .join(products, "product_id")
        .filter(col("order_status") == "completed")
        .groupBy("category")
        .agg(
            round(sum("line_total"), 2).alias("total_revenue"),
            countDistinct("order_id").alias("total_orders"),
        )
        .orderBy(col("total_revenue").desc())
    )


def build_revenue_by_country():
    """Build revenue metrics by customer country."""
    orders = read_silver_table("orders")
    payments = read_silver_table("payments")
    customers = read_silver_table("customers")

    return (
        orders
        .join(payments, "order_id")
        .join(customers, "customer_id")
        .filter(col("order_status") == "completed")
        .filter(col("payment_status") == "paid")
        .groupBy("country")
        .agg(
            round(sum("amount"), 2).alias("total_revenue"),
            count("order_id").alias("total_orders"),
        )
        .orderBy(col("total_revenue").desc())
    )


def build_payment_method_summary():
    """Build payment method summary metrics."""
    payments = read_silver_table("payments")

    return (
        payments
        .groupBy("payment_method", "payment_status")
        .agg(
            count("payment_id").alias("payment_count"),
            round(sum("amount"), 2).alias("total_amount"),
        )
        .orderBy("payment_method", "payment_status")
    )


def main() -> None:
    """Run all gold aggregations."""
    gold_tables = {
        "daily_revenue": build_daily_revenue,
        "revenue_by_category": build_revenue_by_category,
        "revenue_by_country": build_revenue_by_country,
        "payment_method_summary": build_payment_method_summary,
    }


    for table_name, build_function in gold_tables.items():
        gold_df = build_function()
        write_gold_table(gold_df, table_name)
        logger.info(f"Gold table created: {table_name}")
        

if __name__ == "__main__":
    main()