# Databricks notebook source

from pyspark.sql.functions import col, count, countDistinct, date_format, lit, round, sum, to_date
from datetime import datetime
import uuid

pipeline_run_id = str(uuid.uuid4())
run_started_at = datetime.utcnow().isoformat()

print(f"Pipeline run id: {pipeline_run_id}")
print(f"Run started at UTC: {run_started_at}")

dbutils.widgets.text("processing_date", "")
processing_date = dbutils.widgets.get("processing_date")

print(f"Processing date: {processing_date}")

storage_account = "stretaildataplatformdev"
container = "retail"
scope_name = "kv-retail-scope"

client_id = dbutils.secrets.get(scope_name, "azure-client-id")
client_secret = dbutils.secrets.get(scope_name, "azure-client-secret")
tenant_id = dbutils.secrets.get(scope_name, "azure-tenant-id")

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)
spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", client_secret)
spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
)

SILVER_BASE_PATH = f"abfss://{container}@{storage_account}.dfs.core.windows.net/silver"
GOLD_BASE_PATH = f"abfss://{container}@{storage_account}.dfs.core.windows.net/gold"


def read_silver_table(table_name: str):
    """Read a Silver Delta table from ADLS."""
    return spark.read.format("delta").load(f"{SILVER_BASE_PATH}/{table_name}")


def write_gold_table(dataframe, table_name: str, partition_columns: list[str] | None = None) -> None:
    """Write a dataframe to the Gold layer as Delta."""
    write_mode = "append" if table_name == "pipeline_run_log" else "overwrite"

    writer = (
        dataframe.write
        .mode(write_mode)
        .format("delta")
    )

    if partition_columns:
        writer = writer.partitionBy(*partition_columns)

    writer.save(f"{GOLD_BASE_PATH}/{table_name}")


customers = read_silver_table("customers")
products = read_silver_table("products")
orders = read_silver_table("orders")
order_items = read_silver_table("order_items")
payments = read_silver_table("payments")

# KPI tables
daily_revenue = (
    orders
    .join(payments, "order_id")
    .filter(col("order_status") == "completed")
    .filter(col("payment_status") == "paid")
    .groupBy(date_format(col("order_date"), "yyyy-MM-dd").alias("order_date"))
    .agg(
        round(sum("amount"), 2).alias("total_revenue"),
        countDistinct("order_id").alias("total_orders"),
    )
    .orderBy("order_date")
)

revenue_by_category = (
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

revenue_by_country = (
    orders
    .join(payments, "order_id")
    .join(customers, "customer_id")
    .filter(col("order_status") == "completed")
    .filter(col("payment_status") == "paid")
    .groupBy("country")
    .agg(
        round(sum("amount"), 2).alias("total_revenue"),
        countDistinct("order_id").alias("total_orders"),
    )
    .orderBy(col("total_revenue").desc())
)

payment_method_summary = (
    payments
    .groupBy("payment_method", "payment_status")
    .agg(
        count("payment_id").alias("payment_count"),
        round(sum("amount"), 2).alias("total_amount"),
    )
)

# Star schema
dim_customers = (
    customers
    .select(
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "country",
        "city",
        to_date("created_at").alias("customer_created_date"),
    )
)

dim_products = (
    products
    .select(
        "product_id",
        "product_name",
        "category",
        "unit_price",
        to_date("created_at").alias("product_created_date"),
    )
)

fact_orders = (
    orders
    .select(
        "order_id",
        "customer_id",
        to_date("order_date").alias("order_date"),
        "order_status",
    )
)

fact_order_items = (
    order_items
    .select(
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
        "line_total",
    )
)

fact_payments = (
    payments
    .select(
        "payment_id",
        "order_id",
        "payment_method",
        "payment_status",
        "amount",
        to_date("payment_date").alias("payment_date"),
    )
)

def check_not_empty(dataframe, table_name: str) -> None:
    """Check that dataframe is not empty."""
    if dataframe.count() == 0:
        raise ValueError(f"{table_name} is empty.")


def check_no_negative_values(dataframe, columns: list[str], table_name: str) -> None:
    """Check that selected numeric columns are not negative."""
    for column_name in columns:
        invalid_count = dataframe.filter(col(column_name) < 0).count()

        if invalid_count > 0:
            raise ValueError(
                f"{table_name}.{column_name} contains {invalid_count} negative values."
            )


def run_gold_quality_checks(dataframe, table_name: str) -> None:
    """Run Gold data quality checks."""
    numeric_rules = {
        "daily_revenue": ["total_revenue", "total_orders"],
        "revenue_by_category": ["total_revenue", "total_orders"],
        "revenue_by_country": ["total_revenue", "total_orders"],
        "payment_method_summary": ["payment_count", "total_amount"],
        "fact_order_items": ["quantity", "unit_price", "line_total"],
        "fact_payments": ["amount"],
    }

    check_not_empty(dataframe, table_name)

    if table_name in numeric_rules:
        check_no_negative_values(dataframe, numeric_rules[table_name], table_name)

pipeline_run_log = spark.createDataFrame(
    [
        {
            "pipeline_run_id": pipeline_run_id,
            "processing_date": processing_date,
            "run_started_at": run_started_at,
            "run_completed_at": datetime.utcnow().isoformat(),
            "status": "completed",
            "layer": "gold",
        }
    ]
)

gold_tables = {
    "daily_revenue": (daily_revenue, ["order_date"]),
    "revenue_by_category": (revenue_by_category, []),
    "revenue_by_country": (revenue_by_country, []),
    "payment_method_summary": (payment_method_summary, []),
    "dim_customers": (dim_customers, []),
    "dim_products": (dim_products, []),
    "fact_orders": (fact_orders, ["order_date"]),
    "fact_order_items": (fact_order_items, []),
    "fact_payments": (fact_payments, ["payment_date"]),
    "pipeline_run_log": (pipeline_run_log, []),
}

for table_name, (dataframe, partition_columns) in gold_tables.items():
    run_gold_quality_checks(dataframe, table_name)

    write_gold_table(
        dataframe=dataframe,
        table_name=table_name,
        partition_columns=partition_columns,
    )

    print(f"Gold quality checks passed and completed: {table_name}")