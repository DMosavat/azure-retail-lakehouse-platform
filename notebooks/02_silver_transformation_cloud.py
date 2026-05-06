# Databricks notebook source

from pyspark.sql.functions import col, round, to_timestamp
from delta.tables import DeltaTable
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

spark.conf.set(
    f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net",
    "OAuth",
)

spark.conf.set(
    f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
    client_id,
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
    client_secret,
)

spark.conf.set(
    f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
)

BRONZE_BASE_PATH = f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"
SILVER_BASE_PATH = f"abfss://{container}@{storage_account}.dfs.core.windows.net/silver"


def read_bronze_table(table_name: str):
    """Read a bronze Delta table from ADLS."""
    return spark.read.format("delta").load(f"{BRONZE_BASE_PATH}/{table_name}")


def write_silver_table(dataframe, table_name: str) -> None:
    """Write a dataframe to the silver layer as Delta."""
    (
        dataframe.write
        .mode("overwrite")
        .format("delta")
        .save(f"{SILVER_BASE_PATH}/{table_name}")
    )

def delta_table_exists(path: str) -> bool:
    """Check whether a Delta table exists at the given path."""
    try:
        DeltaTable.forPath(spark, path)
        return True
    except Exception:
        return False


def upsert_silver_table(dataframe, table_name: str, merge_key: str) -> None:
    """Upsert dataframe into a Silver Delta table."""
    target_path = f"{SILVER_BASE_PATH}/{table_name}"

    if delta_table_exists(target_path):
        target_table = DeltaTable.forPath(spark, target_path)

        (
            target_table.alias("target")
            .merge(
                dataframe.alias("source"),
                f"target.{merge_key} = source.{merge_key}",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            dataframe.write
            .mode("overwrite")
            .format("delta")
            .save(target_path)
        )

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


def check_not_empty(dataframe, table_name: str) -> None:
    """Check that dataframe is not empty."""
    if dataframe.count() == 0:
        raise ValueError(f"{table_name} is empty.")


def check_unique_key(dataframe, key_column: str, table_name: str) -> None:
    """Check that primary key is unique."""
    total_count = dataframe.count()
    distinct_count = dataframe.select(key_column).distinct().count()

    if total_count != distinct_count:
        raise ValueError(
            f"{table_name}.{key_column} is not unique. "
            f"total={total_count}, distinct={distinct_count}"
        )


def check_no_nulls(dataframe, columns: list[str], table_name: str) -> None:
    """Check that required columns do not contain nulls."""
    for column_name in columns:
        null_count = dataframe.filter(col(column_name).isNull()).count()

        if null_count > 0:
            raise ValueError(
                f"{table_name}.{column_name} contains {null_count} null values."
            )


def check_positive_values(dataframe, columns: list[str], table_name: str) -> None:
    """Check that numeric columns contain positive values."""
    for column_name in columns:
        invalid_count = dataframe.filter(col(column_name) <= 0).count()

        if invalid_count > 0:
            raise ValueError(
                f"{table_name}.{column_name} contains {invalid_count} non-positive values."
            )


def run_silver_quality_checks(dataframe, table_name: str, primary_key: str) -> None:
    """Run Silver data quality checks."""
    rules = {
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

    check_not_empty(dataframe, table_name)
    check_unique_key(dataframe, primary_key, table_name)
    check_no_nulls(dataframe, rules[table_name]["not_null"], table_name)

    if rules[table_name]["positive"]:
        check_positive_values(dataframe, rules[table_name]["positive"], table_name)

transformations = {
    "customers": (transform_customers, "customer_id"),
    "products": (transform_products, "product_id"),
    "orders": (transform_orders, "order_id"),
    "order_items": (transform_order_items, "order_item_id"),
    "payments": (transform_payments, "payment_id"),
}

for table_name, (transform_function, primary_key) in transformations.items():
    silver_df = transform_function()

    run_silver_quality_checks(
        dataframe=silver_df,
        table_name=table_name,
        primary_key=primary_key,
    )

    upsert_silver_table(silver_df, table_name, primary_key)
    print(f"Silver quality checks passed and completed: {table_name}")

