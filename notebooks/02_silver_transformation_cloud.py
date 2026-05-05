# Databricks notebook source

from pyspark.sql.functions import col, round, to_timestamp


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


transformations = {
    "customers": transform_customers,
    "products": transform_products,
    "orders": transform_orders,
    "order_items": transform_order_items,
    "payments": transform_payments,
}

for table_name, transform_function in transformations.items():
    silver_df = transform_function()
    write_silver_table(silver_df, table_name)
    print(f"Silver completed: {table_name}")