# Databricks notebook source

from pyspark.sql.functions import (
    col,
    current_timestamp,
    date_format,
    lit,
    month,
    to_timestamp,
    year,
    split,
)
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

RAW_BASE_PATH = f"abfss://{container}@{storage_account}.dfs.core.windows.net/raw"
BRONZE_BASE_PATH = f"abfss://{container}@{storage_account}.dfs.core.windows.net/bronze"

TABLES = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
]


def read_raw_table(table_name: str):
    """Read a raw CSV table from ADLS."""
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{RAW_BASE_PATH}/{table_name}.csv")
    )


def add_bronze_metadata(dataframe, source_table: str):
    """Add bronze metadata columns."""
    dataframe = (
        dataframe
        .withColumn("source_table", lit(source_table))
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("pipeline_run_id", lit(pipeline_run_id))
        .withColumn("run_started_at", lit(run_started_at))
    )

    if source_table == "orders":
        dataframe = dataframe.withColumn(
            "event_timestamp",
            to_timestamp(col("order_date")),
        )
    elif source_table == "payments":
        dataframe = dataframe.withColumn(
            "event_timestamp",
            to_timestamp(col("payment_date")),
        )
    else:
        dataframe = dataframe.withColumn("event_timestamp", current_timestamp())

    return (
        dataframe
        .withColumn("year", year(col("event_timestamp")))
        .withColumn("month", month(col("event_timestamp")))
        .withColumn("day", dayofmonth(col("event_timestamp")))
    )


def write_bronze_table(dataframe, table_name: str) -> None:
    """Append dataframe to ADLS bronze layer as Delta."""
    (
        dataframe.write
        .mode("append")
        .partitionBy("year", "month", "day")
        .format("delta")
        .save(f"{BRONZE_BASE_PATH}/{table_name}")
    )

def path_exists(path: str) -> bool:
    """Check whether a DBFS or ADLS path exists."""
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False


def delete_bronze_partition(table_name: str, processing_date: str) -> None:
    """Delete existing bronze partition for a given processing date."""
    if not processing_date:
        return

    year_value, month_value, day_value = processing_date.split("-")

    partition_path = (
        f"{BRONZE_BASE_PATH}/{table_name}/"
        f"year={int(year_value)}/month={int(month_value)}/day={int(day_value)}"
    )

    if path_exists(partition_path):
        dbutils.fs.rm(partition_path, recurse=True)
        print(f"Deleted existing partition: {partition_path}")


INCREMENTAL_TABLES = ["orders", "payments"]

for table in TABLES:
    raw_df = read_raw_table(table)
    bronze_df = add_bronze_metadata(raw_df, table)

    if processing_date and table in INCREMENTAL_TABLES:
        bronze_df = bronze_df.filter(
            date_format(col("event_timestamp"), "yyyy-MM-dd") == processing_date
        )
        delete_bronze_partition(table, processing_date)

    write_bronze_table(bronze_df, table)
    print(f"Bronze completed: {table}")