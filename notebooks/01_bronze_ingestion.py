# Databricks notebook source

import sys
from pathlib import Path

PROJECT_ROOT = Path.cwd()
SRC_DIR = PROJECT_ROOT / "src"

sys.path.append(str(SRC_DIR))

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    dayofmonth,
    lit,
    month,
    to_timestamp,
    year,
)

from config import RAW_PATH, BRONZE_PATH, TABLES
RAW_BASE_PATH = RAW_PATH
BRONZE_BASE_PATH = BRONZE_PATH

from logger import get_logger

logger = get_logger("bronze_ingestion")

builder = (
    SparkSession.builder
    .appName("retail-bronze-ingestion")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# spark = SparkSession.builder.appName("retail-bronze-ingestion").getOrCreate()


RAW_BASE_PATH = "data/raw"
BRONZE_BASE_PATH = "data/bronze"

TABLES = [
    "customers",
    "products",
    "orders",
    "order_items",
    "payments",
]


def read_raw_table(table_name: str):
    """Read a raw CSV table."""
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
    )

    if source_table == "orders":
        dataframe = dataframe.withColumn("event_timestamp", to_timestamp(col("order_date")))
    elif source_table == "payments":
        dataframe = dataframe.withColumn("event_timestamp", to_timestamp(col("payment_date")))
    else:
        dataframe = dataframe.withColumn("event_timestamp", current_timestamp())

    return (
        dataframe
        .withColumn("year", year(col("event_timestamp")))
        .withColumn("month", month(col("event_timestamp")))
        .withColumn("day", dayofmonth(col("event_timestamp")))
    )


def write_bronze_table(dataframe, table_name: str) -> None:
    """Write a dataframe to the bronze layer as Delta with partitioning."""
    (
        dataframe.write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .format("delta")
        .save(f"{BRONZE_BASE_PATH}/{table_name}")
    )


def process_table(table_name: str) -> None:
    """Process one table from raw to bronze."""
    raw_df = read_raw_table(table_name)
    bronze_df = add_bronze_metadata(raw_df, table_name)
    write_bronze_table(bronze_df, table_name)

    logger.info(f"Bronze ingestion completed for table: {table_name}")

def main() -> None:
    """Run bronze ingestion for all retail tables."""
    for table in TABLES:
        process_table(table)

    logger.info("Bronze ingestion pipeline completed successfully.")

if __name__ == "__main__":
    main()