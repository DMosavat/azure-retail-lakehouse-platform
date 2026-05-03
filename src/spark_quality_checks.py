from pyspark.sql.functions import col


def check_not_empty(dataframe, table_name: str) -> None:
    """Check that a Spark dataframe is not empty."""
    if dataframe.count() == 0:
        raise ValueError(f"{table_name} is empty.")


def check_no_nulls(dataframe, columns: list[str], table_name: str) -> None:
    """Check that selected columns do not contain null values."""
    for column in columns:
        null_count = dataframe.filter(col(column).isNull()).count()

        if null_count > 0:
            raise ValueError(
                f"{table_name}.{column} contains {null_count} null values."
            )


def check_unique_key(dataframe, key_column: str, table_name: str) -> None:
    """Check that a key column contains unique values."""
    total_count = dataframe.count()
    distinct_count = dataframe.select(key_column).distinct().count()

    if total_count != distinct_count:
        raise ValueError(
            f"{table_name}.{key_column} is not unique. "
            f"total={total_count}, distinct={distinct_count}"
        )


def check_positive_values(dataframe, columns: list[str], table_name: str) -> None:
    """Check that selected numeric columns contain positive values."""
    for column in columns:
        invalid_count = dataframe.filter(col(column) <= 0).count()

        if invalid_count > 0:
            raise ValueError(
                f"{table_name}.{column} contains {invalid_count} non-positive values."
            )