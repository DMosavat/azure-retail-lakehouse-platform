import pandas as pd


def check_not_empty(dataframe: pd.DataFrame, table_name: str) -> None:
    """Validate that a dataframe is not empty."""
    if dataframe.empty:
        raise ValueError(f"{table_name} is empty.")


def check_required_columns(
    dataframe: pd.DataFrame,
    required_columns: list[str],
    table_name: str,
) -> None:
    """Validate that all required columns exist in a dataframe."""
    missing_columns = set(required_columns) - set(dataframe.columns)

    if missing_columns:
        raise ValueError(
            f"{table_name} is missing required columns: {missing_columns}"
        )


def check_unique_key(
    dataframe: pd.DataFrame,
    key_column: str,
    table_name: str,
) -> None:
    """Validate that a key column is unique."""
    if dataframe[key_column].duplicated().any():
        raise ValueError(f"{table_name}.{key_column} contains duplicate values.")


def check_no_nulls(
    dataframe: pd.DataFrame,
    columns: list[str],
    table_name: str,
) -> None:
    """Validate that selected columns do not contain null values."""
    null_columns = [
        column
        for column in columns
        if dataframe[column].isnull().any()
    ]

    if null_columns:
        raise ValueError(
            f"{table_name} contains null values in columns: {null_columns}"
        )


def check_positive_values(
    dataframe: pd.DataFrame,
    columns: list[str],
    table_name: str,
) -> None:
    """Validate that selected numeric columns contain only positive values."""
    invalid_columns = [
        column
        for column in columns
        if (dataframe[column] <= 0).any()
    ]

    if invalid_columns:
        raise ValueError(
            f"{table_name} contains non-positive values in columns: {invalid_columns}"
        )