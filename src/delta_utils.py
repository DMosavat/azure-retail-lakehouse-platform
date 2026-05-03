from delta.tables import DeltaTable


def delta_table_exists(spark, path: str) -> bool:
    """Check if a Delta table exists at the given path."""
    try:
        DeltaTable.forPath(spark, path)
        return True
    except Exception:
        return False


def upsert_delta_table(
    spark,
    source_dataframe,
    target_path: str,
    merge_key: str,
) -> None:
    """Upsert source data into a Delta table using a merge key."""
    if delta_table_exists(spark, target_path):
        target_table = DeltaTable.forPath(spark, target_path)

        (
            target_table.alias("target")
            .merge(
                source_dataframe.alias("source"),
                f"target.{merge_key} = source.{merge_key}",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            source_dataframe.write
            .mode("overwrite")
            .format("delta")
            .save(target_path)
        )