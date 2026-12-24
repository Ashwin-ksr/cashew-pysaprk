from collections.abc import Sequence
from datetime import date, datetime
import logging
import pandas as pd

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window, functions as F
from cashew.models import OperationResult
from cashew.config import METADATA_XL, WAREHOUSE_DIR

logger = logging.getLogger(__name__)

def _clean(value) -> str:
    """Return a stripped string, treating None/NaN as empty."""
    return "" if pd.isna(value) else str(value).strip()

def _load_columns_metadata(source: str, table_name: str, column_name: str = '') -> pd.DataFrame:
    """Return the active SQLite rows of the ``columns_metadata`` metadata sheet."""
    config = pd.read_excel(
        WAREHOUSE_DIR / "metadata" / METADATA_XL, sheet_name="columns_metadata"
    )
    mask = (config["source"] == source) & (config["table_name"] == table_name) & (config["is_active"] == 1)
    if column_name.strip():
        mask &= config["column_name"] == column_name.strip()

    return config[mask]

def _load_raw_config(source: str, table_name: str = "") -> pd.DataFrame:
    """Return the active SQLite rows of the ``raw_config`` metadata sheet."""
    config = pd.read_excel(
        WAREHOUSE_DIR / "metadata" / METADATA_XL, sheet_name="raw_config"
    )
    mask = (config["source"] == source) & (config["is_active"] == 1)

    if table_name.strip():
        mask &= config["table_name"] == table_name.strip()

    return config[mask]

def _get_standard_column_name(source: str, table_name: str, raw_column_name: str) -> str | None:
    """Return the active standardized column name for a given source, table, and raw column, or None if unmapped."""
    config = pd.read_excel(
        WAREHOUSE_DIR / "metadata" / METADATA_XL, sheet_name="columns_metadata"
    )
    mask = ( 
        (config["source"] == source) 
        & (config["table_name"] == table_name)
        & (config["column_name"] == raw_column_name) 
        & (config["is_active"] == 1)
    )

    matches = config.loc[mask, "standardized_column_name"].dropna()

    if matches.empty:
        return None

    return str(matches.iloc[0])

def _standardize_columns(
    df: DataFrame,
    source: str,
    table_name: str,
) -> DataFrame:
    """Cast and rename DataFrame columns according to active column metadata."""
    metadata = _load_columns_metadata(source, table_name)
    if metadata.empty:
        raise ValueError(f"No active columns_metadata for {source}.{table_name}")

    missing_cols = set(metadata["column_name"]) - set(df.columns)
    if missing_cols:
        raise ValueError(
            f"{table_name}: columns in metadata but not in bronze: {missing_cols}"
        )

    projected_cols: list[Column] = []
    mapped_raw_cols: set[str] = set()

    for _, m in metadata.iterrows():
        raw_name = str(m["column_name"]).strip()
        std_name = _clean(m.get("standardized_column_name")) or raw_name

        dtype = str(m["cast_to_data_type"]).strip().lower()

        date_fmt = _clean(m.get("current_date_format")) or None
        tz = _clean(m.get("current_timezone")) or None

        col_expr = F.col(f"`{raw_name}`")

        if dtype == "date":
            cast_expr = F.to_date(col_expr, date_fmt) if date_fmt else F.to_date(col_expr)

        elif dtype == "timestamp":
            if date_fmt and date_fmt.lower() == "unixepoch":
                ts_expr = col_expr.cast("long").cast("timestamp")
            else: 
                ts_expr = (
                    F.to_timestamp(col_expr, date_fmt) if date_fmt else F.to_timestamp(col_expr)
                )
            cast_expr = F.to_utc_timestamp(ts_expr, tz) if tz else ts_expr

        elif dtype in ("string", "varchar", "nvarchar", "text"):
            cast_expr = col_expr.cast("string")

        elif dtype in ("bool", "boolean"):
            norm_str = F.lower(F.trim(col_expr.cast("string")))
            cast_expr = (
                F.when(norm_str.isin("1", "true", "t", "y", "yes"), F.lit(True))
                .when(norm_str.isin("0", "false", "f", "n", "no"), F.lit(False))
            )

        elif dtype.startswith("array"):
            cast_expr = F.from_json(col_expr.cast("string"), dtype)

        else:
            # int, bigint, double, float, decimal(18,2), etc.
            cast_expr = col_expr.cast(dtype)

        projected_cols.append(cast_expr.alias(std_name))
        mapped_raw_cols.add(raw_name)

    # Preserve any unmapped columns in df as-is
    for existing_col in df.columns:
        if existing_col not in mapped_raw_cols:
            projected_cols.append(F.col(f"`{existing_col}`"))

    return df.select(*projected_cols)

def load_raw_table(
    spark: SparkSession,
    table_name: str,
    watermark: str | None = None,
    watermark_fmt: str | None = None,
    last_modified_at: str | None = None,
) -> DataFrame | None:
    """Load a raw Spark table, optionally filtering rows newer than the given watermark timestamp."""
    full_table_name = f"`raw`.`{table_name}`"

    if not spark.catalog.tableExists(full_table_name):
        return None

    df = spark.table(full_table_name)

    if watermark and watermark_fmt and last_modified_at:
        if watermark_fmt.lower() == "unixepoch":
            wm_col = F.col(f"`{watermark}`").cast("long").cast("timestamp")
        else:
            wm_col = F.to_timestamp(F.col(f"`{watermark}`"), watermark_fmt)

        df = df.filter(wm_col > F.lit(last_modified_at).cast("timestamp"))

    return df

def get_tables_to_stage(
    spark: SparkSession, 
    source: str,
    table_names: str | Sequence[str] = ()
) -> list[str]:
    """Resolve the sorted list of eligible tables to stage for a given data source.

    Cross-references active tables defined in source metadata against tables
    currently present in the `raw` Spark catalog, optionally filtering by a
    specific subset of requested table names.

    Args:
        spark: Active SparkSession used to query the `raw` database catalog.
        source: Identifier of the data source used to load active table metadata.
        table_names: Optional table name or sequence of table names to restrict
            staging to. Defaults to an empty tuple, which evaluates all active
            tables in the source metadata.

    Returns:
        A sorted list of table names that are active in metadata, exist in the
        `raw` catalog, and match `table_names` if specified.
    """

    if isinstance(table_names, str):
        requested: set[str] = {t for t in [table_names.strip()] if t}
    else:
        requested: set[str] = {t.strip() for t in table_names if t.strip()}

    # gets the set of all active tables from metadata
    metadata_tables = set(_load_raw_config(source)["table_name"].to_list())
    # list of tables in raw
    raw_tables: set[str] = {table.name for table in spark.catalog.listTables(dbName="raw")}

    if requested:
        missing_in_metadata = sorted(requested - metadata_tables)
        missing_in_raw = sorted(requested - raw_tables)

        if missing_in_metadata:
            logger.warning(
                "Requested tables missing from metadata for source '%s': %s",
                source,
                missing_in_metadata,
            )
        if missing_in_raw:
            logger.warning(
                "Requested tables missing from 'raw' catalog for source '%s': %s",
                source,
                missing_in_raw,
            )

        eligible_tables = requested & metadata_tables & raw_tables
    else:
        missing_in_raw = sorted(metadata_tables - raw_tables)
        untracked_in_raw = sorted(raw_tables - metadata_tables)

        if missing_in_raw:
            logger.warning(
                "Metadata tables missing from 'raw' catalog for source '%s': %s",
                source,
                missing_in_raw,
            )
        if untracked_in_raw:
            logger.info(
                "Tables in 'raw' catalog not tracked in metadata for source '%s': %s",
                source,
                untracked_in_raw,
            )

        eligible_tables = metadata_tables & raw_tables

    final_table_list = sorted(eligible_tables)

    if not final_table_list:
        logger.warning(
            "No valid tables found to stage for source '%s' (requested=%s, metadata_count=%d, raw_count=%d)",
            source,
            sorted(requested),
            len(metadata_tables),
            len(raw_tables),
        )
    else:
        logger.info(
            "Resolved %d table(s) to stage for source '%s': %s",
            len(final_table_list),
            source,
            final_table_list,
        )

    return final_table_list

def get_last_modified_date(
    spark: SparkSession,
    table_name: str,
    watermark: str = "last_modified_at",
) -> str:
    """Fetch the latest watermark timestamp from a staging table as an ISO string.

    Queries ``staging.<table_name>``, casts ``watermark`` to a timestamp,
    computes its maximum value, and returns it formatted as an ISO-8601
    string. Returns an empty string when the table is empty or all watermark
    values are null.

    Args:
        spark: Active SparkSession used to query the staging table.
        table_name: Name of the table inside the ``staging`` schema.
        watermark: Column name used as the incremental watermark. Defaults to
            ``"last_modified_at"``.

    Returns:
        An ISO-8601 formatted timestamp string, or ``""`` if no watermark
        value is present.
    """
    raw_val = (
        spark.table(f"`staging`.`{table_name}`")
        .select(
            F.max(F.col(f"`{watermark}`").cast("timestamp")).alias("max_ts")
        )
        .collect()[0]["max_ts"]
    )

    if raw_val is None:
        return ""
    if isinstance(raw_val, datetime):
        return raw_val.isoformat()

    # fall back
    return datetime.fromisoformat(str(raw_val)).isoformat()

def merge_to_staging(
    spark: SparkSession,
    source: str,
    table_name: str,
    last_modifed_at: str | None = None,
) -> OperationResult:
    """Load raw data into a Delta staging table via full overwrite or incremental merge.

    Reads table metadata for ``(source, table_name)``, loads data from the
    ``raw`` schema (optionally filtered by ``watermark`` after
    ``last_modifed_at``), deduplicates incremental batches by primary key,
    and either overwrites or merges into ``staging.<table_name>``.

    Args:
        spark: Active SparkSession configured with Delta Lake support.
        source: Source system identifier used to look up table metadata.
        table_name: Target table name in the ``raw`` and ``staging`` schemas.
        last_modifed_at: Exclusive upper-bound watermark cutoff (typically an
            ISO-8601 timestamp string). When empty, incremental filtering is
            skipped.

    Returns:
        An ``OperationResult`` indicating whether the load/merge succeeded, a
        diagnostic ``message`` or ``error`` on failure, and ``rows_processed``
        for successful runs.
    """

    table_cfg = _load_raw_config(source, table_name)
    if len(table_cfg) != 1:
        msg = (
            f"Expected exactly 1 active config row for source={source!r}, "
            f"table={table_name!r}, found {len(table_cfg)}."
        )
        return OperationResult(success=False, message=msg, error=ValueError(msg))

    row = table_cfg.iloc[0]
    primary_keys = [k.strip() for k in _clean(row["primary_key"]).split("|") if k.strip()]
    watermark = _clean(row["last_modified_column"])
    watermark_fmt = _clean(row["lmc_date_format"])
    refresh_type = _clean(row["refresh_type"]).lower()

    if watermark and watermark_fmt and last_modifed_at:
        df = load_raw_table(spark, table_name, watermark, watermark_fmt, last_modifed_at)
    else:
        df = load_raw_table(spark, table_name)

    if df is None:
        msg = (
            f"Table not found in `raw` schema, "
            f"table={table_name!r}, source={source!r}."
        )
        return OperationResult(success=False, message=msg, error=ValueError(msg))

    schema_name = "staging"
    staging_table_name = f"`{schema_name}`.`{table_name}`"

    if not spark.catalog.databaseExists(schema_name):
        logger.info("Schema %s not found; creating it", schema_name)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{schema_name}`")

    if refresh_type == "full" or not spark.catalog.tableExists(staging_table_name):
        df = _standardize_columns(df, source, table_name).cache()
        row_count = df.count()
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(staging_table_name)
        )
        df.unpersist()
        logger.info("%s: full load complete (%d rows)", staging_table_name, row_count)
        return OperationResult(success=True, rows_processed=row_count)

    w = Window.partitionBy(*[F.col(f"`{pk}`") for pk in primary_keys]).orderBy(
        F.col(f"`{watermark}`").desc()
    )
    deduped_df = (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    standardized_df = _standardize_columns(deduped_df, source, table_name).cache()
    
    row_count = standardized_df.count()
    if row_count == 0:
        standardized_df.unpersist()
        logger.info("%s: no new/changed rows", staging_table_name)
        return OperationResult(success=True, rows_processed=0)
    
    std_primary_keys = (_get_standard_column_name(source, table_name, pk) or pk for pk in primary_keys)
    merge_cond = " AND ".join(f"target.`{pk}` = source.`{pk}`" for pk in std_primary_keys)

    std_watermark = _get_standard_column_name(source, table_name, watermark) or watermark
    update_cond = (
        f"source.`{std_watermark}` > target.`{std_watermark}`"
        if watermark and std_watermark
        else None
    )

    delta_table = DeltaTable.forName(spark, staging_table_name)
    merge_builder = delta_table.alias("target").merge(
        standardized_df.alias("source"), merge_cond
    )
    if update_cond:
        merge_builder = merge_builder.whenMatchedUpdateAll(condition=update_cond)
    else:
        merge_builder = merge_builder.whenMatchedUpdateAll()

    merge_builder.whenNotMatchedInsertAll().execute()
    standardized_df.unpersist()

    rows_processed = row_count
    try:
        metrics = delta_table.history(1).select("operationMetrics").collect()[0][0] or {}
        inserted = int(metrics.get("numTargetRowsInserted", 0))
        updated = int(metrics.get("numTargetRowsUpdated", 0))
        if inserted or updated:
            rows_processed = inserted + updated
    except Exception:
        pass

    logger.info("%s: merge complete (%d rows processed)", staging_table_name, rows_processed)
    return OperationResult(success=True, rows_processed=rows_processed)