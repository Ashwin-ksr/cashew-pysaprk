import logging
from datetime import datetime

from airflow.sdk import dag, task, task_group, get_current_context
from airflow.sdk.exceptions import AirflowException

logger = logging.getLogger(__name__)

SOURCE = "sqlite"


@dag(
    dag_id="staging",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3, # this pc can't handle many
    params={"source": SOURCE, "full_refresh": False, "table_names": []},
    default_args={"retries": 0},
    tags=["silver", "staging"],
)
def staging():

    @task
    def resolve_tables() -> list[str]:
        from cashew import stage
        from cashew.spark import create_spark_session

        params = get_current_context().get("params", {})
        spark = create_spark_session()
        try:
            tables = stage.get_tables_to_stage(
                spark,
                source=params.get("source", SOURCE),
                table_names=params.get("table_names", []),
            )
        finally:
            spark.stop()
        logger.info("Tables to stage: %s", tables)
        return tables

    @task_group
    def stage_table(table: str):

        @task(max_active_tis_per_dag=1)
        def get_watermark(table: str) -> str:
            from cashew import stage
            from cashew.spark import create_spark_session

            params = get_current_context().get("params", {})
            source = params.get("source", SOURCE)

            # full refresh -> ignore the watermark and reload everything
            if params.get("full_refresh", False):
                return ""

            spark = create_spark_session()
            try:
                # first run: staging table doesn't exist yet
                if not spark.catalog.tableExists(f"`staging`.`{table}`"):
                    return ""

                table_cfg = stage._load_raw_config(source, table)
                if table_cfg.empty:
                    return ""
                
                raw_watermark = stage._clean(table_cfg.iloc[0]["last_modified_column"])
                if not raw_watermark:
                    return ""

                # staging holds the standardized column name, not the raw one
                std_wm = stage._get_standard_column_name(source, table, raw_watermark) or raw_watermark
                return stage.get_last_modified_date(spark, table, watermark=std_wm)
            finally:
                spark.stop()

        @task(max_active_tis_per_dag=1)
        def merge(table: str, last_modified_at: str) -> int:
            from cashew import stage
            from cashew.spark import create_spark_session

            params = get_current_context().get("params", {})
            spark = create_spark_session()
            try:
                result = stage.merge_to_staging(
                    spark,
                    source=params.get("source", SOURCE),
                    table_name=table,
                    last_modifed_at=last_modified_at or None,  # (sic) matches your param name
                )
            finally:
                spark.stop()

            if not result.success:
                raise AirflowException(
                    f"{table}: staging merge failed: {result.message or result.error}"
                )
            logger.info("%s: %s rows processed", table, result.rows_processed)
            return result.rows_processed

        merge(table, get_watermark(table))

    # wiring
    tables = resolve_tables()
    stage_table.expand(table=tables)


staging()