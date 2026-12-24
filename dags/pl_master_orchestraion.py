from datetime import datetime

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag


@dag(
    dag_id="master_orchestration",
    schedule=None,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    params={"source": "sqlite", "full_refresh": False, "table_names": []},
    # keeps bools and lists as real types in conf (otherwise False becomes "False", which is truthy)
    render_template_as_native_obj=True,
    default_args={"retries": 0},
    tags=["orchestration"],
)
def master_orchestration():

    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingestion",
        trigger_dag_id="ingestion",
        conf={
            "full_refresh": "{{ params.full_refresh }}",
            "table_names": "{{ params.table_names }}",
        },
        wait_for_completion=True,
        poke_interval=30,
    )

    trigger_staging = TriggerDagRunOperator(
        task_id="trigger_staging",
        trigger_dag_id="staging",
        conf={
            "source": "{{ params.source }}",
            "full_refresh": "{{ params.full_refresh }}",
            "table_names": "{{ params.table_names }}",
        },
        wait_for_completion=True,
        poke_interval=30,
    )

    trigger_ingestion >> trigger_staging


master_orchestration()