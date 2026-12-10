from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, task, task_group
from config.settings import CDC__MERGER_TARGET_CONN_IDS


@dag(
    dag_id='cdc_merger',
    start_date=datetime(2025, 1, 1),
    schedule='0 7 * * *',
    catchup=False,
    max_active_runs=1,
    tags=['cdc'],
    default_args={
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    params={
        'cutoff_ts': Param(
            default=None,
            type=['null', 'string'],
            description='Optional ISO-8601 UTC cutoff timestamp override',
        ),
    },
)
def cdc_merger():
    @task(task_id='merge')
    def merge_task(conn_id: str, data_interval_end=None, logical_date=None, params=None):
        from scripts.cdc.merger import merge

        override = (params or {}).get('cutoff_ts')
        if override:
            cutoff_ts = datetime.fromisoformat(override).astimezone(UTC)
        else:
            ref_ts = (data_interval_end or logical_date).astimezone(UTC)
            cutoff_ts = ref_ts.replace(hour=0, minute=0, second=0, microsecond=0)

        merge(conn_id=conn_id, cutoff_ts=cutoff_ts)

    @task(task_id='validate_log')
    def validate_log_task(conn_id: str):
        from scripts.cdc.validator_log import validate_log

        validate_log(conn_id=conn_id)

    @task_group
    def merge_target(conn_id: str):
        merge_task(conn_id) >> validate_log_task(conn_id)

    for conn_id in CDC__MERGER_TARGET_CONN_IDS:
        merge_target.override(group_id=conn_id)(conn_id)


cdc_merger()
