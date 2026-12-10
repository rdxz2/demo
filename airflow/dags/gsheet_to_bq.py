from datetime import datetime, timedelta

from airflow.sdk import dag, task, task_group
from config.settings import GCS_BUCKET, GSHEET__TARGETS_DAILY_CC_USAGE
from plugins.operators.bigquery import GCSToBigQueryOperator
from plugins.operators.gsheet import GSheetToGCSOperator


@dag(
    dag_id='gsheet_to_bq',
    start_date=datetime(2025, 1, 1),
    schedule='0 7-22 * * *',
    catchup=False,
    max_active_runs=1,
    tags=['gsheet', 'bigquery'],
    default_args={
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
)
def gsheet_to_bq():
    @task(task_id='transform')
    def transform(gcs_filename: str, cols: dict[str, str]) -> str:
        from scripts.gsheet_transformer import transform_daily_cc_usage

        return transform_daily_cc_usage(gcs_filename=gcs_filename, cols=cols)

    @task_group
    def load_target(target: dict):
        gsheet_to_gcs = GSheetToGCSOperator(
            task_id='gsheet_to_gcs',
            id=target['gsheet']['id'],
            sheet=target['gsheet']['sheet'],
            range=target['gsheet']['range'],
            gcs_bucket=GCS_BUCKET,
        )
        transformed_file = transform(
            gcs_filename=gsheet_to_gcs.output,
            cols=target['bq_table']['cols'],
        )
        GCSToBigQueryOperator(
            task_id='gcs_to_bq',
            gcs_filename=transformed_file,
            bq_table_fqn=target['bq_table']['fqn'],
            cols=target['bq_table']['cols'],
            partition_col=target['bq_table']['partition_col'],
            cluster_cols=target['bq_table']['cluster_cols'],
            load_strategy=target['bq_table']['load_strategy'],
        )

    for target in GSHEET__TARGETS_DAILY_CC_USAGE:
        load_target.override(group_id=target['task_group_id'])(target)


gsheet_to_bq()
