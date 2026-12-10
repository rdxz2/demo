import logging

from airflow.sdk import BaseOperator
from plugins.constants.bigquery import BigQueryDataType, LoadStrategy

logger = logging.getLogger(__name__)


class GCSToBigQueryOperator(BaseOperator):
    template_fields = ('gcs_filename', 'bq_table_fqn')

    def __init__(
        self,
        gcs_filename: str,
        bq_table_fqn: str,
        cols: dict[str, BigQueryDataType],
        partition_col: str | None = None,
        cluster_cols: list[str] | None = None,
        load_strategy: LoadStrategy = LoadStrategy.OVERWRITE,
        replace: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)

        self.gcs_filename = gcs_filename
        self.bq_table_fqn = bq_table_fqn
        self.cols = cols
        self.partition_col = partition_col
        self.cluster_cols = cluster_cols or []
        self.load_strategy = load_strategy
        self.replace = replace

    def execute(self, context):
        from plugins.hooks.bigquery import BigQueryHook

        bigquery_hook = BigQueryHook()
        bigquery_hook.load_from_gcs(
            self.gcs_filename,
            self.bq_table_fqn,
            self.cols,
            self.partition_col,
            self.cluster_cols,
            self.load_strategy,
            self.replace,
        )
