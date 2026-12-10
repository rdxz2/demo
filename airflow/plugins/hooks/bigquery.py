
import logging

import humanize
from airflow.sdk import BaseHook
from config.settings import BQ_PROJECT_ID
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from plugins.constants.bigquery import BigQueryDataType, LoadStrategy

logger = logging.getLogger(__name__)


class BigQueryHook(BaseHook):
    def __init__(self, project_id: str | None = None):
        super().__init__()
        self.project_id = project_id or BQ_PROJECT_ID
        self._client: bigquery.Client | None = None

    def get_conn(self) -> bigquery.Client:
        if self._client is None:
            self._client = bigquery.Client(project=self.project_id)
        return self._client

    def close(self):
        if self._client is not None:
            self._client.close()
            self._client = None

    def execute_query(self, query: str | list[str], dry_run: bool = False) -> bigquery.QueryJob:
        client = self.get_conn()
        multistatement = isinstance(query, list)
        if multistatement:
            query = '\n'.join([x if str(x).strip().endswith(';') else x + ';' for x in query if x])
        else:
            query = query.strip()

        logger.debug(f'🔎 Query:\n{query}')
        query_job_config = bigquery.QueryJobConfig(dry_run=dry_run)
        query_job = client.query(query, job_config=query_job_config)
        query_job.result()  # Wait for query execution

        if not multistatement:
            logger.debug(f'[Job ID] {query_job.job_id}, [Processed] {humanize.naturalsize(query_job.total_bytes_processed)}, [Billed] {humanize.naturalsize(query_job.total_bytes_billed)}, [Affected] {query_job.num_dml_affected_rows or 0} row(s)')
        else:
            logger.debug(f'[Job ID] {query_job.job_id}')
            for job in client.list_jobs(parent_job=query_job.job_id):
                logger.debug(f'[Script ID] {job.job_id}, [Processed] {humanize.naturalsize(job.total_bytes_processed)}, [Billed] {humanize.naturalsize(job.total_bytes_billed)}, [Affected] {job.num_dml_affected_rows or 0} row(s)')

        return query_job

    def load_from_gcs(
        self,
        gcs_filename: str,
        bq_table_fqn: str,
        cols: dict[str, BigQueryDataType],
        partition_col: str | None = None,
        cluster_cols: list[str] | None = None,
        load_strategy: LoadStrategy = LoadStrategy.OVERWRITE,
        replace: bool = False,
    ) -> None:
        if load_strategy not in LoadStrategy:
            raise ValueError(f'Invalid load strategy: {load_strategy}')

        client = self.get_conn()
        cluster_cols = cluster_cols or []
        schema = [bigquery.SchemaField(k, v) for k, v in cols.items()]
        schema_set = {f'{col.name}-{col.field_type}' for col in schema}

        if replace:
            client.delete_table(bq_table_fqn, not_found_ok=True)
            logger.info(f'Table dropped: {bq_table_fqn}')

        try:
            bq_table = client.get_table(bq_table_fqn)

            for col in bq_table.schema:
                if f'{col.name}-{col.field_type}' not in schema_set:
                    raise ValueError(f'Existing mismatch: {col.name} ({col.field_type})')

            existing_partition = bq_table.time_partitioning.field if bq_table.time_partitioning else None
            if existing_partition != partition_col:
                raise ValueError(f'Partitioning mismatch: {existing_partition} != {partition_col}')

            existing_clustering = set(bq_table.clustering_fields or [])
            if existing_clustering != set(cluster_cols):
                raise ValueError(f'Clustering mismatch: {sorted(existing_clustering)} != {sorted(cluster_cols)}')

            if load_strategy == LoadStrategy.OVERWRITE:
                client.query_and_wait(f'TRUNCATE TABLE `{bq_table_fqn}`')
        except NotFound:
            table = bigquery.Table(bq_table_fqn, schema=schema)
            if partition_col:
                table.time_partitioning = bigquery.TimePartitioning(
                    type_=bigquery.TimePartitioningType.DAY,
                    field=partition_col,
                )
            if cluster_cols:
                table.clustering_fields = cluster_cols
            bq_table = client.create_table(table)
            logger.info(f'Table created: {bq_table_fqn}')

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            schema=schema,
        )
        load_job = client.load_table_from_uri(f'gs://{gcs_filename}', bq_table, job_config=job_config)
        load_job.result()
        logger.info(f'Loaded {gcs_filename} to {bq_table_fqn}')
