import dotenv
import os

from google.cloud import bigquery
from loguru import logger

dotenv.load_dotenv()

CDC_DB_NAME = os.environ['CDC_DB_NAME']

BQ_LOG_DATASET_PREFIX = os.environ['BQ_LOG_DATASET_PREFIX']

client = bigquery.Client(project=os.environ.get('BQ_PROJECT_ID'))
all_tables = client.list_tables(f'{BQ_LOG_DATASET_PREFIX}{CDC_DB_NAME}')
for table in all_tables:
    logger.info(f'Dropping {table.table_id}')
    client.delete_table(table)
