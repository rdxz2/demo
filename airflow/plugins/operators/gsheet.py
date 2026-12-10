import csv
import logging
import os
import re

from airflow.sdk import BaseOperator

logger = logging.getLogger(__name__)


class GSheetToGCSOperator(BaseOperator):
    template_fields = ('id', 'sheet', 'range', 'gcs_bucket')

    def __init__(self, id: str, sheet: str, range: str, gcs_bucket: str, **kwargs):
        super().__init__(**kwargs)
        self.id = id
        self.sheet = sheet
        self.range = range
        self.gcs_bucket = gcs_bucket

    def execute(self, context) -> str:
        from config.settings import OUTPUT_DIR
        from plugins.hooks.gcs import GCSHook
        from plugins.hooks.gsheet import GSheetHook

        gsheet_hook = GSheetHook()

        rows: list[list[str]] = gsheet_hook.fetch_rows(self.id, self.sheet, self.range)

        dt_str = context['logical_date'].format('YYYY-MM-DD-HH-mm-ss')  # Pendulum object

        # Scan for total column count
        total_columns = max((len(row) for row in rows), default=0)
        logger.info(f'Total columns: {total_columns}')

        # Add missing columns
        for row in rows:
            row.extend([None] * (total_columns - len(row)))

        # Save to local
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        filename = os.path.join(OUTPUT_DIR, f'{self.id}_{re.sub(r"[^0-9a-zA-Z]+", "-", self.sheet)}_{re.sub(r"[^0-9a-zA-Z]+", "-", self.range)}.csv')
        with open(filename, 'w') as f:
            csv_writer = csv.writer(f)
            csv_writer.writerow([f'col_{i}' for i in range(total_columns)])  # Header
            csv_writer.writerows(rows)

        # Upload to GCS
        gcs_hook = GCSHook()
        gcs_filename = gcs_hook.upload_from_filename(filename, self.gcs_bucket, f'gsheet/{dt_str}/{os.path.basename(filename)}')
        os.remove(filename)
        logger.info(f'Uploaded {len(rows)} rows to GCS: {gcs_filename}')

        return f'{self.gcs_bucket}/{gcs_filename}'
