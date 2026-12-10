from airflow.sdk import BaseHook
from google.cloud import storage

from config.settings import BQ_PROJECT_ID


class GCSHook(BaseHook):
    def __init__(self, project_id: str | None = None):
        super().__init__()

        self.storage_client = storage.Client(project=project_id or BQ_PROJECT_ID)

    def download_to_memory(self, gcs_bucket: str, gcs_filename: str) -> bytes:
        storage_bucket = self.storage_client.bucket(gcs_bucket)
        storage_object = storage_bucket.blob(gcs_filename)

        return storage_object.download_as_string()

    def upload_from_memory(self, data: str, gcs_bucket: str, gcs_filename: str) -> str:
        storage_bucket = self.storage_client.bucket(gcs_bucket)
        storage_object = storage_bucket.blob(gcs_filename)

        storage_object.upload_from_string(data)

        return storage_object.name

    def upload_from_filename(self, filename: str, gcs_bucket: str, gcs_filename: str) -> str:
        storage_bucket = self.storage_client.bucket(gcs_bucket)
        storage_object = storage_bucket.blob(gcs_filename)

        storage_object.upload_from_filename(filename)

        return storage_object.name

    # def upload_csv_rows(self, rows: list[list[str]], gcs_bucket: str, gcs_filename: str) -> str:
    #     storage_bucket = self.storage_client.bucket(gcs_bucket)
    #     storage_object = storage_bucket.blob(gcs_filename)

    #     storage_object.upload_from_string('\n'.join([','.join(row) for row in rows]), content_type='text/csv')

    #     return storage_object.name
