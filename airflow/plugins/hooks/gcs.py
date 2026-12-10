from airflow.sdk import BaseHook
from config.settings import BQ_PROJECT_ID
from google.cloud import storage


class GCSHook(BaseHook):
    def __init__(self, project_id: str | None = None):
        super().__init__()
        self.project_id = project_id or BQ_PROJECT_ID
        self._client: storage.Client | None = None

    def get_conn(self) -> storage.Client:
        if self._client is None:
            self._client = storage.Client(project=self.project_id)
        return self._client

    def download_to_memory(self, gcs_bucket: str, gcs_filename: str) -> bytes:
        storage_bucket = self.get_conn().bucket(gcs_bucket)
        storage_object = storage_bucket.blob(gcs_filename)

        return storage_object.download_as_string()

    def upload_from_memory(self, data: str, gcs_bucket: str, gcs_filename: str) -> str:
        storage_bucket = self.get_conn().bucket(gcs_bucket)
        storage_object = storage_bucket.blob(gcs_filename)

        storage_object.upload_from_string(data)

        return storage_object.name

    def upload_from_filename(self, filename: str, gcs_bucket: str, gcs_filename: str) -> str:
        storage_bucket = self.get_conn().bucket(gcs_bucket)
        storage_object = storage_bucket.blob(gcs_filename)

        storage_object.upload_from_filename(filename)

        return storage_object.name
