from pydantic_settings import BaseSettings
from typing import Optional


class Settings(BaseSettings):
    DEBUG: int = 0

    # Configure streamer (target database)
    STREAMER_DB_HOST: str
    STREAMER_DB_PORT: int
    STREAMER_DB_USER: str
    STREAMER_DB_PASS: str
    STREAMER_DB_NAME: str
    STREAMER_PUBLICATION_NAME: str
    STREAMER_REPLICATION_SLOT_NAME: str

    # Configure CDC metadata database (for migrations)
    CDC_DB_HOST: Optional[str] = None
    CDC_DB_PORT: Optional[int] = None
    CDC_DB_USER: Optional[str] = None
    CDC_DB_PASS: Optional[str] = None
    CDC_DB_NAME: str = 'cdcdb'

    LOG_DIR: Optional[str] = None  # Set on model_post_init

    # Configure streamer
    STREAM_OUTPUT_DIR: Optional[str] = None  # Set on model_post_init
    STREAM_NO_MESSAGE_REPORT_INTERVAL_S: Optional[int] = 60  # If no message received for this time, report it
    STREAM_DELAY_PRINT_INTERVAL_S: Optional[int] = 1  # Interval in seconds between monitor status reports
    STREAM_CONSUMER_QUEUE_MAX_SIZE: Optional[int] = 1000  # Number of max messages to be held, to limit streamer's memory usage
    STREAM_CONSUMER_POLL_INTERVAL_S: Optional[int] = 1  # Number of seconds to wait if there's no message in the queue
    STREAM_FILEWRITER_MAX_FILE_SIZE_B: Optional[int] = 2000000  # If a single file exceeds this size, close all files
    STREAM_FILEWRITER_ALL_FILE_MAX_OPENED_TIME_S: Optional[int] = 600  # If a file is opened for this time, close all files
    STREAM_FILEWRITER_NO_MESSAGE_WAIT_TIME_S: Optional[int] = 600  # If no message received for this time, close all files

    # Configure uploader
    UPLOADER_OUTPUT_DIR: Optional[str] = None  # Set on model_post_init
    UPLOADER_BQ_PROJECT_ID: str = 'xz12321'
    UPLOADER_BQ_DATASET_LOCATION: str = 'asia-southeast2'
    UPLOADER_BQ_LOG_DATASET_PREFIX: Optional[str] = 'log__'
    UPLOADER_THREADS: Optional[int] = 10
    UPLOADER_FILE_POLL_INTERVAL_S: Optional[int] = 1
    UPLOADER_STREAM_CHUNK_SIZE_B: Optional[int] = 8000000
    UPLOADER_NO_FILE_REPORT_INTERVAL_S: Optional[int] = 600

    # Configure merger
    MERGER_OUTPUT_DIR: Optional[str] = None  # Set on model_post_init
    MERGER_BQ_PROJECT_ID: str = 'xz12321'

    # # Configure PG to BQ
    # PGTOBQ_OUTPUT_DIR: str = f'outputs/{NAME}/bqtobq'
    # PGTOBQ_UPLOAD_QUEUE_MAX_SIZE = 10
    # PGTOBQ_GCS_BUCKET: str
    # PGTOBQ_GCS_BASE_PATH: str

    # Configure alerts & observability
    DISCORD_WEBHOOK_URL: Optional[str] = None
    SENTRY_DSN: Optional[str] = None
    SENTRY_ENVIRONMENT: str = 'development'
    SENTRY_RELEASE: Optional[str] = None

    def model_post_init(self, context):
        if self.CDC_DB_HOST is None:
            self.CDC_DB_HOST = self.STREAMER_DB_HOST
        if self.CDC_DB_PORT is None:
            self.CDC_DB_PORT = self.STREAMER_DB_PORT
        if self.CDC_DB_USER is None:
            self.CDC_DB_USER = self.STREAMER_DB_USER
        if self.CDC_DB_PASS is None:
            self.CDC_DB_PASS = self.STREAMER_DB_PASS
        if self.LOG_DIR is None:
            self.LOG_DIR = f'logs/{self.STREAMER_DB_NAME}'
        if self.STREAM_OUTPUT_DIR is None:
            self.STREAM_OUTPUT_DIR = f'outputs/{self.STREAMER_DB_NAME}/stream'
        if self.UPLOADER_OUTPUT_DIR is None:
            self.UPLOADER_OUTPUT_DIR = f'outputs/{self.STREAMER_DB_NAME}/upload'
        if self.MERGER_OUTPUT_DIR is None:
            self.MERGER_OUTPUT_DIR = f'outputs/{self.STREAMER_DB_NAME}/merge'

        return super().model_post_init(context)

    class Config:
        env_file = '.env'


settings = Settings()
