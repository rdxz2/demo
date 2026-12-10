import google.auth
from airflow.sdk import BaseHook
from googleapiclient import discovery

GSHEET_SCOPES_READ = ['https://www.googleapis.com/auth/spreadsheets.readonly']


class GSheetHook(BaseHook):
    def __init__(self):
        super().__init__()
        self._service = None

    def get_conn(self):
        if self._service is None:
            creds, _ = google.auth.default(scopes=GSHEET_SCOPES_READ)
            self._service = discovery.build('sheets', 'v4', credentials=creds)
        return self._service

    def fetch_rows(self, id: str, sheet: str, range: str) -> list[list[str]]:
        return (
            self.get_conn()
            .spreadsheets()
            .values()
            .get(spreadsheetId=id, range=f'{sheet}!{range}', valueRenderOption='UNFORMATTED_VALUE')
            .execute()['values']
        )
