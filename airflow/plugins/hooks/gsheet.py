import google.auth
from airflow.sdk import BaseHook
from googleapiclient import discovery

GSHEET_SCOPES_READ = ['https://www.googleapis.com/auth/spreadsheets.readonly']


class GSheetHook(BaseHook):
    def __init__(self):
        super().__init__()

        creds, _ = google.auth.default(scopes=GSHEET_SCOPES_READ)
        self.service = discovery.build('sheets', 'v4', credentials=creds)

    def fetch_rows(self, id: str, sheet: str, range: str) -> str:
        rows = self.service.spreadsheets().values().get(spreadsheetId=id, range=f'{sheet}!{range}', valueRenderOption='UNFORMATTED_VALUE').execute()['values']
        return rows
