import os
import re
import time
import threading
import requests
import gspread
from concurrent.futures import ThreadPoolExecutor, as_completed
from oauth2client.service_account import ServiceAccountCredentials
from gspread.exceptions import WorksheetNotFound, APIError
from requests.exceptions import RequestException

API_KEY          = os.environ['JOTFORM_API_KEY']
FORM_ID          = os.environ['JOTFORM_FORM_ID']
BASE_URL         = os.environ.get('JOTFORM_BASE_URL', 'https://pw.jotform.com/API')
SPREADSHEET_NAME = os.environ.get('GOOGLE_SHEET_NAME_3', 'JotForm Issue/modification Reporting Form')
WORKSHEET_NAME   = os.environ.get('GOOGLE_WORKSHEET_NAME_3', 'Approval status')
CREDENTIALS      = os.environ.get('GOOGLE_CREDENTIALS_JSON', 'credentials.json')
# Leave unset to auto-detect (see extract_unique_id).
UNIQUE_ID_FIELD_NAME = os.environ.get('UNIQUE_ID_FIELD_NAME')

PAGE_SIZE           = 100
MAX_PAGES           = 500
WRITE_BATCH_SIZE     = 500    # rows per Google Sheets API write call
MAX_WORKERS           = 6     # concurrent Jotform API requests — keep modest, Jotform rate-limits
FETCH_RETRIES         = 4
FETCH_RETRY_BASE_WAIT = 2     # seconds, doubles each attempt
WRITE_RETRIES         = 3
WRITE_RETRY_BASE_WAIT = 5


# ---------------- GOOGLE SHEETS ----------------
scope = [
    'https://spreadsheets.google.com/feeds',
    'https://www.googleapis.com/auth/drive'
]
creds  = ServiceAccountCredentials.from_json_keyfile_name(CREDENTIALS, scope)
client = gspread.authorize(creds)

spreadsheet = client.open(SPREADSHEET_NAME)

try:
    sheet = spreadsheet.worksheet(WORKSHEET_NAME)
except WorksheetNotFound:
    sheet = spreadsheet.add_worksheet(title=WORKSHEET_NAME, rows=1000, cols=10)

headers = ['Unique ID', 'Created At', 'Updated At', 'Approval Status']
# Clear only columns A:D (preserve formulas in col E onward)
last_row = len(sheet.get_all_values()) or 1
if last_row > 1:
    sheet.batch_clear([f'A2:D{last_row}'])  # clear data rows in A:D only

sheet.update('A1', [headers])

# Lock protects the shared rows buffer + counters across worker threads
buffer_lock  = threading.Lock()
sheet_lock   = threading.Lock()  # gspread client isn't guaranteed thread-safe for writes
rows_buffer  = []
total_written = 0

session = requests.Session()


# ---------------- HELPERS ----------------
def fetch_page(offset, limit=PAGE_SIZE, retries=FETCH_RETRIES):
    """Fetch one page of submissions, with exponential-backoff retry."""
    url = f"{BASE_URL}/form/{FORM_ID}/submissions"
    params = {
        'apiKey': API_KEY,
        'limit': limit,
        'offset': offset,
        'orderby[created_at]': 'asc',
        'addWorkflowStatus': 1,
    }

    last_exc = None
    for attempt in range(retries):
        try:
            response = session.get(url, params=params, timeout=60)
            response.raise_for_status()
            data = response.json()

            if data.get('responseCode') != 200:
                raise Exception(f"Jotform API error: {data}")

            return data.get('content', []), data.get('resultSet', {})

        except (RequestException, Exception) as e:
            last_exc = e
            if attempt < retries - 1:
                wait = FETCH_RETRY_BASE_WAIT * (2 ** attempt)
                print(f"⚠️  Fetch failed at offset={offset} (attempt {attempt + 1}/{retries}), retrying in {wait}s... [{e}]")
                time.sleep(wait)
            else:
                print(f"❌ Giving up on offset={offset} after {retries} attempts: {e}")

    raise last_exc


_UNIQUE_ID_NAME_CANDIDATES = {'uniqueid', 'issueid', 'ticketid', 'queryid', 'requestid', 'id'}
_UNIQUE_ID_TEXT_CANDIDATES = {'unique id', 'issue id', 'ticket id', 'query id', 'request id', 'id'}


def extract_unique_id(answers):
    # 1) Explicit override, if the caller pinned the exact field name via env var.
    if UNIQUE_ID_FIELD_NAME:
        for _, meta in answers.items():
            if meta.get('name') == UNIQUE_ID_FIELD_NAME:
                return meta.get('answer', '')

    # 2) Most reliable auto-detect: Jotform's dedicated auto-increment ID widget.
    #    (e.g. {"name": "issueId", "type": "control_autoincrement", "answer": "Jot_Query_ID-0366"})
    for _, meta in answers.items():
        if meta.get('type') == 'control_autoincrement':
            return meta.get('answer', '')

    # 3) Fallback: match common field name / label variants (case-insensitive).
    for _, meta in answers.items():
        name = (meta.get('name') or '').strip().lower()
        text = (meta.get('text') or '').strip().lower()
        if name in _UNIQUE_ID_NAME_CANDIDATES or text in _UNIQUE_ID_TEXT_CANDIDATES:
            return meta.get('answer', '')

    return ''


def submissions_to_rows(submissions):
    rows = []
    for sub in submissions:
        answers          = sub.get('answers', {})
        approval_status  = sub.get('workflowStatus', '')
        unique_id        = extract_unique_id(answers)
        created_date      = sub.get('created_at', '')
        last_update_date = sub.get('updated_at', '')
        rows.append([unique_id, created_date, last_update_date, approval_status])
    return rows


def append_with_retry(sheet, batch, retries=WRITE_RETRIES):
    """Write a batch of rows to Google Sheets with retry on connection/API errors."""
    for attempt in range(retries):
        try:
            with sheet_lock:
                sheet.append_rows(batch, value_input_option='RAW')
            return
        except (RequestException, APIError, Exception) as e:
            if attempt < retries - 1:
                wait = WRITE_RETRY_BASE_WAIT * (attempt + 1)
                print(f"⚠️  Write failed (attempt {attempt + 1}/{retries}), retrying in {wait}s... [{e}]")
                time.sleep(wait)
            else:
                raise


_TRAILING_NUMBER_RE = re.compile(r'(\d+)\s*$')


def id_sort_key(row):
    """
    Sort key for a row by its Unique ID (row[0]), numerically on the trailing
    digits when present (e.g. 'Jot_Query_ID-9' before 'Jot_Query_ID-10'),
    falling back to a plain string sort for IDs with no trailing number.
    """
    unique_id = row[0] or ''
    match = _TRAILING_NUMBER_RE.search(unique_id)
    if match:
        return (0, int(match.group(1)), unique_id)
    return (1, 0, unique_id)


def write_sorted(rows):
    """Sort all collected rows by Unique ID, then write to Sheets in batches."""
    global total_written
    rows_sorted = sorted(rows, key=id_sort_key)
    for i in range(0, len(rows_sorted), WRITE_BATCH_SIZE):
        batch = rows_sorted[i:i + WRITE_BATCH_SIZE]
        append_with_retry(sheet, batch)
        total_written += len(batch)
        print(f"📝 Written {total_written} rows so far...")


# ---------------- FETCH IN WAVES OF MAX_WORKERS, STOP ON FIRST SHORT PAGE ----------------
# NOTE: Jotform's resultSet.count reflects the number of rows returned by THAT call
# (capped by the limit you passed), not a true total — so it can't be used to
# pre-compute how many pages exist. Instead we fetch a wave of MAX_WORKERS pages
# in parallel, and stop issuing further waves as soon as any page in a wave comes
# back short (< PAGE_SIZE) or empty, since that means we've reached the end.
print("🚀 Fetching submissions...")

with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
    next_offset  = 0
    reached_end  = False

    while not reached_end and (next_offset // PAGE_SIZE) < MAX_PAGES:
        wave_offsets = [next_offset + i * PAGE_SIZE for i in range(MAX_WORKERS)]
        wave_offsets = [o for o in wave_offsets if (o // PAGE_SIZE) < MAX_PAGES]
        if not wave_offsets:
            break

        futures = {executor.submit(fetch_page, off): off for off in wave_offsets}

        for future in as_completed(futures):
            offset = futures[future]
            try:
                submissions, _ = future.result()
            except Exception as e:
                print(f"❌ Permanently failed to fetch offset={offset}: {e}")
                continue

            if not submissions:
                reached_end = True
                continue

            if len(submissions) < PAGE_SIZE:
                reached_end = True  # short page = last page, but still keep its rows

            rows = submissions_to_rows(submissions)
            with buffer_lock:
                rows_buffer.extend(rows)

            print(f"✔ Pulled batch at offset={offset} ({len(submissions)} rows)")

        next_offset += MAX_WORKERS * PAGE_SIZE

# ---------------- SORT BY UNIQUE ID, THEN WRITE ----------------
write_sorted(rows_buffer)

print(f"✅ DONE — Wrote {total_written} rows to '{SPREADSHEET_NAME}' -> '{WORKSHEET_NAME}'")