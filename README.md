# Overgrad Connector
A pipeline that loads data from the Overgrad platform into Google Cloud Storage.

## Dependencies
- Python3
- Pipenv
- Docker
- Google BigQuery
- Google Cloud Storage
- MailGun

## Setup

Clone the repo from GitHub:

`git clone https://github.com/kippnorcal/overgrad-connector.git`

### .env file
Create a `.env` file at the projects root directory and add credentials for Mail Gun, Google Big Query, 
Google Cloud Storage, and the Overgrad API key.

```
# Mailgun & email notification variables
MG_DOMAIN=
MG_API_URL=
MG_API_KEY=
FROM_ADDRESS=
TO_ADDRESS=

# Google Cloud Credentials
GOOGLE_APPLICATION_CREDENTIALS=
GBQ_PROJECT=
GBQ_DATASET=
BUCKET=

OVERGRAD_API_KEY=
```

### Google Credentials
Put a copy of the Google credentials JSON file at the root of the repo. Add the filename to
the `GOOGLE_APPLICATION_CREDENTIALS` variable in the `.env` file.

## Build Docker Image

Run the following command from the repo's root dir:

`docker build -t overgrad-connector .`

## How It Works

Each run loads **every** record for one grad year from the Overgrad API and replaces the previous load for that
year. Records are written to Google Cloud Storage as Parquet, one folder per run:

```
gs://<BUCKET>/overgrad/<gcs_folder>/grad_year=<YYYY>/load_id=<YYYYMMDDTHHMMSS>/part-00000.parquet
```

All columns are written as strings, and nested values (lists and objects) as JSON text; cast them in dbt.

Once every endpoint is written, each one is published to its own BigQuery external table,
`<GBQ_PROJECT>.<GBQ_DATASET>.overgrad_<gcs_folder>_<YYYY>` (for example `overgrad_students_2026`), using
`promote_parquet_load` from gbq-connector. Before a table is repointed at the new load, the row count is checked
against the previously published load: by default the new load must have between 0.75x and 1.5x as many rows.
Set `min_ratio` / `max_ratio` on an endpoint in `utils/config.py` to change this. A table that fails the check
keeps pointing at its previous load and the job sends an error notification.

After a table is published, old `load_id` folders for that endpoint and year are deleted with gbq-connector's
`prune_parquet_loads`. It keeps 7 loads (the published one and the 6 before it), any loads newer than the published
one, and the folder the table pointed at before the run, for rollback with `rollback_parquet_load`. If pruning
fails, a warning is logged and the run still succeeds.

Schools and custom fields are not filtered by grad year; they are reloaded in every grad-year run.

## Running the Job

### Runtime Arguments

| Flags         | Actions                                                  |
|---------------|----------------------------------------------------------|
| `--grad-year` | REQUIRED - provide a year in a YYYY format; example 2026 |

### Example Run Command

```
docker run --rm -t overgrad-connector --grad-year 2026
```
