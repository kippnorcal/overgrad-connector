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

Schools, custom fields and custom field options are the same for every grad year, so they have no
`grad_year=` folder and every grad-year run writes to the same place:

```
gs://<BUCKET>/overgrad/<gcs_folder>/load_id=<YYYYMMDDTHHMMSS>/part-00000.parquet
```

All columns are written as strings, and nested values (lists and objects) as JSON text; cast them in dbt.

### Universities

Universities are not written as Parquet and are not published by the job. They stay as one ndjson file per
university, read by the existing external table:

```
gs://<BUCKET>/overgrad/universities/university__<id>.ndjson
```

Each run collects the university IDs referenced by the grad year's admissions and followings, lists the files
already in that folder, and fetches from the API only the universities that don't have a file yet. Existing files
are never rewritten, so changes to a university in Overgrad after its file was written are not picked up; delete a
university's file to have the next run fetch it again.

### Publishing to BigQuery

Once every endpoint is written, each one is published to one **native** BigQuery table per endpoint,
`<GBQ_PROJECT>.<GBQ_DATASET>.<TABLE_NAME_BASE><gcs_folder>` (`TABLE_NAME_BASE` is set in `utils/config.py`), using
`promote_parquet_partition` from gbq-connector. Every table gets a `load_id` column holding the load each row came
from.

- **Grad-year data** (students, admissions, followings and the student and admission custom fields)
  goes to a table partitioned on an added `grad_year` column. A run replaces only its own grad year's partition,
  in one step, so other years are never touched and runs for different grad years can run at the same time.
- **Shared data** (schools, custom fields, custom field options) goes to an unpartitioned table that each run
  replaces whole.

Before publishing, the load's row count is checked against what is currently published for that grad year (or
the whole table): by default the new load must have between 0.75x and 1.5x as many rows. Set `min_ratio` /
`max_ratio` on an endpoint in `utils/config.py` to change this. The first load of a grad year has no check. A load
that fails the check is not published: the table keeps the previous load and the job sends an error notification.

After a table is published, old `load_id` folders are deleted with gbq-connector's `prune_partition_loads`. It keeps
7 loads (the published one and the 6 before it), any loads newer than the published one, and the load that was
published before the run.

To roll back a grad year to an older load, publish that load again with the size check turned off:

```python
from gbq_connector import promote_parquet_partition

promote_parquet_partition(
    "<older load_id>", "<BUCKET>", "overgrad/students/grad_year=2026",
    "<GBQ_PROJECT>.<GBQ_DATASET>.<TABLE_NAME_BASE>students", 2026,
    min_ratio=0, max_ratio=float("inf"),
)
```

For shared data, use the prefix without `grad_year=` and pass `None` as the partition value.

## Running the Job

### Runtime Arguments

| Flags         | Actions                                                  |
|---------------|----------------------------------------------------------|
| `--grad-year` | REQUIRED - provide a year in a YYYY format; example 2026 |

### Example Run Command

```
docker run --rm -t overgrad-connector --grad-year 2026
```
