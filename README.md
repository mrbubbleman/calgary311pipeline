# Calgary 311 Data Pipeline

An ETL pipeline that loads City of Calgary 311 service requests from a public API, cleans them with
Spark on Databricks, and publishes a star schema for a dashboard.

It answers three questions:

- Which services take the longest to close?
- Which communities have the largest open backlog?
- How does request volume change over time?

**Stack:** Python, PySpark, Databricks, SQL, GitHub Actions, Pytest

<!-- After your first real run, add your row count and a dashboard screenshot here:
## Results
![Dashboard](dashboard/screenshot.png)
-->

## How it works

```mermaid
flowchart LR
    A[Open Calgary API] -->|ingest.py| B[Raw JSON files]
    B -->|transform.py| C[Silver: cleaned requests]
    B -->|invalid rows| Q[Quarantine table]
    C --> D{quality.py<br/>13 checks}
    D -->|pass| E[Gold: star schema]
    D -->|fail| F[Stop, publish nothing]
    E --> G[Dashboard]
```

1. **Ingest:** downloads requests page by page, retries on errors, and saves them exactly as received.
2. **Clean:** converts types, keeps the newest version of each request, and quarantines invalid rows
   with a reason.
3. **Check:** tests uniqueness, referential integrity, row counts and the quarantine rate. Any
   failure stops the run before the gold tables change.
4. **Publish:** writes one fact table and four dimensions.

## Data model

`fact_service_request` has one row per service request, showing its latest known state.

| Table | Key | Contents |
|---|---|---|
| `fact_service_request` | `service_request_id` | status, days to close, open and duplicate flags, location |
| `dim_date` | `date_key` | calendar, used for both requested and closed dates |
| `dim_service` | `service_key` | service name and responsible agency |
| `dim_community` | `community_key` | community code and name, with an Unknown member |
| `dim_channel` | `channel_key` | Phone, App, Web, Other |

## Project structure

```
src/calgary311/
  ingest.py       download from the API
  transform.py    cleaning and star schema logic
  quality.py      checks that run before publishing
  pipeline.py     runs the steps in order
tests/            unit and end-to-end tests
sample/           synthetic data generator
dashboard/        SQL queries behind the dashboard
databricks.yml    Databricks job definition
.github/workflows/
  ci.yml          lint, tests and a sample run on every push to main and every pull request
  daily.yml       load new data and run the Databricks job
```

## Run it locally

You need Python 3.10 to 3.12 and Java 17. On Windows, use WSL.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

Try it on synthetic data, with no download:

```bash
python sample/make_sample.py
calgary311-pipeline --local --raw sample/raw --queries dashboard/queries.sql
```

Then on real data:

```bash
calgary311-ingest --since 2026-01-01
calgary311-pipeline --local --raw data/raw --queries dashboard/queries.sql
```

`--since` selects requests *updated* on or after that date. Use a later date for a smaller download.

## Run it on Databricks

1. Create a Databricks Free Edition account and install the
   [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html).

2. In the Databricks SQL editor, create the schema and a volume for the raw files:

   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.calgary311;
   CREATE VOLUME IF NOT EXISTS workspace.calgary311.raw;
   ```

3. Sign in, using your own workspace address:

   ```bash
   databricks auth login --host https://YOUR-WORKSPACE.cloud.databricks.com
   ```

4. Upload the data you downloaded above, then deploy and run the job:

   ```bash
   databricks fs cp data/raw dbfs:/Volumes/workspace/calgary311/raw --recursive
   databricks bundle validate
   databricks bundle deploy
   databricks bundle run calgary311
   ```

5. Create a dashboard from the four queries in `dashboard/queries.sql`. Set the catalog to
   `workspace` and the schema to `calgary311`.

## Automate it

1. In the GitHub repository settings, add two Actions secrets: `DATABRICKS_HOST` and
   `DATABRICKS_TOKEN`. Never commit the token.
2. Run the **Daily load** workflow by hand from the Actions tab.
3. Once it succeeds, uncomment the schedule in `.github/workflows/daily.yml`.

## Design decisions

- **Ingestion runs outside Databricks.** Free Edition restricts outbound internet access, so files
  are downloaded elsewhere and uploaded to a Unity Catalog volume.
- **Overlapping loads instead of a stored watermark.** The daily load fetches the last 3 days of
  updates, and deduplication removes the overlap. Reruns are safe.
- **Full rebuild from raw.** This is simple and repeatable at the current size. With much more data,
  an incremental `MERGE` would be the better choice.
- **Hashed surrogate keys.** The same natural key always gives the same key, so facts and dimensions
  can be built independently.
- **Invalid rows are quarantined, not dropped.** If more than 2% are invalid, the run fails.

## Known limits

- Dimensions keep only current values, with no history.
- Requests deleted at the source stay in the tables.
- If the daily load is down for more than 3 days, run a backfill with `--since`.
- The gold tables are overwritten one after another, not in a single transaction.

## Troubleshooting

| Problem | Likely fix |
|---|---|
| `JAVA_GATEWAY_EXITED` or a Java error | Install Java 17 and point `JAVA_HOME` at it |
| `No records updated since ...` | Choose an earlier `--since` date |
| `Not publishing. Failed: ...` | A quality check failed; look in `quarantine_service_request` for rejected rows |
| Databricks can't find the raw path | Check that the volume exists and contains `.jsonl.gz` files |

## Data source

[Open Calgary 311 service requests API](https://data.calgary.ca/resource/iahh-g8bj.json). Contains
information provided by The City of Calgary through Open Calgary. The data in `sample/` is synthetic.
