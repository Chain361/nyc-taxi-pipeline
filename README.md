# NYC Taxi Pipeline

## Overview

> **How does each TLC service type's share of monthly trips vary by pickup borough and hour of day, and how has that changed over time?**

The New York City Taxi and Limousine Commission (TLC) publishes trip records every month for four service types:

| Type     | What it is                             |
| -------- | -------------------------------------- |
| `yellow` | Yellow taxis                           |
| `green`  | Green taxis                            |
| `fhv`    | For-hire cars, such as car services    |
| `hvfhv`  | Large ride apps, such as Uber and Lyft |

This pipeline loads those files into a lakehouse on AWS, checks their quality, and counts trips by hour, service type and pickup zone. [`q_share_by_borough_hour.sql`](sql/q_share_by_borough_hour.sql) answers the question from those counts.

**Status:** January to June 2024 has been loaded and checked. In those six months `hvfhv` made 81% of all trips, `yellow` 13%, `fhv` 5% and `green` 0.2%. The AWS stack is currently offline, so there are no results by borough and hour yet, and no live dashboard.

**Stack:** S3, Glue (Python and Spark), Iceberg, Step Functions, Lambda, Athena, CloudFormation, Streamlit

## Architecture

![Trip files flow from TLC through Bronze, Silver and Gold tables to Athena and a Streamlit dashboard](docs/architecture.drawio.png)

| Layer  | What it holds                                        |
| ------ | ---------------------------------------------------- |
| Bronze | The original files, unchanged                        |
| Silver | One table for all four types, one row per valid trip |
| Gold   | Trip counts by hour, service type and pickup zone    |

- **Loads only what is missing.** Each run looks for months and types that TLC has published but the pipeline has not finished loading.
- **Safe to run again.** Each month is replaced as a whole, so a rerun never counts trips twice.
- **Failures stay contained.** A failed step is retried twice. One bad month does not stop the others, and an email lists what failed.
- **Totals are checked.** The trips in Gold must equal the rows written to Silver, or the run fails.

## Data Model

![Trip rows are counted into an hourly fact table and a monthly view, both joined to a zone table](docs/data-model.drawio.png)

| Table               | One row is                                             |
| ------------------- | ------------------------------------------------------ |
| `trips_clean`       | One valid trip                                         |
| `fact_trips_hourly` | Trip counts for one hour, service type and pickup zone |
| `fact_zone_month`   | The same counts by month (a view)                      |
| `dim_zone`          | One taxi zone, with its name and borough               |
| `dq_reports`        | The quality result for one month and service type      |

- **Use a left join to `dim_zone`.** Some trips have no pickup zone, and an inner join drops them.
- **Do not convert time zones.** Times are New York local time, even though Athena labels them UTC.

## Data Quality and Limitations

Every month and type gets a report in `dq_reports`. Rows are dropped when the pickup is outside the file's month, the dropoff is not after the pickup, or the total or distance is negative. A type is not loaded for that month if more than 10% of its rows are dropped, rows are missing, or a required column is missing. The rules are in [`taxi_types.py`](src/lib/taxi_types.py) and [`bronze_to_silver.py`](src/transform/bronze_to_silver.py).

Keep these limits in mind when reading results:

- **`fhv` is weak by borough.** About 78% of its trips in January to June 2024 have no pickup zone. They are counted under `Unknown`, so its share in every named borough is too low.
- **February 2019 is a break in the data.** Before then, Uber and Lyft trips are inside `fhv`. To compare across that date, add `fhv` and `hvfhv` together.
- **A trip is not defined the same way everywhere.** For taxis it is a metered ride. For `fhv` and `hvfhv` it is a booking.

## Project Structure

```
app/            Streamlit dashboard
docs/           Diagrams (.drawio sources and PNG) and screenshots of past runs
infra/          CloudFormation template, deploy and teardown scripts
orchestration/  Step Functions definition
samples/        Zone shapes for the dashboard map
sql/            Athena queries
src/
  ingestion/    Copies TLC files to Bronze
  transform/    Bronze to Silver, Silver to Gold
  lib/          Planning, zone files, dashboard export, quality rules, table definitions
tests/          Unit tests, plus Spark tests
```

## Setup

### Run the tests

You need Python 3.11 or later. No AWS account is needed.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows (Git Bash): source .venv/Scripts/activate
pip install -r requirements.txt
ruff check . && python -m pytest tests
```

The Spark tests are skipped here. They need Java 8, 11 or 17 and a separate Python 3.10 environment with [`requirements-spark.txt`](requirements-spark.txt). CI runs them on every pull request to `main`.

### Deploy to AWS

You need AWS CLI v2, bash (Git Bash on Windows) and an account in `us-east-1`. The defaults are for an AWS Academy Learner Lab. In any other account, set `LAB_ROLE_ARN` in `.env` to a role that the pipeline's services can use.

1. Put your credentials in `~/.aws/credentials`, and your alert address in `.env`:

   ```
   ALERT_EMAIL=you@example.com
   ```

2. Deploy, then confirm the subscription email from AWS. Do not deploy while a run is in progress.

   ```bash
   infra/deploy.sh
   ```

3. Load some months:

   ```bash
   SFN_ARN=$(aws cloudformation describe-stacks --stack-name nyc-taxi-pipeline --region us-east-1 \
     --query "Stacks[0].Outputs[?OutputKey=='StateMachineArn'].OutputValue" --output text)
   aws stepfunctions start-execution --state-machine-arn "$SFN_ARN" --region us-east-1 \
     --input '{"start_month":"2024-01","end_month":"2024-06"}'
   ```

   | Input                                             | What it loads                                  |
   | ------------------------------------------------- | ---------------------------------------------- |
   | `{"start_month":"2024-01","end_month":"2024-06"}` | Whatever is missing in that range              |
   | `{}`                                              | Whatever is missing in the last 12 months      |
   | `{"months":["2024-05"]}`                          | That month again, even if it is already loaded |

   Add `"taxi_types":["green"]` to any of these to limit the types. Load about one year per run, because TLC blocks clients that request files too quickly. A monthly schedule is included but switched off.

4. Query the results in Athena with the files in [`sql/`](sql). Replace `<FROM>` and `<TO>` with months, such as `2024-01`.

### Open the dashboard

Set `DASHBOARD_DATA_URL` to the `DashboardDataUrl` value that `infra/deploy.sh` prints:

```bash
DASHBOARD_DATA_URL=<DashboardDataUrl> streamlit run app/streamlit_app.py
```

### Remove everything

This deletes the stack and **all data** in its buckets:

```bash
infra/teardown.sh
```

## Data Sources

- [TLC trip records and zone lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). The field definitions are in the `data_dictionary_*.pdf` files.
- [NYC Open Data taxi zones](https://data.cityofnewyork.us/d/8meu-9t5y), used for the map
