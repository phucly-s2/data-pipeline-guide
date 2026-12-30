# Data pipeline guide

My notes on building a data pipeline, from an API to a data warehouse.
The worked example copies marketplace orders from the Mirakl API into BigQuery.
This is a generic learning project with practice code. It has not been run against a real Mirakl site or BigQuery;
it runs locally against a fake API and SQLite. Check API parameters in Mirakl's documentation.

```
Mirakl API -> Python job -> import table (raw JSON) -> SQL -> orders table -> business tables
```

| File | Purpose |
|---|---|
| `pipeline.py` | Fetches recent orders and loads them as raw JSON |
| `test_pipeline.py` | Tests using a fake API, no keys needed |
| `transform.sql` | Creates typed, de-duplicated orders |
| `example_schema.json` | Example of describing a table with JSON |
| `fake_api.py` | Pretend marketplace API with made-up orders |
| `local_warehouse.py` | SQLite stand-in for BigQuery |
| `dags/orders_pipeline.py` | Airflow schedule: extract, transform, check |
| `Dockerfile`, `compose.yaml` | Run it all in containers |
| `test_local_stack.py` | Tests for the fake API and local warehouse |

## The steps

1. **Understand the source.** What identifies a row? Do rows change? What is nested? Is there personal data?
2. **Get access safely.** Keep API keys in a secret manager, never in code or Git.
3. **Extract.** Filter on the *updated* date, read page by page, retry only on 429 and 5xx errors.
4. **Load raw.** Append each order as unmodified JSON. If the SQL is wrong, reprocess without calling the API again.
5. **Describe the table.** List columns, types and the primary key.
6. **Type and de-duplicate.** Keep the newest version of each order, then `MERGE`. Running it twice changes nothing.
7. **Build business tables.** Combine sources and map statuses to a small shared list.
8. **Schedule and deploy.** For example, a Cloud Run job started by Cloud Scheduler.
9. **Monitor.** Check freshness per marketplace, and check for duplicates.
10. **Control access.** Orders contain names, emails and addresses.

## Common mistakes

| Mistake | Result |
|---|---|
| Re-reading too few days | Late cancellations are missed and old statuses stay |
| Nested field typed as text | Its contents are lost |
| Decimal typed as integer | Digits after the decimal point are lost, or the load fails |
| Unnesting the same list twice | Amounts are multiplied |

## Questions and answers

### What is a job?

A program that runs, does one task, and stops. Usually a schedule starts it, not a person.
BigQuery also uses "job" for each query or data load it runs, hence "load job".

### What is a JSON schema?

JSON is a text format for data. A JSON schema describes what that data should look like: field names,
types and nesting. It contains no actual data.

| Raw JSON (the data) | JSON schema (the description) |
|---|---|
| `{"offer_id": 123, "active": true}` | `{"$offer_id": {"type": "integer"}, "active": {"type": "boolean"}}` |

Think of the schema as a spreadsheet's column headers and formats, and the raw JSON as its rows.

### Where is `pipeline.py`?

In this repository.

### How do I extract data from the raw JSON?

You extract from the raw JSON, not from the schema. The schema only says which fields to take and their types.

1. Python copies the whole JSON into the `data` column of the `import` table.
2. SQL picks out the fields:

```sql
SELECT
  JSON_VALUE(data, '$.order_id') AS order_id,
  CAST(JSON_VALUE(data, '$.total_price') AS NUMERIC) AS total_price,
  JSON_VALUE(line, '$.order_line_id') AS order_line_id
FROM `my_project.mirakl_practice.import`,
  UNNEST(JSON_QUERY_ARRAY(data, '$.order_lines')) AS line   -- one row per order line
WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)
LIMIT 10
```

In these paths `$` means "start of the JSON". In the schema file `$` marks the primary key.

### How do I check how often the import runs?

Look at when rows arrived:

```sql
SELECT TIMESTAMP_TRUNC(created_at, HOUR) AS import_hour,
  JSON_VALUE(data, '$.marketplace_code') AS marketplace,
  COUNT(*) AS rows_loaded
FROM `my_project.mirakl_practice.import`
WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY import_hour, marketplace
ORDER BY import_hour DESC
```

Two different hours each day means it runs twice a day.

### How do I change how often it runs?

Edit its schedule, for example in Cloud Scheduler. Schedules are often written as cron:

| Cron | Meaning |
|---|---|
| `0 6,18 * * *` | Every day at 06:00 and 18:00 |
| `0 * * * *` | Every hour |

Running more often gives fresher data but makes more API calls, which are limited.
Frequency is separate from the **look-back window**, the number of days each run re-reads.
If old orders show the wrong status, the window is usually the problem.

## Run it with Docker and Airflow

Everything uses made-up data. You need no API key or cloud account.

```
fake-api container  <--  airflow container  -->  warehouse.db (SQLite, on a Docker volume)
```

1. Install [Docker Desktop](https://docs.docker.com/desktop/) and open it.
2. In this folder, build and start both containers:

   ```bash
   docker compose up --build
   ```

3. Open <http://localhost:8080>, find `orders_pipeline` and switch it on. The latest scheduled run starts by itself.
4. In another terminal, look at the result:

   ```bash
   docker compose exec airflow python -c "import os, sqlite3; print(sqlite3.connect(os.environ['WAREHOUSE_PATH']).execute('SELECT marketplace_code, order_state, COUNT(*) FROM orders GROUP BY 1, 2').fetchall())"
   ```

5. Press Ctrl+C to stop. To also delete the containers and data: `docker compose down --volumes`

After changing code, run step 2 again: the code is copied into the image when it is built.

### The words

| Word | Meaning |
|---|---|
| Image | A packaged program with everything it needs. The `Dockerfile` is its recipe |
| Container | A running copy of an image |
| Volume | Storage that survives when a container is replaced |
| DAG | A set of Airflow tasks and the order they run in |
| Retry | Airflow tries a failed task again, here 3 times, 1 minute apart |
| Backfill | Running the pipeline again for past dates |

### Exercises

1. **Outage.** Run `docker compose stop fake-api`, then trigger the DAG. Watch the retries, run `docker compose start fake-api`, and see it recover.
2. **Idempotency.** Trigger the DAG twice. Why does `import` grow while `orders` does not?
3. **Look-back.** Set `LOOKBACK` to 1 day and rebuild. If the pipeline were down for 3 days, which changes would you lose?
4. **Backfill.** Each run always reads the 14 days before *now*. Why does that make a backfill useless, and how would you fix it?

This setup is for learning. Production Airflow needs a login, a proper database and separate services.

## Run the tests

```bash
python3 -m unittest -v
```
