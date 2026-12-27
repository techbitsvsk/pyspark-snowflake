# TPC-H PySpark notebook on Snowflake

A PySpark notebook that reads Snowflake's sample TPC-H tables and writes two result tables. It is tested on local Spark and deployed with a script. There are no UI steps.

```
bundle/                             what gets deployed
  tpch_customer_revenue.ipynb       the notebook (read, transform, write, reconcile)
  tpch_revenue.py                   the PySpark transformations it imports
  code_bundle.yml                   compute pool, warehouse and runtime
tests/                              local pytest suite, no Snowflake account needed
deploy.py                           upload, create or update the Code Bundle, run, schedule
```

## Run the tests locally

You need Python 3.10 to 3.12 and Java 17.

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
```

- `test_transformations.py` checks each transformation against a small, hand-calculated data set.
- `test_notebook.py` runs every notebook cell on local Spark.
- `test_deploy.py` checks the SQL the deploy script sends.

Local Spark is not Snowflake. Some functions behave differently or are unsupported in Snowpark Connect, so do one real run after changing the transformations.

## Spark version

The notebook runs on Container Runtime 3 (`V3-CPU-PY3.12`), the latest Snowflake runtime. Snowpark Connect in that runtime uses the Spark 3.5 API, so there is no Spark 4 option to select for this notebook. The local tests use the same PySpark version.

The code also passes on Spark 4. To check that yourself, use a separate environment:

```bash
python3.12 -m venv .venv-spark4 && source .venv-spark4/bin/activate
pip install "pyspark>=4,<5" pytest nbformat
pytest
```

## Deploy

Put a connection in `~/.snowflake/connections.toml`:

```toml
[my_conn]
account = "myorg-myaccount"
user = "me@example.com"
authenticator = "externalbrowser"
```

```bash
# Print the SQL without connecting
python deploy.py --connection my_conn --warehouse MY_WH --dry-run

# Deploy and run
python deploy.py --connection my_conn --warehouse MY_WH

# Deploy, run, and schedule daily at 06:00
python deploy.py --connection my_conn --warehouse MY_WH --schedule "0 6 * * * Europe/London"
```

Run it again to ship a change. Each deploy adds a new version, and runs use the latest one. See `python deploy.py --help` for the role, target schema, compute pool and runtime options.

## Privileges

| Needed for | Privilege |
|---|---|
| Deploy | CREATE STAGE, CREATE TABLE and CREATE CODE BUNDLE on the target schema |
| Creating the target | CREATE DATABASE on the account (skip with `--no-create`) |
| Run | USAGE on the compute pool, USAGE and MONITOR on the warehouse |
| Sample data | IMPORTED PRIVILEGES on `SNOWFLAKE_SAMPLE_DATA` |
| `--schedule` | CREATE TASK on the schema, EXECUTE TASK on the account |

If the sample database is missing, an administrator can add it:

```sql
CREATE DATABASE SNOWFLAKE_SAMPLE_DATA FROM SHARE SFC_SAMPLES.SAMPLE_DATA;
GRANT IMPORTED PRIVILEGES ON DATABASE SNOWFLAKE_SAMPLE_DATA TO ROLE MY_ROLE;
```

## Clean up

```sql
DROP TASK IF EXISTS TPCH_DEMO.PYSPARK.TPCH_CUSTOMER_REVENUE_TASK;
DROP CODE BUNDLE TPCH_DEMO.PYSPARK.TPCH_CUSTOMER_REVENUE;
DROP STAGE TPCH_DEMO.PYSPARK.NOTEBOOK_DEPLOY;
DROP TABLE TPCH_DEMO.PYSPARK.TPCH_TOP_CUSTOMERS;
DROP TABLE TPCH_DEMO.PYSPARK.TPCH_MONTHLY_SEGMENT_REVENUE;
```
