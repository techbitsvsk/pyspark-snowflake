# TPC-H PySpark notebook on Snowflake

> [!NOTE]
> **What:** a working example of running PySpark inside Snowflake. It reads the [TPC-H sample data](https://docs.snowflake.com/en/user-guide/sample-data-tpch) and writes two tables: the top customers in each nation, and monthly revenue by market segment. The calculations are in [bundle/tpch_revenue.py](bundle/tpch_revenue.py).
>
> **Why:** to keep your PySpark code without running a Spark cluster. [Snowpark Connect](https://docs.snowflake.com/en/developer-guide/snowpark-connect/snowpark-connect-apache-spark) runs the Spark queries on a Snowflake warehouse, and [Code Bundles](https://docs.snowflake.com/en/developer-guide/snowpark-connect/snowpark-connect-submit-code-bundle) are Snowflake's recommended way to run Spark batch jobs. One script, [deploy.py](deploy.py), deploys and runs it, and the [tests](tests) run on your own machine.

Follow the steps in order. Each block can be copied and pasted. Where there are two versions, use the one for your shell, and paste one block at a time.

## Contents

- [Before you start](#before-you-start)
- [Step 1. Get your details from Snowflake](#step-1-get-your-details-from-snowflake)
- [Step 2. Set your values](#step-2-set-your-values)
- [Step 3. Connect](#step-3-connect)
- [Step 4. Deploy and run the notebook](#step-4-deploy-and-run-the-notebook)
- [Step 5. See the results](#step-5-see-the-results)
- [How to run the PySpark jobs](#how-to-run-the-pyspark-jobs)
  - [Option 1. On demand](#option-1-on-demand)
  - [Production setup](#production-setup)
  - [Option 2. Schedule](#option-2-schedule)
  - [Option 3. Airflow](#option-3-airflow)
  - [Option 4. File arrival](#option-4-file-arrival)
  - [Check a run](#check-a-run)
- [Reference](#reference)
  - [Answers for the `snow connection add` prompts](#answers-for-the-snow-connection-add-prompts)
  - [Roles](#roles)
  - [Create a key or token](#create-a-key-or-token)
  - [Deploy options](#deploy-options)
  - [Save your settings in `.env`](#save-your-settings-in-env)
  - [Files](#files)
  - [Run on another platform](#run-on-another-platform)
  - [Run the tests locally](#run-the-tests-locally)
  - [Spark version](#spark-version)
  - [Privileges](#privileges)
  - [Problems and fixes](#problems-and-fixes)
  - [Keep these private](#keep-these-private)
  - [Clean up](#clean-up)

## Before you start

This guide assumes that you already have:

- A database and a warehouse. The examples use `TPCH_DEMO` and `COMPUTE_WH`.
- The `RW_FR` role, granted to your user. See [Roles](#roles).
- **Either** a private key file **or** a programmatic access token (PAT) for that user. See [Create a key or token](#create-a-key-or-token) if you have neither.
- [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index). To install it, run `winget install Snowflake.SnowflakeCLI`.
- Python 3.12.

If you use a token, save it as the only line in a text file, such as `sf_token.txt` in your `.ssh` folder.

## Step 1. Get your details from Snowflake

Run this in a Snowflake worksheet:

```sql
SELECT
  CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS ACCOUNT,
  CURRENT_USER() AS USER_NAME;
```

## Step 2. Set your values

Change the first two values, and the path to your key or token file. Use the same window for every step.

**PowerShell**

```powershell
$ACCOUNT   = "myorg-myaccount"
$SF_USER   = "MY_USER"
$ROLE      = "RW_FR"
$WAREHOUSE = "COMPUTE_WH"
$KEY       = "$HOME\.ssh\sf_key.p8"
$TOKEN_FILE = "$HOME\.ssh\sf_token.txt"
$env:PYTHONUTF8 = "1"
```

**Command Prompt**

```bat
set "ACCOUNT=myorg-myaccount"
set "SF_USER=MY_USER"
set "ROLE=RW_FR"
set "WAREHOUSE=COMPUTE_WH"
set "KEY=%USERPROFILE%\.ssh\sf_key.p8"
set "TOKEN_FILE=%USERPROFILE%\.ssh\sf_token.txt"
set "PYTHONUTF8=1"
```

## Step 3. Connect

Use **one** of these. Everything after this step is the same for both.

### With a private key

**PowerShell**

```powershell
snow connection add --connection-name my_conn --account $ACCOUNT --user $SF_USER --role $ROLE --warehouse $WAREHOUSE --authenticator SNOWFLAKE_JWT --private-key-file $KEY --no-interactive
```

If the key has a passphrase:

```powershell
$env:PRIVATE_KEY_PASSPHRASE = Read-Host "Key passphrase"
```

**Command Prompt**

```bat
snow connection add --connection-name my_conn --account %ACCOUNT% --user %SF_USER% --role %ROLE% --warehouse %WAREHOUSE% --authenticator SNOWFLAKE_JWT --private-key-file "%KEY%" --no-interactive
```

If the key has a passphrase. It is shown as you type:

```bat
set /p "PRIVATE_KEY_PASSPHRASE=Key passphrase: "
```

Set the passphrase again in every new window.

### With a token

**PowerShell**

```powershell
snow connection add --connection-name my_conn --account $ACCOUNT --user $SF_USER --role $ROLE --warehouse $WAREHOUSE --authenticator PROGRAMMATIC_ACCESS_TOKEN --token-file-path $TOKEN_FILE --no-interactive
```

**Command Prompt**

```bat
snow connection add --connection-name my_conn --account %ACCOUNT% --user %SF_USER% --role %ROLE% --warehouse %WAREHOUSE% --authenticator PROGRAMMATIC_ACCESS_TOKEN --token-file-path "%TOKEN_FILE%" --no-interactive
```

When the token expires, replace the line in the file. The connection stays the same.

### Test it

```
snow connection test --connection my_conn
```

The test should show `Status` as `OK`.

## Step 4. Deploy and run the notebook

Unzip the repo, then change the first line to its folder.

**PowerShell**

```powershell
cd "$HOME\Downloads\tpch-pyspark-snowflake"
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install snowflake-connector-python==4.8.1 python-dotenv==1.2.5
```

Print the SQL first, without connecting:

```powershell
.venv\Scripts\python deploy.py --connection my_conn --warehouse $WAREHOUSE --dry-run
```

Deploy and run:

```powershell
.venv\Scripts\python deploy.py --connection my_conn --warehouse $WAREHOUSE
```

**Command Prompt**

```bat
cd /d "%USERPROFILE%\Downloads\tpch-pyspark-snowflake"
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install snowflake-connector-python==4.8.1 python-dotenv==1.2.5
```

Print the SQL first, without connecting:

```bat
.venv\Scripts\python deploy.py --connection my_conn --warehouse %WAREHOUSE% --dry-run
```

Deploy and run:

```bat
.venv\Scripts\python deploy.py --connection my_conn --warehouse %WAREHOUSE%
```

This uploads the files, runs the notebook and prints the row counts. Run the same command again after you change the code.

## Step 5. See the results

```sql
SELECT * FROM TPCH_DEMO.PYSPARK.TPCH_TOP_CUSTOMERS ORDER BY NATION, NATION_RANK;
SELECT * FROM TPCH_DEMO.PYSPARK.TPCH_MONTHLY_SEGMENT_REVENUE ORDER BY MARKET_SEGMENT, ORDER_MONTH;
```

---

# How to run the PySpark jobs

Every option runs the same PySpark code and writes the same two tables. Do steps 1 to 3 first.

| Option | Starts when | Use it for |
|---|---|---|
| [1. On demand](#option-1-on-demand) | You run it | Running it whenever you need it |
| [2. Schedule](#option-2-schedule) | At a set time | Daily reports |
| [3. Airflow](#option-3-airflow) | Airflow reaches it in the pipeline | Orchestrating many jobs |
| [4. File arrival](#option-4-file-arrival) | A file lands in cloud storage | Irregular data |

Automate with only one of options 2, 3 and 4. Two runs at once would write to the same tables.

## Option 1. On demand

**Scenario:** you need to run it now, for example to explore the data, refresh the results or release a code change.

| Run with | Command | Best for |
|---|---|---|
| Notebook | `python deploy.py --connection my_conn --warehouse COMPUTE_WH` | Exploring, step by step |
| Code Bundle | `python deploy.py --connection my_conn --warehouse COMPUTE_WH --job` | Live reports |

Each command deploys the latest code and runs it once. To deploy without running, add `--no-run`.

The Code Bundle runs `job/main.py`. It checks the results before replacing the live tables, and keeps the old results if a check fails. The notebook replaces them first.

## Production setup

Do this once, before options 2 to 4. The `TPCH_PROD` database, the `TPCH_PROD_WH` warehouse, and a production user with the `RW_FR` role and a key or token must already exist.

1. Run [sql/setup_prod.sql](sql/setup_prod.sql) as `ACCOUNTADMIN`.
2. Add a connection called `tpch_prod`, as in step 3, using the production user and warehouse.
3. Deploy the job:

   ```
   python deploy.py --connection tpch_prod --warehouse TPCH_PROD_WH --target TPCH_PROD.PYSPARK --job
   ```

Options 2 to 4 run whatever this last deployed, so run it again after every code change.

## Option 2. Schedule

**Scenario:** a report must be ready every morning.

```
python deploy.py --connection tpch_prod --warehouse TPCH_PROD_WH --target TPCH_PROD.PYSPARK --job --schedule "0 6 * * * Europe/London"
```

It retries once after a failure, and stops after three failures in a row. To be alerted, add `--error-integration` with the name of a [notification integration](https://docs.snowflake.com/en/user-guide/tasks-errors).

```sql
ALTER TASK TPCH_PROD.PYSPARK.TPCH_REVENUE_JOB_TASK SUSPEND;  -- pause
ALTER TASK TPCH_PROD.PYSPARK.TPCH_REVENUE_JOB_TASK RESUME;   -- restart
```

## Option 3. Airflow

**Scenario:** you orchestrate many jobs, in sequence, in parallel or with branches.

1. Deploy the job, as in [Production setup](#production-setup).
2. In Airflow, install `apache-airflow-providers-snowflake`.
3. Add a Snowflake connection called `snowflake_tpch`. Set Login to the production user, Password to the key's passphrase or the token, and Extra to:

   ```json
   {
     "account": "myorg-myaccount",
     "warehouse": "TPCH_PROD_WH",
     "database": "TPCH_PROD",
     "role": "RW_FR",
     "private_key_file": "/path/on/airflow/sf_key.p8"
   }
   ```

   For a token, replace the `private_key_file` line with `"authenticator": "programmatic_access_token"`.

4. Copy [orchestration/airflow_dag.py](orchestration/airflow_dag.py) to your `dags` folder and switch it on.

Then place it in your pipeline:

```python
load >> revenue_job >> report                    # sequence
[load_orders, load_items] >> revenue_job         # wait for several jobs
revenue_job >> choose_next >> [report, alert]    # branch, using @task.branch
```

To pause it, switch the DAG off.

## Option 4. File arrival

**Scenario:** a file lands in S3, Azure Blob Storage or Google Cloud Storage, and the job runs.

You need your own TPC-H tables, and an external stage that [refreshes automatically](https://docs.snowflake.com/en/user-guide/data-load-dirtables-auto) when files arrive. The stage holds the files in `orders/` and `lineitem/` folders. Upload orders before their line items.

1. Give `RW_FR` access, as `ACCOUNTADMIN`:

   ```sql
   GRANT USAGE ON DATABASE MY_DB TO ROLE RW_FR;
   GRANT USAGE ON SCHEMA MY_DB.TPCH TO ROLE RW_FR;
   GRANT USAGE ON STAGE MY_DB.TPCH.FILES TO ROLE RW_FR;
   GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA MY_DB.TPCH TO ROLE RW_FR;
   ```

2. Deploy the job, as in [Production setup](#production-setup), adding `--source MY_DB.TPCH`.
3. Change the names in [orchestration/event_trigger.sql](orchestration/event_trigger.sql) and run it.

If a run fails, fix the cause and deploy again with step 2. The same file doesn't start a second run.

```sql
ALTER TASK TPCH_PROD.PYSPARK.TPCH_REVENUE_JOB_ON_FILE SUSPEND;  -- pause
ALTER TASK TPCH_PROD.PYSPARK.TPCH_REVENUE_JOB_ON_FILE RESUME;   -- restart
```

## Check a run

```sql
SELECT START_TIME, END_TIME, STATUS, ERROR_MESSAGE
FROM TABLE(SNOWFLAKE.INFORMATION_SCHEMA.CODE_BUNDLE_HISTORY(
  BUNDLE_NAME => 'TPCH_PROD.PYSPARK.TPCH_REVENUE_JOB'))
ORDER BY START_TIME DESC;
```

If a check failed, the rejected results are in the tables ending in `_STAGING`.

---

# Reference

## Answers for the `snow connection add` prompts

Step 3 skips these prompts. If you run `snow connection add` without options, enter:

| Prompt | Enter |
|---|---|
| Connection name | `my_conn` |
| Account | The `ACCOUNT` value from step 1 |
| User | The `USER_NAME` value from step 1 |
| Password | Blank |
| Role | `RW_FR` |
| Warehouse | `COMPUTE_WH` |
| Database | Blank, or `SNOWFLAKE_SAMPLE_DATA` |
| Schema | Blank, or `TPCH_SF1` |
| Host, port, protocol, region | Blank. They are worked out from the account |
| Authenticator | `SNOWFLAKE_JWT` for a key, `PROGRAMMATIC_ACCESS_TOKEN` for a token |
| Private key file | Full path to the key, or blank for a token |
| Token file path | Full path to the token file, or blank for a key |
| Workload identity provider, secondary roles | Blank |

The host is `<account>.snowflakecomputing.com`.

## Roles

You need a database and a warehouse that already exist. This guide uses `TPCH_DEMO` and `COMPUTE_WH`. If yours have other names, change them in `sql/setup_roles.sql` and in the commands below, and add `--target YOUR_DB.PYSPARK` when you deploy.

An administrator does this once. Open [sql/setup_roles.sql](sql/setup_roles.sql), change `MY_USER` to your user name, and run it as `ACCOUNTADMIN`. It creates the `PYSPARK` schema and two functional roles, and gives them access:

| Role | For | Can use | Can do |
|---|---|---|---|
| `RW_FR` | People and services that deploy and run the project | Warehouse and compute pool | Read the source, write the results, schedule runs |
| `RO_FR` | Analysts | Warehouse | Read the results only |

Everything in this guide runs as `RW_FR`.

## Create a key or token

You need one of these, not both. A token for a person works only if a network policy applies to that user, so a key is often simpler.

### Private key

Set the values in step 2 first. If `openssl` is not recognized, use the one that comes with Git for Windows:

```powershell
$env:Path += ";C:\Program Files\Git\usr\bin"
```

```bat
set "PATH=%PATH%;C:\Program Files\Git\usr\bin"
```

Then create the key. This asks you to choose a passphrase, then asks for it again to make the public key.

**PowerShell**

```powershell
mkdir "$HOME\.ssh" -Force | Out-Null
if (-not (Test-Path $KEY)) { openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -aes-256-cbc -out $KEY }
openssl pkey -in $KEY -pubout -out "$HOME\.ssh\sf_key.pub"
$PUB = -join (Get-Content "$HOME\.ssh\sf_key.pub" | Where-Object { $_ -notmatch "-----" })
"ALTER USER `"$SF_USER`" SET RSA_PUBLIC_KEY = '$PUB';" | Set-Clipboard
```

**Command Prompt**

```bat
if not exist "%USERPROFILE%\.ssh" mkdir "%USERPROFILE%\.ssh"
if not exist "%KEY%" openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -aes-256-cbc -out "%KEY%"
```

```bat
openssl pkey -in "%KEY%" -pubout -out "%USERPROFILE%\.ssh\sf_key.pub"
```

```bat
for /f "delims=" %K in ('openssl pkey -pubin -in "%USERPROFILE%\.ssh\sf_key.pub" -outform DER ^| openssl base64 -A') do @echo ALTER USER "%SF_USER%" SET RSA_PUBLIC_KEY = '%K'; > "%USERPROFILE%\.ssh\sf_key.sql"
clip < "%USERPROFILE%\.ssh\sf_key.sql"
```

The clipboard now holds a complete `ALTER USER` statement. Paste it into the Snowflake worksheet and run it.

If your user already has a key that something else uses, change `RSA_PUBLIC_KEY` to `RSA_PUBLIC_KEY_2` before you run it.

### Token

```sql
ALTER USER MY_USER ADD PROGRAMMATIC ACCESS TOKEN TPCH_TOKEN
  ROLE_RESTRICTION = 'RW_FR'
  DAYS_TO_EXPIRY = 15;
```

Copy `token_secret` from the result straight away, because Snowflake shows it only once.

## Deploy options

| Option | Default | Use |
|---|---|---|
| `--source` | `SNOWFLAKE_SAMPLE_DATA.TPCH_SF1` | Database and schema to read. `TPCH_SF10` is ten times bigger |
| `--target` | `TPCH_DEMO.PYSPARK` | Database and schema to write |
| `--top-n` | `5` | Customers per nation |
| `--role` | `RW_FR` | Role to deploy and run with |
| `--compute-pool` | `SYSTEM_COMPUTE_POOL_CPU` | Where the notebook's Python runs |
| `--runtime` | `V3-CPU-PY3.12` | Snowflake container runtime |
| `--job` | Off | Deploy the production job in place of the notebook |
| `--client-version` | `1.51.0` | Snowpark Connect version for `--job` |
| `--error-integration` | None | Notification integration for failed scheduled runs |
| `--schedule` | None | Daily or other runs, such as `"0 6 * * * Europe/London"` |
| `--no-run` | Off | Deploy without running |
| `--dry-run` | Off | Print the SQL only |

## Save your settings in `.env`

This is optional. It saves typing the same options on every deploy. Copy the template, then edit `.env`:

```bat
copy .env.example .env
```

| Setting | Same as |
|---|---|
| `SNOWFLAKE_DEFAULT_CONNECTION_NAME` | `--connection`. Set it to `my_conn` |
| `SNOWFLAKE_WAREHOUSE` | `--warehouse` |
| `SNOWFLAKE_ROLE` | `--role` |
| `TPCH_TARGET` | `--target` |
| `TPCH_COMPUTE_POOL` | `--compute-pool` |
| `TPCH_RUNTIME` | `--runtime` |
| `JAVA_HOME`, `HADOOP_HOME` | Used by the local tests only |

You can then deploy with `.venv\Scripts\python deploy.py`. Command line options override variables set in your shell, and those override `.env`. Git ignores `.env`, but still keep passwords, tokens and passphrases out of it.

## Files

```
bundle/
  tpch_customer_revenue.ipynb   the notebook (read, transform, write, reconcile)
  tpch_revenue.py               the PySpark transformations it imports
  code_bundle.yml               compute pool, warehouse and runtime
job/
  main.py                       starts the production job on the chosen platform
  revenue_job.py                RevenueJob: read, transform, check, publish
  spark_platforms.py            creates the Spark session: local or Snowflake
  code_bundle.yml               warehouse job settings
sql/setup_roles.sql             one-time setup of the RW_FR and RO_FR roles
sql/setup_prod.sql              production access and service user
orchestration/                  optional Airflow DAG and file trigger
tests/                          local tests, no Snowflake account needed
deploy.py                       upload, create or update, run, schedule
run_local.py                    runs the job on local Spark with sample data
pyproject.toml                  test and code style settings
.env.example                    template for .env, your local settings
environment.yml                 conda environment with Python 3.12 and Java 17
requirements-dev.txt            pinned packages for the tests and deploy.py
```

## Run on another platform

The same job runs on local Spark or Snowflake. Only the session differs, and `--platform` picks it. The default is `snowflake`.

After installing the packages in [Run the tests locally](#run-the-tests-locally), run the job on your machine with a few sample rows:

```bash
python run_local.py
```

**To add a platform,** for example Databricks:

1. Add a class to [job/spark_platforms.py](job/spark_platforms.py):

   ```python
   class DatabricksPlatform(SparkPlatform):
       """Databricks, using the session of the running job."""

       name = "databricks"

       def create_session(self) -> SparkSession:
           """Return the session that Databricks provides.

           Returns:
               The active session.
           """
           from pyspark.sql import SparkSession

           return SparkSession.builder.getOrCreate()
   ```

2. Add the class to `PLATFORMS` in the same file.
3. Run `job/main.py` there with `--platform databricks`, your `--source` and your `--target`. `bundle/tpch_revenue.py` must be on the Python path.

The job and calculations don't change, as long as they use only the DataFrame API. The Databricks class is an example and has not been tested there.

## Run the tests locally

You need Python 3.12 and Java 17. The tests ignore `SPARK_HOME`, so they always use the pinned PySpark.

**Windows**

Spark also needs `winutils.exe` and `hadoop.dll`. Set `HADOOP_HOME` in `.env` to the folder whose `bin` holds them, and `JAVA_HOME` to your Java 17 folder. Then, from the repo folder:

```bat
py -3.12 -m venv .venv
.venv\Scripts\python -m pip install -r requirements-dev.txt
.venv\Scripts\python -m pytest
```

**Linux, or WSL (Ubuntu 24.04) if you don't have the Hadoop files**

```bash
sudo apt update && sudo apt install -y openjdk-17-jdk python3-venv
python3 -m venv ~/tpch-venv
source ~/tpch-venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest
```

**Conda**

This installs Python and Java for you. On Windows you still need the Hadoop files.

```bash
conda env create -f environment.yml
conda activate tpch-pyspark
python -m pytest
```

**Check the code style**

Ruff checks PEP 8, Google-style docstrings, type hints and formatting. The rules are in `pyproject.toml`.

```bash
ruff check .
ruff format --check .
```

Local Spark is not Snowflake, and some functions behave differently. Do one real run after changing the transformations.

## Spark version

Container Runtime 3 is the latest Snowflake runtime. It uses the Spark 3.5 API, so there is no Spark 4 option for this notebook. The tests use PySpark 3.5.10, the latest 3.5 patch, because 3.5.6 and 3.5.7 have a known vulnerability (CVE-2026-32773). They also pass on Spark 4.3.0.

## Privileges

These are all the grants that `RW_FR` needs. [sql/setup_roles.sql](sql/setup_roles.sql) makes them for you. To use another role, grant it the same and pass it with `--role`.

| Grant | On | Needed for |
|---|---|---|
| USAGE | Warehouse | Everything |
| USAGE | Database | Everything |
| USAGE | Schema | Everything |
| CREATE STAGE | Schema | Uploading the code |
| CREATE CODE BUNDLE | Schema | Deploying the code |
| CREATE TABLE | Schema | Writing the results |
| IMPORTED PRIVILEGES | `SNOWFLAKE_SAMPLE_DATA` | Reading the sample data |
| USAGE | Compute pool | The notebook only |
| `SNOWFLAKE.PYPI_REPOSITORY_USER` | Database role | The production job only |
| CREATE TASK | Schema | Options 2 and 4 only |
| EXECUTE TASK | Account | Options 2 and 4 only |
| CREATE STREAM | Schema | Option 4 only |
| MONITOR | Warehouse and compute pool | Optional. Lets you see their activity |
| USAGE | Notification integration | Only with `--error-integration` |
| USAGE on the database and schema, SELECT on the tables | Your own source tables | Only with `--source` |
| USAGE on the stage, INSERT on the tables | Your own files and tables | Option 4 only |

`RW_FR` must also own any result tables that already exist, because each run replaces them.

## Problems and fixes

| Message | Fix |
|---|---|
| `Encoding mismatch detected` | A warning only. `PYTHONUTF8` in step 2 should silence it |
| Role does not exist or not authorized | Ask an administrator to grant `RW_FR` to your user. See [Roles](#roles) |
| Insufficient privileges on `TPCH_DEMO`, after an earlier deploy with another role | Run `sql/setup_roles.sql` again. It hands the existing tables over to `RW_FR`. Then deploy again, with `--schedule` if you use one |
| `JWT token is invalid` | Check the account and user, and that the user has the public key that matches your private key |
| `Could not load the private key`, or `Password was not given but private key is encrypted` | Wrong or missing passphrase. Set `PRIVATE_KEY_PASSPHRASE` again |
| Token rejected or expired | Create a new token and replace the line in the token file. A person also needs a network policy |
| Connection `my_conn` already exists | Run `snow connection remove my_conn`, then repeat step 3 |
| Compute pool does not exist or not authorized | Run `SHOW COMPUTE POOLS`, then pass one with `--compute-pool` |
| `SNOWFLAKE_SAMPLE_DATA` does not exist | Run the SQL below as `ACCOUNTADMIN` |

```sql
CREATE DATABASE SNOWFLAKE_SAMPLE_DATA FROM SHARE SFC_SAMPLES.SAMPLE_DATA;
GRANT IMPORTED PRIVILEGES ON DATABASE SNOWFLAKE_SAMPLE_DATA TO ROLE RW_FR;
```

## Keep these private

Never commit or share `sf_key.p8`, the token or the passphrase. The public key (`sf_key.pub`) is safe to share.

## Clean up

This permanently deletes everything the notebook deploy created:

```sql
DROP TASK IF EXISTS TPCH_DEMO.PYSPARK.TPCH_CUSTOMER_REVENUE_TASK;
DROP CODE BUNDLE TPCH_DEMO.PYSPARK.TPCH_CUSTOMER_REVENUE;
DROP STAGE TPCH_DEMO.PYSPARK.NOTEBOOK_DEPLOY;
DROP TABLE TPCH_DEMO.PYSPARK.TPCH_TOP_CUSTOMERS;
DROP TABLE TPCH_DEMO.PYSPARK.TPCH_MONTHLY_SEGMENT_REVENUE;
```