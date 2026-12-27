"""Deploy and run the TPC-H PySpark notebook, or its production job, with no UI steps.

    python deploy.py --connection my_conn --warehouse MY_WH --dry-run
    python deploy.py --connection my_conn --warehouse MY_WH
    python deploy.py --connection my_conn --warehouse MY_WH --schedule "0 6 * * * Europe/London"
    python deploy.py --connection prod --job --target TPCH_PROD.PYSPARK

The connection comes from ~/.snowflake/connections.toml, so no credentials live here.
Defaults can be set in .env (see .env.example).
"""
import argparse
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from string import Template
from typing import NamedTuple

ROOT = Path(__file__).parent
STAGE_NAME = "NOTEBOOK_DEPLOY"
OUTPUTS = ("TPCH_TOP_CUSTOMERS", "TPCH_MONTHLY_SEGMENT_REVENUE")


class Workload(NamedTuple):
    bundle: str
    entrypoint: Path
    spec: Path

    @property
    def task(self):
        return f"{self.bundle}_TASK"


MODULE = ROOT / "bundle" / "tpch_revenue.py"  # shared by both
NOTEBOOK = Workload(
    "TPCH_CUSTOMER_REVENUE", ROOT / "bundle" / "tpch_customer_revenue.ipynb", ROOT / "bundle" / "code_bundle.yml"
)
JOB = Workload("TPCH_REVENUE_JOB", ROOT / "job" / "main.py", ROOT / "job" / "code_bundle.yml")


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", value):
        raise argparse.ArgumentTypeError(f"{value!r} is not a plain Snowflake identifier")
    return value.upper()


def two_part_name(value):
    parts = value.split(".")
    if len(parts) != 2:
        raise argparse.ArgumentTypeError("expected DATABASE.SCHEMA")
    return ".".join(identifier(p) for p in parts)


def runtime_label(value):
    if not re.fullmatch(r"[A-Za-z0-9.\-]+", value):
        raise argparse.ArgumentTypeError(f"{value!r} is not a runtime label")
    return value


def cron(value):
    if not re.fullmatch(r"(?:[\w*/,\-]+ ){5}[\w/+\-]+", value):
        raise argparse.ArgumentTypeError('expected five cron fields and a time zone, e.g. "0 6 * * * Europe/London"')
    return value


def parse_args(argv=None):
    env = os.environ.get
    warehouse = env("SNOWFLAKE_WAREHOUSE") or None
    p = argparse.ArgumentParser(description="Deploy the TPC-H PySpark notebook to Snowflake")
    p.add_argument("--connection", default=env("SNOWFLAKE_DEFAULT_CONNECTION_NAME") or "default", help="name in connections.toml")
    p.add_argument(
        "--warehouse", default=warehouse, required=not warehouse, type=identifier,
        help="existing warehouse that runs the queries",
    )
    p.add_argument("--role", default=env("SNOWFLAKE_ROLE") or "RW_FR", type=identifier, help="role to deploy and run with")
    p.add_argument("--target", default=env("TPCH_TARGET") or "TPCH_DEMO.PYSPARK", type=two_part_name)
    p.add_argument("--source", default="SNOWFLAKE_SAMPLE_DATA.TPCH_SF1", type=two_part_name)
    p.add_argument("--compute-pool", default=env("TPCH_COMPUTE_POOL") or "SYSTEM_COMPUTE_POOL_CPU", type=identifier)
    p.add_argument("--runtime", default=env("TPCH_RUNTIME") or "V3-CPU-PY3.12", type=runtime_label)
    p.add_argument("--job", action="store_true", help="deploy the production job, which needs no compute pool")
    p.add_argument("--client-version", default="1.51.0", type=runtime_label, help="snowpark-connect version for --job")
    p.add_argument("--top-n", default=5, type=int)
    p.add_argument("--schedule", type=cron, help="also create a task on this cron schedule")
    p.add_argument("--error-integration", type=identifier, help="notification integration to alert when the task fails")
    p.add_argument("--no-run", action="store_true", help="deploy only")
    p.add_argument("--dry-run", action="store_true", help="print the SQL without connecting")
    return p.parse_args(argv)


class Runner:
    """Prints each statement, and executes it unless this is a dry run."""

    def __init__(self, conn):
        self.cur = conn.cursor() if conn else None

    def __call__(self, sql):
        print(f"\n{sql};")
        if not self.cur:
            return []
        self.cur.execute(sql)
        columns = [c[0].lower() for c in self.cur.description or []]
        return [dict(zip(columns, row)) for row in self.cur.fetchall()]


def render_spec(args, version_path):
    workload = JOB if args.job else NOTEBOOK
    return Template(workload.spec.read_text(encoding="utf-8")).substitute(
        COMPUTE_POOL=args.compute_pool,
        WAREHOUSE=args.warehouse,
        RUNTIME=args.runtime,
        CLIENT_VERSION=args.client_version,
        VERSION_PATH=version_path,
    )


def deploy(run, args):
    workload = JOB if args.job else NOTEBOOK
    bundle = f"{args.target}.{workload.bundle}"
    stage = f"{args.target}.{STAGE_NAME}"
    version_path = f"@{stage}/{workload.bundle}/{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"

    run(f"USE ROLE {args.role}")
    run(f"USE WAREHOUSE {args.warehouse}")

    # Fails early, before anything is created, if the sample data is not available.
    run(f"SELECT COUNT(*) AS REGIONS FROM {args.source}.REGION")

    run(f"USE SCHEMA {args.target}")
    run(f"CREATE STAGE IF NOT EXISTS {stage}")

    # Each deploy gets its own stage folder, so earlier versions stay intact.
    with tempfile.TemporaryDirectory() as tmp:
        files = {
            workload.entrypoint.name: workload.entrypoint.read_text(encoding="utf-8"),
            MODULE.name: MODULE.read_text(encoding="utf-8"),
            "code_bundle.yml": render_spec(args, version_path),
        }
        for name, content in files.items():
            path = Path(tmp) / name
            path.write_text(content, encoding="utf-8")
            run(f"PUT 'file://{path.as_posix()}' '{version_path}' AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

    existing = {row["name"].upper() for row in run(f"SHOW CODE BUNDLES IN SCHEMA {args.target}")}
    if workload.bundle in existing:
        run(f"ALTER CODE BUNDLE {bundle} ADD VERSION FROM '{version_path}'")
    else:
        run(f"CREATE CODE BUNDLE {bundle} FROM '{version_path}'")

    execute_sql = (
        f"EXECUTE CODE BUNDLE {bundle}\n"
        f"  ENTRYPOINT = '{workload.entrypoint.name}'\n"
        f"  ARGUMENTS = ('--source', '{args.source}', '--target', '{args.target}', '--top-n', '{args.top_n}')"
    )

    if not args.no_run:
        run(execute_sql)  # waits for the run, and raises if it fails
        for table in OUTPUTS:
            for row in run(f"SELECT COUNT(*) AS ROW_COUNT FROM {args.target}.{table}"):
                print(f"-- {table}: {row['row_count']} rows")

    if args.schedule:
        task = f"{args.target}.{workload.task}"
        alert = f"  ERROR_INTEGRATION = {args.error_integration}\n" if args.error_integration else ""
        run(
            f"CREATE OR REPLACE TASK {task}\n"
            f"  WAREHOUSE = {args.warehouse}\n"
            f"  SCHEDULE = 'USING CRON {args.schedule}'\n"
            f"  USER_TASK_TIMEOUT_MS = 3600000\n"  # stop a stuck run after an hour
            f"  TASK_AUTO_RETRY_ATTEMPTS = 1\n"
            f"  SUSPEND_TASK_AFTER_NUM_FAILURES = 3\n"
            f"{alert}"
            f"AS\n{execute_sql}"
        )
        run(f"ALTER TASK {task} RESUME")


def main():
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).parent / ".env")
    args = parse_args()
    if args.dry_run:
        deploy(Runner(None), args)
        print("\n-- Dry run only. On a redeploy, CREATE CODE BUNDLE becomes ALTER CODE BUNDLE ... ADD VERSION.")
        return

    import snowflake.connector

    # Snowflake CLI reads this variable for an encrypted key, but the Python connector does not.
    passphrase = os.environ.get("PRIVATE_KEY_PASSPHRASE")
    options = {"private_key_file_pwd": passphrase} if passphrase else {}

    with snowflake.connector.connect(connection_name=args.connection, **options) as conn:
        deploy(Runner(conn), args)
    print("\n-- Done")


if __name__ == "__main__":
    main()
