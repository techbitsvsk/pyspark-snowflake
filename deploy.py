"""Deploy and run the TPC-H PySpark notebook on Snowflake, with no UI steps.

    python deploy.py --connection my_conn --warehouse MY_WH --dry-run
    python deploy.py --connection my_conn --warehouse MY_WH
    python deploy.py --connection my_conn --warehouse MY_WH --schedule "0 6 * * * Europe/London"

The connection comes from ~/.snowflake/connections.toml, so no credentials live here.
"""
import argparse
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from string import Template

BUNDLE_DIR = Path(__file__).parent / "bundle"
NOTEBOOK = "tpch_customer_revenue.ipynb"
MODULE = "tpch_revenue.py"
BUNDLE_NAME = "TPCH_CUSTOMER_REVENUE"
STAGE_NAME = "NOTEBOOK_DEPLOY"
TASK_NAME = "TPCH_CUSTOMER_REVENUE_TASK"
OUTPUTS = ("TPCH_TOP_CUSTOMERS", "TPCH_MONTHLY_SEGMENT_REVENUE")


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
    p = argparse.ArgumentParser(description="Deploy the TPC-H PySpark notebook to Snowflake")
    p.add_argument("--connection", default="default", help="name in connections.toml")
    p.add_argument("--warehouse", required=True, type=identifier, help="existing warehouse that runs the queries")
    p.add_argument("--role", type=identifier, help="defaults to the role on the connection")
    p.add_argument("--target", default="TPCH_DEMO.PYSPARK", type=two_part_name)
    p.add_argument("--source", default="SNOWFLAKE_SAMPLE_DATA.TPCH_SF1", type=two_part_name)
    p.add_argument("--compute-pool", default="SYSTEM_COMPUTE_POOL_CPU", type=identifier)
    p.add_argument("--runtime", default="V3-CPU-PY3.12", type=runtime_label)
    p.add_argument("--top-n", default=5, type=int)
    p.add_argument("--schedule", type=cron, help="also create a task on this cron schedule")
    p.add_argument("--no-create", action="store_true", help="the target database and schema already exist")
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


def render_spec(args):
    template = Template((BUNDLE_DIR / "code_bundle.yml").read_text())
    return template.substitute(
        COMPUTE_POOL=args.compute_pool, WAREHOUSE=args.warehouse, RUNTIME=args.runtime
    )


def deploy(run, args):
    database, _ = args.target.split(".")
    bundle = f"{args.target}.{BUNDLE_NAME}"
    stage = f"{args.target}.{STAGE_NAME}"
    version_path = f"@{stage}/{BUNDLE_NAME}/{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"

    if args.role:
        run(f"USE ROLE {args.role}")
    run(f"USE WAREHOUSE {args.warehouse}")

    # Fails early, before anything is created, if the sample data is not available.
    run(f"SELECT COUNT(*) AS REGIONS FROM {args.source}.REGION")

    if not args.no_create:
        run(f"CREATE DATABASE IF NOT EXISTS {database}")
        run(f"CREATE SCHEMA IF NOT EXISTS {args.target}")
    run(f"USE SCHEMA {args.target}")
    run(f"CREATE STAGE IF NOT EXISTS {stage}")

    # Each deploy gets its own stage folder, so earlier versions stay intact.
    with tempfile.TemporaryDirectory() as tmp:
        files = {
            NOTEBOOK: (BUNDLE_DIR / NOTEBOOK).read_text(encoding="utf-8"),
            MODULE: (BUNDLE_DIR / MODULE).read_text(encoding="utf-8"),
            "code_bundle.yml": render_spec(args),
        }
        for name, content in files.items():
            path = Path(tmp) / name
            path.write_text(content, encoding="utf-8")
            run(f"PUT 'file://{path.as_posix()}' '{version_path}' AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

    existing = {row["name"].upper() for row in run(f"SHOW CODE BUNDLES IN SCHEMA {args.target}")}
    if BUNDLE_NAME in existing:
        run(f"ALTER CODE BUNDLE {bundle} ADD VERSION FROM '{version_path}'")
    else:
        run(f"CREATE CODE BUNDLE {bundle} FROM '{version_path}'")

    execute_sql = (
        f"EXECUTE CODE BUNDLE {bundle}\n"
        f"  ENTRYPOINT = '{NOTEBOOK}'\n"
        f"  ARGUMENTS = ('--source', '{args.source}', '--target', '{args.target}', '--top-n', '{args.top_n}')"
    )

    if not args.no_run:
        run(execute_sql)  # waits for the notebook, and raises if it fails
        for table in OUTPUTS:
            for row in run(f"SELECT COUNT(*) AS ROW_COUNT FROM {args.target}.{table}"):
                print(f"-- {table}: {row['row_count']} rows")

    if args.schedule:
        task = f"{args.target}.{TASK_NAME}"
        run(
            f"CREATE OR REPLACE TASK {task}\n"
            f"  WAREHOUSE = {args.warehouse}\n"
            f"  SCHEDULE = 'USING CRON {args.schedule}'\n"
            f"AS\n{execute_sql}"
        )
        run(f"ALTER TASK {task} RESUME")


def main():
    args = parse_args()
    if args.dry_run:
        deploy(Runner(None), args)
        print("\n-- Dry run only. On a redeploy, CREATE CODE BUNDLE becomes ALTER CODE BUNDLE ... ADD VERSION.")
        return

    import snowflake.connector

    with snowflake.connector.connect(connection_name=args.connection) as conn:
        deploy(Runner(conn), args)
    print("\n-- Done")


if __name__ == "__main__":
    main()
