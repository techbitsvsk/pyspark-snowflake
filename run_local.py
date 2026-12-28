"""Run the revenue job on local Spark with a few rows of sample data.

    python run_local.py

No Snowflake account is needed. The tables live in a temporary folder and are deleted
at the end. The tests use the same setup and sample data.
"""

from __future__ import annotations

import os
import sys
import tempfile
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

from dotenv import load_dotenv

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

ROOT = Path(__file__).resolve().parent
SOURCE = "tpch_src"
TARGET = "tpch_out"

# Net revenue: order 1 = 280, order 2 = 100, order 3 = 420, order 4 = 50.
SAMPLE_TABLES = {
    "REGION": ([(3, "EUROPE")], "R_REGIONKEY INT, R_NAME STRING"),
    "NATION": (
        [(7, "GERMANY", 3), (23, "UNITED KINGDOM", 3)],
        "N_NATIONKEY INT, N_NAME STRING, N_REGIONKEY INT",
    ),
    "CUSTOMER": (
        [
            (10, "Customer#10", 23, "BUILDING"),
            (11, "Customer#11", 23, "BUILDING"),
            (12, "Customer#12", 7, "MACHINERY"),
            (13, "Customer#13", 7, "MACHINERY"),  # never ordered
        ],
        "C_CUSTKEY INT, C_NAME STRING, C_NATIONKEY INT, C_MKTSEGMENT STRING",
    ),
    "ORDERS": (
        [
            (1, 10, date(1995, 1, 5)),
            (2, 10, date(1995, 1, 31)),
            (3, 11, date(1995, 2, 1)),
            (4, 12, date(1995, 1, 15)),
        ],
        "O_ORDERKEY INT, O_CUSTKEY INT, O_ORDERDATE DATE",
    ),
    "LINEITEM": (
        [
            (1, Decimal("100.00"), Decimal("0.00")),
            (1, Decimal("200.00"), Decimal("0.10")),
            (2, Decimal("100.00"), Decimal("0.00")),
            (3, Decimal("420.00"), Decimal("0.00")),
            (4, Decimal("100.00"), Decimal("0.50")),
        ],
        "L_ORDERKEY INT, L_EXTENDEDPRICE DECIMAL(12,2), L_DISCOUNT DECIMAL(12,2)",
    ),
}


def prepare_environment() -> None:
    """Load ``.env`` and set what local Spark needs. Call this before starting Spark."""
    load_dotenv(ROOT / ".env")
    hadoop_home = os.environ.get("HADOOP_HOME")
    if os.name == "nt" and hadoop_home:  # Spark loads hadoop.dll from PATH
        hadoop_bin = os.path.join(hadoop_home, "bin")
        os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ["PATH"]
    os.environ["PYSPARK_PYTHON"] = sys.executable  # workers use the same Python
    os.environ.pop("SPARK_HOME", None)  # use the pinned pyspark, not a separate Spark install


def spark_config(warehouse_dir: str | Path) -> dict[str, str]:
    """Return Spark settings suited to very small data.

    Args:
        warehouse_dir: Folder where Spark stores its tables.

    Returns:
        Settings for ``LocalPlatform``.
    """
    return {
        "spark.sql.shuffle.partitions": "2",
        "spark.ui.enabled": "false",
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.sql.warehouse.dir": str(warehouse_dir),
    }


def sample_dataframes(spark: SparkSession) -> dict[str, DataFrame]:
    """Build the sample TPC-H tables.

    Args:
        spark: Local Spark session.

    Returns:
        One DataFrame per table, keyed by table name.
    """
    return {
        name: spark.createDataFrame(rows, schema) for name, (rows, schema) in SAMPLE_TABLES.items()
    }


def create_sample_tables(spark: SparkSession) -> None:
    """Recreate the source database with sample data, and an empty target database.

    Args:
        spark: Local Spark session.
    """
    for database in (SOURCE, TARGET):
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
        spark.sql(f"CREATE DATABASE {database}")
    for name, df in sample_dataframes(spark).items():
        df.write.saveAsTable(f"{SOURCE}.{name}")


def main() -> None:
    """Create the sample tables, run the job and show the results."""
    prepare_environment()
    sys.path[:0] = [str(ROOT / "bundle"), str(ROOT / "job")]

    from main import main as run_job
    from spark_platforms import LocalPlatform

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as warehouse_dir:
        spark = LocalPlatform("local[2]", spark_config(warehouse_dir)).create_session()
        try:
            create_sample_tables(spark)
            run_job(["--platform", LocalPlatform.name, "--source", SOURCE, "--target", TARGET])
            for table in ("TPCH_TOP_CUSTOMERS", "TPCH_MONTHLY_SEGMENT_REVENUE"):
                spark.table(f"{TARGET}.{table}").show(truncate=False)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
