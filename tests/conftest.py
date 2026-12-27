"""Local Spark session and a tiny hand-checked TPC-H data set. No Snowflake needed."""
import os
import sys
from datetime import date
from decimal import Decimal as D
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "bundle")]
os.environ["PYSPARK_PYTHON"] = sys.executable  # workers use the same Python


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]")
        .appName("tpch-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def tables(spark):
    """Net revenue: order 1 = 280, order 2 = 100, order 3 = 420, order 4 = 50."""
    rows = {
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
                (1, D("100.00"), D("0.00")),
                (1, D("200.00"), D("0.10")),
                (2, D("100.00"), D("0.00")),
                (3, D("420.00"), D("0.00")),
                (4, D("100.00"), D("0.50")),
            ],
            "L_ORDERKEY INT, L_EXTENDEDPRICE DECIMAL(12,2), L_DISCOUNT DECIMAL(12,2)",
        ),
    }
    return {name: spark.createDataFrame(data, schema) for name, (data, schema) in rows.items()}


@pytest.fixture(scope="session")
def sales(tables):
    import tpch_revenue as t

    return t.build_sales(
        tables["ORDERS"],
        t.net_revenue_per_order(tables["LINEITEM"]),
        tables["CUSTOMER"],
        tables["NATION"],
        tables["REGION"],
    )
