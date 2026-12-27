"""Runs every code cell of the notebook on local Spark, in place of Snowflake."""
import sys
import types

import nbformat
import pytest
from conftest import ROOT


@pytest.fixture
def run_notebook(spark, tables, monkeypatch):
    for db in ("tpch_src", "tpch_out"):
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
        spark.sql(f"CREATE DATABASE {db}")
    for name, df in tables.items():
        df.write.saveAsTable(f"tpch_src.{name}")

    # Stand in for Snowpark Connect, so the notebook gets the local session.
    fake = types.ModuleType("snowflake.snowpark_connect")
    fake.init_spark_session = lambda: spark
    package = types.ModuleType("snowflake")
    package.snowpark_connect = fake
    monkeypatch.setitem(sys.modules, "snowflake", package)
    monkeypatch.setitem(sys.modules, "snowflake.snowpark_connect", fake)
    argv = ["notebook", "--source", "tpch_src", "--target", "tpch_out", "--top-n", "1"]
    monkeypatch.setattr(sys, "argv", argv)

    def run():
        notebook = nbformat.read(ROOT / "bundle" / "tpch_customer_revenue.ipynb", as_version=4)
        scope = {}
        for cell in notebook.cells:
            if cell.cell_type == "code":
                exec(compile(cell.source, cell.id, "exec"), scope)

    return run


def test_notebook_writes_both_tables(spark, run_notebook):
    run_notebook()
    run_notebook()  # a second run overwrites and does not append
    assert spark.table("tpch_out.TPCH_TOP_CUSTOMERS").count() == 2
    assert spark.table("tpch_out.TPCH_MONTHLY_SEGMENT_REVENUE").count() == 3


def test_notebook_fails_when_revenue_is_lost(spark, run_notebook):
    # Order 99 has a line item but no order header, so the join drops its revenue.
    spark.sql("INSERT INTO tpch_src.LINEITEM VALUES (99, 500.00, 0.00)")
    with pytest.raises(ValueError, match="Reconciliation failed"):
        run_notebook()
