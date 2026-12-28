"""Shared fixtures: a local Spark session and the sample data. No Snowflake needed."""

import sys
import types

import pytest

import run_local

run_local.prepare_environment()


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark session, created the same way as in the job."""
    from spark_platforms import LocalPlatform

    config = run_local.spark_config(tmp_path_factory.mktemp("warehouse"))
    session = LocalPlatform("local[2]", config).create_session()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def tables(spark):
    """Sample TPC-H DataFrames, keyed by table name."""
    return run_local.sample_dataframes(spark)


@pytest.fixture(scope="session")
def sales(tables):
    """One row per order, as built by the transformations."""
    import tpch_revenue as t

    return t.build_sales(
        tables["ORDERS"],
        t.net_revenue_per_order(tables["LINEITEM"]),
        tables["CUSTOMER"],
        tables["NATION"],
        tables["REGION"],
    )


@pytest.fixture
def sample_tables(spark):
    """Fresh source tables in tpch_src, and an empty tpch_out."""
    run_local.create_sample_tables(spark)


@pytest.fixture
def fake_snowpark_connect(spark, monkeypatch):
    """Make ``snowpark_connect.init_spark_session()`` return the local session."""
    module = types.ModuleType("snowflake.snowpark_connect")
    module.init_spark_session = lambda: spark
    package = types.ModuleType("snowflake")
    package.snowpark_connect = module
    monkeypatch.setitem(sys.modules, "snowflake", package)
    monkeypatch.setitem(sys.modules, "snowflake.snowpark_connect", module)
