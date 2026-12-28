"""Checks how the job picks its Spark session."""

import os
import subprocess
import sys

import main as job
import pytest
import spark_platforms


def test_job_uses_snowflake_unless_told_otherwise():
    args = job.parse_args(["--source", "s", "--target", "t"])
    assert isinstance(
        spark_platforms.get_platform(args.platform), spark_platforms.SnowflakePlatform
    )


def test_snowflake_session_comes_from_snowpark_connect(spark, fake_snowpark_connect):
    assert spark_platforms.SnowflakePlatform().create_session() is spark


def test_unknown_platform_is_rejected():
    with pytest.raises(ValueError, match="Choose from: local, snowflake"):
        spark_platforms.get_platform("mars")


def test_a_new_platform_needs_only_a_class_and_an_entry(spark, sample_tables, monkeypatch):
    class NewPlatform(spark_platforms.SparkPlatform):
        name = "new"

        def create_session(self):
            return spark

    monkeypatch.setitem(spark_platforms.PLATFORMS, NewPlatform.name, NewPlatform)
    job.main(["--platform", "new", "--source", "tpch_src", "--target", "tpch_out"])
    assert spark.table("tpch_out.TPCH_TOP_CUSTOMERS").count() == 3


def test_entry_point_does_not_import_pyspark_before_the_session():
    code = "import sys, main; sys.exit('pyspark' in sys.modules)"
    env = {**os.environ, "PYTHONPATH": os.path.dirname(job.__file__)}
    assert subprocess.run([sys.executable, "-c", code], env=env, check=False).returncode == 0
