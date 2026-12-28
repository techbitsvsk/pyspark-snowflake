"""Runs the production job on local Spark."""

import main as job
import pytest

ARGS = ["--platform", "local", "--source", "tpch_src", "--target", "tpch_out", "--top-n", "1"]


def test_job_publishes_both_tables(spark, sample_tables):
    job.main(ARGS)
    job.main(ARGS)  # a second run replaces and does not append
    assert spark.table("tpch_out.TPCH_TOP_CUSTOMERS").count() == 2
    assert spark.table("tpch_out.TPCH_MONTHLY_SEGMENT_REVENUE").count() == 3


def test_failed_check_leaves_live_tables_unchanged(spark, sample_tables):
    job.main(ARGS)
    before = spark.table("tpch_out.TPCH_MONTHLY_SEGMENT_REVENUE").collect()
    # Order 1 gains revenue that would change the results.
    # Order 99 has no header, so its revenue is lost.
    spark.sql("INSERT INTO tpch_src.LINEITEM VALUES (1, 70.00, 0.00), (99, 500.00, 0.00)")
    with pytest.raises(ValueError, match="Reconciliation failed"):
        job.main(ARGS)
    after = spark.table("tpch_out.TPCH_MONTHLY_SEGMENT_REVENUE").collect()
    assert sorted(after) == sorted(before)


@pytest.mark.parametrize(
    ("expected", "actual", "rows"), [(None, None, 1), (100, 98, 1), (100, 100, 0)]
)
def test_check_rejects_bad_results(expected, actual, rows):
    from revenue_job import RevenueJob

    with pytest.raises(ValueError, match=r"Reconciliation failed|is empty"):
        RevenueJob.check(expected, actual, rows)
