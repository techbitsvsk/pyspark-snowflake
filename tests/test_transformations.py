"""Checks the revenue calculations against hand-worked results."""

from datetime import date
from decimal import Decimal

import tpch_revenue as t


def test_net_revenue_applies_discount_and_sums_lines(tables):
    rows = t.net_revenue_per_order(tables["LINEITEM"]).collect()
    assert {r.L_ORDERKEY: r.NET_REVENUE for r in rows} == {1: 280, 2: 100, 3: 420, 4: 50}


def test_sales_has_one_row_per_order(sales):
    assert sales.count() == 4
    assert sales.select("O_ORDERKEY").distinct().count() == 4


def test_top_customers_ranks_within_nation(sales):
    rows = t.top_customers_by_nation(sales, top_n=5).orderBy("NATION", "NATION_RANK").collect()
    actual = [(r.NATION, r.NATION_RANK, r.CUSTOMER_KEY, r.ORDER_COUNT, r.NET_REVENUE) for r in rows]
    assert actual == [
        ("GERMANY", 1, 12, 1, Decimal("50.00")),
        ("UNITED KINGDOM", 1, 11, 1, Decimal("420.00")),
        ("UNITED KINGDOM", 2, 10, 2, Decimal("380.00")),
    ]


def test_top_n_limits_each_nation(sales):
    rows = t.top_customers_by_nation(sales, top_n=1).collect()
    assert {r.NATION: r.CUSTOMER_KEY for r in rows} == {"GERMANY": 12, "UNITED KINGDOM": 11}


def test_ties_go_to_the_lower_customer_key(spark):
    tied = spark.createDataFrame(
        [("EUROPE", "FRANCE", k, f"C{k}", k, Decimal("10.00")) for k in (2, 1)],
        "R_NAME STRING, N_NAME STRING, C_CUSTKEY INT, C_NAME STRING, "
        "O_ORDERKEY INT, NET_REVENUE DECIMAL(12,2)",
    )
    assert [r.CUSTOMER_KEY for r in t.top_customers_by_nation(tied, top_n=1).collect()] == [1]


def test_monthly_revenue_and_change(sales):
    rows = t.monthly_segment_revenue(sales).collect()
    actual = {
        (r.MARKET_SEGMENT, r.ORDER_MONTH): (float(r.NET_REVENUE), r.MOM_CHANGE_PCT) for r in rows
    }
    building_feb = actual.pop(("BUILDING", date(1995, 2, 1)))
    assert actual == {
        ("BUILDING", date(1995, 1, 1)): (380.0, None),
        ("MACHINERY", date(1995, 1, 1)): (50.0, None),
    }
    assert building_feb[0] == 420.0
    assert float(building_feb[1]) == 10.53


def test_change_is_null_after_a_month_with_zero_revenue(spark):
    sales = spark.createDataFrame(
        [
            ("BUILDING", date(1995, 1, 9), Decimal("0.00")),
            ("BUILDING", date(1995, 2, 9), Decimal("10.00")),
        ],
        "C_MKTSEGMENT STRING, O_ORDERDATE DATE, NET_REVENUE DECIMAL(12,2)",
    )
    assert [r.MOM_CHANGE_PCT for r in t.monthly_segment_revenue(sales).collect()] == [None, None]
