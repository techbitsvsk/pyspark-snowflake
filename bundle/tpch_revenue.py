"""PySpark transformations for the TPC-H revenue notebook.

Everything here takes and returns DataFrames, so it runs the same on a local
Spark session and on Snowflake through Snowpark Connect for Spark.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F
from pyspark.sql.window import Window

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def net_revenue_per_order(lineitem: DataFrame) -> DataFrame:
    """Sum the TPC-H net revenue, ``L_EXTENDEDPRICE * (1 - L_DISCOUNT)``, per order.

    Args:
        lineitem: The LINEITEM table.

    Returns:
        ``L_ORDERKEY`` and ``NET_REVENUE``, one row per order.
    """
    net = F.col("L_EXTENDEDPRICE") * (F.lit(1) - F.col("L_DISCOUNT"))
    return lineitem.groupBy("L_ORDERKEY").agg(F.sum(net).alias("NET_REVENUE"))


def build_sales(
    orders: DataFrame,
    order_revenue: DataFrame,
    customer: DataFrame,
    nation: DataFrame,
    region: DataFrame,
) -> DataFrame:
    """Join each order to its revenue, customer, nation and region.

    Args:
        orders: The ORDERS table.
        order_revenue: Result of ``net_revenue_per_order``.
        customer: The CUSTOMER table.
        nation: The NATION table.
        region: The REGION table.

    Returns:
        One row per order.
    """
    return (
        orders.select("O_ORDERKEY", "O_CUSTKEY", "O_ORDERDATE")
        .join(order_revenue, F.col("O_ORDERKEY") == F.col("L_ORDERKEY"))
        .join(
            customer.select("C_CUSTKEY", "C_NAME", "C_NATIONKEY", "C_MKTSEGMENT"),
            F.col("O_CUSTKEY") == F.col("C_CUSTKEY"),
        )
        .join(
            nation.select("N_NATIONKEY", "N_NAME", "N_REGIONKEY"),
            F.col("C_NATIONKEY") == F.col("N_NATIONKEY"),
        )
        .join(region.select("R_REGIONKEY", "R_NAME"), F.col("N_REGIONKEY") == F.col("R_REGIONKEY"))
    )


def top_customers_by_nation(sales: DataFrame, top_n: int = 5) -> DataFrame:
    """Rank customers by net revenue in each nation. Ties go to the lower key.

    Args:
        sales: Result of ``build_sales``.
        top_n: Number of customers to keep in each nation.

    Returns:
        One row per customer, with its order count, net revenue and rank.
    """
    by_nation = Window.partitionBy("NATION").orderBy(
        F.col("NET_REVENUE").desc(), F.col("CUSTOMER_KEY")
    )
    return (
        sales.groupBy(
            F.col("R_NAME").alias("REGION"),
            F.col("N_NAME").alias("NATION"),
            F.col("C_CUSTKEY").alias("CUSTOMER_KEY"),
            F.col("C_NAME").alias("CUSTOMER_NAME"),
        )
        .agg(
            F.count("O_ORDERKEY").alias("ORDER_COUNT"),
            F.round(F.sum("NET_REVENUE"), 2).alias("NET_REVENUE"),
        )
        .withColumn("NATION_RANK", F.row_number().over(by_nation))
        .filter(F.col("NATION_RANK") <= top_n)
    )


def monthly_segment_revenue(sales: DataFrame) -> DataFrame:
    """Sum net revenue per market segment and month, with month on month change.

    Args:
        sales: Result of ``build_sales``.

    Returns:
        One row per segment and month. The change is null where there is nothing to compare.
    """
    by_segment = Window.partitionBy("MARKET_SEGMENT").orderBy("ORDER_MONTH")
    return (
        sales.groupBy(
            F.col("C_MKTSEGMENT").alias("MARKET_SEGMENT"),
            F.trunc("O_ORDERDATE", "month").alias("ORDER_MONTH"),
        )
        .agg(F.sum("NET_REVENUE").alias("NET_REVENUE"))
        .withColumn("PREV_REVENUE", F.lag("NET_REVENUE").over(by_segment))
        .withColumn(
            "MOM_CHANGE_PCT",
            # Spark 4 raises on division by zero where Spark 3.5 returns NULL.
            F.when(
                F.col("PREV_REVENUE") != 0,
                F.round((F.col("NET_REVENUE") / F.col("PREV_REVENUE") - 1) * 100, 2),
            ),
        )
        .drop("PREV_REVENUE")
    )
