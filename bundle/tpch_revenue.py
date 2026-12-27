"""PySpark transformations for the TPC-H revenue notebook.

Everything here takes and returns DataFrames, so it runs the same on a local
Spark session and on Snowflake through Snowpark Connect for Spark.
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def net_revenue_per_order(lineitem):
    """TPC-H net revenue: L_EXTENDEDPRICE * (1 - L_DISCOUNT), summed per order."""
    net = F.col("L_EXTENDEDPRICE") * (F.lit(1) - F.col("L_DISCOUNT"))
    return lineitem.groupBy("L_ORDERKEY").agg(F.sum(net).alias("NET_REVENUE"))


def build_sales(orders, order_revenue, customer, nation, region):
    """One row per order, with its customer, nation and region."""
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


def top_customers_by_nation(sales, top_n=5):
    """Top N customers by net revenue in each nation. Ties go to the lower key."""
    by_nation = Window.partitionBy("NATION").orderBy(F.col("NET_REVENUE").desc(), F.col("CUSTOMER_KEY"))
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


def monthly_segment_revenue(sales):
    """Monthly net revenue per market segment, with month on month change."""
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
