"""Production version of the notebook: a Spark job that runs on a warehouse.

Results go to staging tables first. The live tables are replaced only after every
check passes, so a failed run leaves the last good results in place.
"""
import argparse
import sys

TOP_CUSTOMERS = "TPCH_TOP_CUSTOMERS"
MONTHLY = "TPCH_MONTHLY_SEGMENT_REVENUE"
STAGING_SUFFIX = "_STAGING"


def parse_args(argv):
    p = argparse.ArgumentParser()
    p.add_argument("--source", required=True)
    p.add_argument("--target", required=True)
    p.add_argument("--top-n", type=int, default=5)
    return p.parse_args(argv)


def check(expected, actual, top_customer_rows):
    """Raise if a join lost or duplicated revenue, or if there is nothing to publish."""
    if expected is None or actual is None or abs(float(expected) - float(actual)) > 1:
        raise ValueError(f"Reconciliation failed: source {expected}, result {actual}")
    if top_customer_rows == 0:
        raise ValueError(f"{TOP_CUSTOMERS} is empty")


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    print(f"source={args.source} target={args.target} top_n={args.top_n}")

    # snowpark_connect must be imported before anything that imports pyspark.
    from snowflake import snowpark_connect

    spark = snowpark_connect.init_spark_session()

    from pyspark.sql import functions as F

    import tpch_revenue as t

    def read(name):
        return spark.read.table(f"{args.source}.{name}")

    order_revenue = t.net_revenue_per_order(read("LINEITEM"))
    sales = t.build_sales(read("ORDERS"), order_revenue, read("CUSTOMER"), read("NATION"), read("REGION"))
    results = {
        TOP_CUSTOMERS: t.top_customers_by_nation(sales, args.top_n),
        MONTHLY: t.monthly_segment_revenue(sales),
    }

    def staging(name):
        return f"{args.target}.{name}{STAGING_SUFFIX}"

    for name, df in results.items():
        df.write.mode("overwrite").saveAsTable(staging(name))

    expected = order_revenue.agg(F.sum("NET_REVENUE")).collect()[0][0]
    actual = spark.read.table(staging(MONTHLY)).agg(F.sum("NET_REVENUE")).collect()[0][0]
    check(expected, actual, spark.read.table(staging(TOP_CUSTOMERS)).count())
    print(f"Checks passed. Net revenue {actual}")

    for name in results:
        spark.read.table(staging(name)).write.mode("overwrite").saveAsTable(f"{args.target}.{name}")
        print(f"Published {args.target}.{name}")


if __name__ == "__main__":
    main()
