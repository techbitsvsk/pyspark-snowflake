"""The TPC-H revenue job, independent of the platform it runs on.

Import this module only after the Spark session exists, because it imports ``pyspark``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import tpch_revenue as transforms
from pyspark.sql import functions as F

if TYPE_CHECKING:
    from decimal import Decimal

    from pyspark.sql import DataFrame, SparkSession

TOP_CUSTOMERS = "TPCH_TOP_CUSTOMERS"
MONTHLY = "TPCH_MONTHLY_SEGMENT_REVENUE"
STAGING_SUFFIX = "_STAGING"
TOLERANCE = 1.0


class RevenueJob:
    """Builds the revenue tables, checks them and publishes them.

    Results go to staging tables first. The live tables are replaced only after every
    check passes, so a failed check leaves the last good results in place.
    """

    def __init__(self, spark: SparkSession, source: str, target: str, top_n: int = 5) -> None:
        """Store the session and settings.

        Args:
            spark: Session for any supported platform.
            source: Schema that holds the TPC-H tables.
            target: Schema that receives the results.
            top_n: Number of customers to keep in each nation.
        """
        self._spark = spark
        self._source = source
        self._target = target
        self._top_n = top_n

    def run(self) -> None:
        """Run the whole job.

        Raises:
            ValueError: If a check fails. The live tables are then unchanged.
        """
        order_revenue = transforms.net_revenue_per_order(self._read_source("LINEITEM"))
        results = self._build_results(order_revenue)
        for name, df in results.items():
            self._write(df, name + STAGING_SUFFIX)
        self._check_staging(order_revenue)
        for name in results:
            self._write(self._read_target(name + STAGING_SUFFIX), name)
            print(f"Published {self._target}.{name}")

    @staticmethod
    def check(
        expected: Decimal | float | None, actual: Decimal | float | None, top_customer_rows: int
    ) -> None:
        """Check that no join lost or duplicated revenue, and that there is data to publish.

        Args:
            expected: Total net revenue in the source.
            actual: Total net revenue in the results.
            top_customer_rows: Number of rows in the top customers result.

        Raises:
            ValueError: If the totals differ or are missing, or if a result is empty.
        """
        if expected is None or actual is None or abs(float(expected) - float(actual)) > TOLERANCE:
            raise ValueError(f"Reconciliation failed: source {expected}, result {actual}")
        if top_customer_rows == 0:
            raise ValueError(f"{TOP_CUSTOMERS} is empty")

    def _build_results(self, order_revenue: DataFrame) -> dict[str, DataFrame]:
        """Return each result DataFrame, keyed by its table name."""
        sales = transforms.build_sales(
            self._read_source("ORDERS"),
            order_revenue,
            self._read_source("CUSTOMER"),
            self._read_source("NATION"),
            self._read_source("REGION"),
        )
        return {
            TOP_CUSTOMERS: transforms.top_customers_by_nation(sales, self._top_n),
            MONTHLY: transforms.monthly_segment_revenue(sales),
        }

    def _check_staging(self, order_revenue: DataFrame) -> None:
        """Compare the staging tables with the source revenue."""
        expected = self._total_revenue(order_revenue)
        actual = self._total_revenue(self._read_target(MONTHLY + STAGING_SUFFIX))
        self.check(expected, actual, self._read_target(TOP_CUSTOMERS + STAGING_SUFFIX).count())
        print(f"Checks passed. Net revenue {actual}")

    @staticmethod
    def _total_revenue(df: DataFrame) -> Decimal | None:
        """Return the sum of ``NET_REVENUE``, or ``None`` if there are no rows."""
        return df.agg(F.sum("NET_REVENUE")).collect()[0][0]

    def _read_source(self, name: str) -> DataFrame:
        """Return a source table."""
        return self._spark.read.table(f"{self._source}.{name}")

    def _read_target(self, name: str) -> DataFrame:
        """Return a table from the target schema."""
        return self._spark.read.table(f"{self._target}.{name}")

    def _write(self, df: DataFrame, name: str) -> None:
        """Create or replace a table in the target schema."""
        df.write.mode("overwrite").saveAsTable(f"{self._target}.{name}")
