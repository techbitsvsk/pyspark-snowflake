"""The platforms the revenue job can run on.

This is the only module that knows how a Spark session is created. To support another
platform, subclass ``SparkPlatform`` and add the class to ``PLATFORMS``.

PySpark must not be imported at the top of this module: Snowpark Connect has to be
imported before anything that imports ``pyspark``.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from collections.abc import Mapping

    from pyspark.sql import SparkSession


class SparkPlatform(ABC):
    """A place where Spark code can run.

    Attributes:
        name: The value of ``--platform`` that selects this platform.
    """

    name: ClassVar[str]

    @abstractmethod
    def create_session(self) -> SparkSession:
        """Create the Spark session, or return the active one.

        Returns:
            A session that supports the PySpark DataFrame API.
        """


class LocalPlatform(SparkPlatform):
    """Open source Spark on this machine."""

    name = "local"

    def __init__(self, master: str = "local[*]", config: Mapping[str, str] | None = None) -> None:
        """Store the settings for the session.

        Args:
            master: Spark master URL.
            config: Extra Spark settings.
        """
        self._master = master
        self._config = dict(config or {})

    def create_session(self) -> SparkSession:
        """Create a local Spark session, or return the active one.

        Returns:
            A session that runs inside this process.
        """
        from pyspark.sql import SparkSession

        builder = SparkSession.builder.master(self._master).appName("tpch-revenue")
        for key, value in self._config.items():
            builder = builder.config(key, value)
        return builder.getOrCreate()


class SnowflakePlatform(SparkPlatform):
    """Snowflake, through Snowpark Connect for Spark."""

    name = "snowflake"

    def create_session(self) -> SparkSession:
        """Create a Snowpark Connect session.

        Returns:
            A session whose queries run on a Snowflake warehouse.
        """
        from snowflake import snowpark_connect

        return snowpark_connect.init_spark_session()


PLATFORMS: dict[str, type[SparkPlatform]] = {
    platform.name: platform for platform in (LocalPlatform, SnowflakePlatform)
}


def get_platform(name: str) -> SparkPlatform:
    """Look up a platform by name.

    Args:
        name: A key of ``PLATFORMS``.

    Returns:
        The platform, with its default settings.

    Raises:
        ValueError: If the name is unknown.
    """
    try:
        return PLATFORMS[name]()
    except KeyError:
        choices = ", ".join(sorted(PLATFORMS))
        raise ValueError(f"Unknown platform {name!r}. Choose from: {choices}") from None
