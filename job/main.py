"""Command line entry point of the revenue job, on every platform."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from spark_platforms import PLATFORMS, SnowflakePlatform, get_platform


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse the command line.

    Args:
        argv: Arguments to parse. Defaults to those of the running program.

    Returns:
        The parsed arguments.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", choices=sorted(PLATFORMS), default=SnowflakePlatform.name)
    parser.add_argument("--source", required=True, help="schema that holds the TPC-H tables")
    parser.add_argument("--target", required=True, help="schema that receives the results")
    parser.add_argument("--top-n", type=int, default=5, help="customers to keep in each nation")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    """Create the session for the chosen platform and run the job.

    Args:
        argv: Arguments to parse. Defaults to those of the running program.
    """
    args = parse_args(argv)
    print(f"platform={args.platform} source={args.source} target={args.target} top_n={args.top_n}")
    spark = get_platform(args.platform).create_session()

    # Imports pyspark, so it must come after the session. See spark_platforms.py.
    from revenue_job import RevenueJob

    RevenueJob(spark, args.source, args.target, args.top_n).run()


if __name__ == "__main__":
    main()
