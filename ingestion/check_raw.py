"""Print rows per month in the raw layer, to confirm a load worked.

Usage: python -m ingestion.check_raw
"""

import sys
from pathlib import Path

import duckdb


def main(data_dir: str = "data") -> int:
    pattern = Path(data_dir) / "raw" / "flights" / "*" / "*" / "*.parquet"
    if not any(Path(data_dir, "raw", "flights").glob("*/*/*.parquet")):
        print("No raw files yet. Run: python -m ingestion.download_bts --start 2024-01 --end 2024-01")
        return 1
    rows = duckdb.sql(
        f"""
        select "Year" as year, "Month" as month, count(*) as flights,
               count(*) filter (where "Cancelled" = '1.00') as cancelled,
               count(distinct "Reporting_Airline") as airlines
        from read_parquet('{pattern.as_posix()}', hive_partitioning = false)
        group by all order by year, month
        """
    )
    rows.show()
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
