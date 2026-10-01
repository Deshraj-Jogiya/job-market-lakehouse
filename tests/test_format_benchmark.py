import os
import sys

import pyarrow as pa
import pyarrow.dataset as ds

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "benchmarks"))
from format_benchmark import MONTH, month_query, with_month  # noqa: E402


def sample():
    return pa.table({"posting_id": [1, 2, 3], "posted_date": ["2025-06-02", "2025-06-30", "2025-07-01"]})


def test_month_column_is_year_and_month():
    assert with_month(sample())["posted_month"].to_pylist() == ["2025-06", "2025-06", "2025-07"]


def test_partitioned_query_opens_only_the_month_folder(tmp_path):
    ds.write_dataset(with_month(sample()), str(tmp_path), format="parquet", partitioning=["posted_month"],
                     partitioning_flavor="hive")
    rows, opened = month_query(str(tmp_path), "parquet", True)
    assert MONTH == "2025-06" and rows == 2
    assert len(opened) == 1 and f"posted_month={MONTH}" in opened[0].replace("\\", "/")
