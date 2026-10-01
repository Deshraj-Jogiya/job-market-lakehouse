"""What do Parquet and month partitioning save on this data? Writes the 60,000 generated postings three ways (the raw CSV, one
Parquet file, Parquet partitioned by posted month like the Hive table) and measures each: bytes on disk, files and bytes a
one-month query must open, and the median time of that query over 7 runs. Uses pyarrow, the same Parquet format Spark writes.
Writes exports/format_benchmark.csv."""
import os
import shutil
import statistics
import sys
import tempfile
import time

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.dataset as ds
import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW = os.path.join(ROOT, "data", "raw_postings.csv")
OUT = os.path.join(ROOT, "exports", "format_benchmark.csv")
MONTH = "2025-06"
RUNS = 7


def folder_bytes(path):
    if os.path.isfile(path):
        return [path], os.path.getsize(path)
    files = [os.path.join(d, f) for d, _, fs in os.walk(path) for f in fs]
    return files, sum(os.path.getsize(f) for f in files)


def with_month(table: pa.Table) -> pa.Table:
    month = pa.compute.utf8_slice_codeunits(pa.compute.cast(table["posted_date"], pa.string()), 0, 7)
    return table.append_column("posted_month", month)


def month_query(path, fmt, partitioned):
    """Rows posted in MONTH, and the files the scan opened."""
    if partitioned:
        dataset = ds.dataset(path, format="parquet", partitioning="hive")
    else:
        dataset = ds.dataset(path, format=fmt)
    if partitioned:
        flt = ds.field("posted_month") == MONTH
        fragments = list(dataset.get_fragments(filter=flt))
        rows = sum(f.count_rows() for f in fragments)
        return rows, [f.path for f in fragments]
    table = dataset.to_table(columns=["posted_date"])
    dates = pa.compute.cast(table["posted_date"], pa.string())
    rows = pa.compute.sum(pa.compute.starts_with(dates, MONTH)).as_py()
    return rows, list(dataset.files)


def measure(name, path, fmt, partitioned):
    _, size = folder_bytes(path)
    times = []
    for _ in range(RUNS):
        start = time.perf_counter()
        rows, opened = month_query(path, fmt, partitioned)
        times.append((time.perf_counter() - start) * 1000)
    opened_bytes = sum(os.path.getsize(f) for f in opened)
    total_files = len(folder_bytes(path)[0])
    return {"layout": name, "bytes_on_disk": size, "files": total_files, "files_opened": len(opened),
            "bytes_opened": opened_bytes, "june_rows": rows, "median_query_ms": round(statistics.median(times), 1)}


def main():
    work = tempfile.mkdtemp(prefix="lakehouse_bench_")
    try:
        table = with_month(pcsv.read_csv(RAW))
        single = os.path.join(work, "postings.parquet")
        pq.write_table(table.drop(["posted_month"]), single, compression="snappy")
        part = os.path.join(work, "postings_by_month")
        ds.write_dataset(table, part, format="parquet", partitioning=["posted_month"], partitioning_flavor="hive")
        rows = [measure("CSV", RAW, "csv", False), measure("Parquet, one file", single, "parquet", False),
                measure("Parquet, partitioned by month", part, "parquet", True)]
    finally:
        shutil.rmtree(work, ignore_errors=True)
    import csv
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    for r in rows:
        print(r)


if __name__ == "__main__":
    sys.exit(main())
