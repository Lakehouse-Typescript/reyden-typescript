"""Compare the CLI against DuckDB using two independently written tables."""

import json
import subprocess
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path(__file__).resolve().parents[1]
QUERIES = [
    """SELECT s.city, SUM(o.cents), COUNT(o.cents), COUNT(o.store_id)
       FROM stores s LEFT JOIN orders o ON s.id = o.store_id
       GROUP BY s.city ORDER BY s.city NULLS LAST""",
    """SELECT s.city, o.cents FROM orders o LEFT JOIN stores s ON o.store_id = s.id
       WHERE o.cents IS NULL OR o.cents > 0 ORDER BY o.cents NULLS LAST""",
]


def write_tables(root):
    catalog = SqlCatalog("local", uri="sqlite:///:memory:", warehouse=root.as_uri())
    catalog.create_namespace("demo")
    dims = pa.table({
        "id": pa.array([1, 2, 3, 4], pa.int32()),
        "city": ["Zürich", "東京", None, "Lyon"],
    })
    table = catalog.create_table("demo.stores", schema=dims.schema, properties={"format-version": "2"})
    table.append(dims.slice(0, 3))
    first = table.current_snapshot().snapshot_id
    table.append(dims.slice(3))


    second = table.current_snapshot().snapshot_id
    table.delete("id == 2")

    orders = root / "orders"
    facts = pa.table({
        "store_id": pa.array([1, 1, 2, 3, 4, 2, 6, None], pa.int32()),
        "cents": pa.array([9007199254740993, -7, None, 0, 356, 42, 2, 8], pa.int64()),
    })
    write_deltalake(orders, facts.slice(0, 5), partition_by=["store_id"])
    write_deltalake(orders, facts.slice(5), mode="append")
    DeltaTable(orders).delete("cents < 0")
    return table, [first, second, table.current_snapshot().snapshot_id], orders


def compare(root):
    table, snapshots, log = write_tables(root)
    checks = 0
    with duckdb.connect() as oracle:
        for snapshot, version in product(snapshots, [0, 1, 2]):
            oracle.register("stores", table.scan(snapshot_id=snapshot).to_arrow())
            orders = DeltaTable(log, version=version)
            oracle.register("orders", orders.to_pyarrow_table(engine="datafusion"))
            for sql in QUERIES:
                # The CLI encodes long integers as decimal strings.
                expected = [
                    [None if item is None else str(item) for item in row]
                    for row in oracle.execute(sql).fetchall()
                ]
                result = json.loads(subprocess.check_output([
                    "node", "dist/cli.js", "query",
                    "--iceberg-metadata", f"stores={table.metadata_location}",
                    "--delta", f"orders={log}",
                    "--version", f"stores={snapshot}",
                    "--version", f"orders={version}",
                    "--sql", sql,
                ], cwd=ROOT))
                if result["snapshots"] != {
                    "stores": {"format": "iceberg", "snapshotId": str(snapshot)},
                    "orders": {"format": "delta", "version": str(version)},
                } or result["rows"] != expected:
                    raise AssertionError((sql, snapshot, version, expected, result))
                checks += 1
    print(f"{checks} joins matched DuckDB across {len(snapshots)} Iceberg snapshots and 3 Delta versions")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="reyden-interop-") as directory:
        compare(Path(directory))
