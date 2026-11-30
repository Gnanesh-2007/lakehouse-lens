"""Writes a Delta table with delta-rs DIRECTLY into an S3-compatible object store.

Unlike generate_fixtures.py (which writes to local disk and is later uploaded), the engine here
talks to the object store itself, so the commit/checkpoint/compaction layout is exactly what a
real writer produces on S3. An oracle JSON (computed by delta-rs, not by Lakehouse Lens) is
written next to the other fixtures for RealEngineS3WriteIT to compare against.

Environment:
    LAKEHOUSE_S3_ENDPOINT    e.g. http://127.0.0.1:8333
    LAKEHOUSE_S3_ACCESS_KEY
    LAKEHOUSE_S3_SECRET_KEY
Optional:
    LAKEHOUSE_S3_BUCKET      default: lakehouse-engine-it
"""
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.fs as pafs
from deltalake import DeltaTable, write_deltalake

TABLE_NAME = "orders_s3"
REGIONS = ["us-east", "eu-west", "ap-south"]


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"Missing environment variable {name}")
    return value


def make_batch(first_id: int, rows: int, payload_chars: int) -> pa.Table:
    regions = [REGIONS[(first_id + i) % len(REGIONS)] for i in range(rows)]
    payload = [os.urandom(max(1, payload_chars // 2)).hex() for _ in range(rows)]
    return pa.table({
        "id": pa.array(range(first_id, first_id + rows), type=pa.int64()),
        "region": pa.array(regions, type=pa.string()),
        "amount": pa.array([float((first_id + i) % 997) / 7.0 for i in range(rows)], type=pa.float64()),
        "payload": pa.array(payload, type=pa.string()),
    })


def main() -> None:
    endpoint = require_env("LAKEHOUSE_S3_ENDPOINT")
    access_key = require_env("LAKEHOUSE_S3_ACCESS_KEY")
    secret_key = require_env("LAKEHOUSE_S3_SECRET_KEY")
    bucket = os.environ.get("LAKEHOUSE_S3_BUCKET", "lakehouse-engine-it")
    parsed = urlparse(endpoint)

    # Bucket creation goes through pyarrow's S3 client; delta-rs does not create buckets.
    fs = pafs.S3FileSystem(
        access_key=access_key,
        secret_key=secret_key,
        endpoint_override=parsed.netloc,
        scheme=parsed.scheme or "http",
        region="us-east-1",
        allow_bucket_creation=True,
    )
    fs.create_dir(bucket)
    # Start from a clean table so the oracle is deterministic across reruns.
    try:
        fs.delete_dir(f"{bucket}/{TABLE_NAME}")
    except FileNotFoundError:
        pass

    storage_options = {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }
    uri = f"s3://{bucket}/{TABLE_NAME}"

    next_id = 0

    def append(rows: int, payload_chars: int) -> None:
        nonlocal next_id
        write_deltalake(
            uri,
            make_batch(next_id, rows, payload_chars),
            mode="append",
            partition_by=["region"],
            storage_options=storage_options,
        )
        next_id += rows

    # Many small commits -> many small files per partition (the classic streaming-ingest shape).
    for _ in range(25):
        append(rows=30, payload_chars=40)

    dt = DeltaTable(uri, storage_options=storage_options)
    dt.create_checkpoint()

    # Compaction produces remove tombstones (dataChange=false) next to the new large files.
    dt = DeltaTable(uri, storage_options=storage_options)
    dt.optimize.compact()

    # One genuinely large object so ranged reads / readahead run against a non-trivial file.
    append(rows=100_000, payload_chars=256)

    # A row-level delete rewrites files (remove + add) in the touched partitions.
    dt = DeltaTable(uri, storage_options=storage_options)
    dt.delete("id < 10")

    # A few more small commits after the delete, then a final checkpoint plus trailing JSON commits.
    for _ in range(6):
        append(rows=20, payload_chars=40)
    dt = DeltaTable(uri, storage_options=storage_options)
    dt.create_checkpoint()
    for _ in range(3):
        append(rows=10, payload_chars=40)

    dt = DeltaTable(uri, storage_options=storage_options)
    # delta-rs 1.x returns an arro3 table; pyarrow can import it through the Arrow C stream interface.
    actions = pa.table(dt.get_add_actions(flatten=True)).to_pydict()
    sizes = actions["size_bytes"]
    records = actions["num_records"]
    paths = actions["path"]
    per_partition = {}
    for p in paths:
        region = p.split("/")[0].split("=", 1)[1] if "=" in p.split("/")[0] else ""
        per_partition[region] = per_partition.get(region, 0) + 1

    try:
        row_count = dt.to_pyarrow_table(engine="datafusion").num_rows
    except Exception:
        row_count = sum(int(r) for r in records)

    oracle = {
        "engine": "delta-rs",
        "bucket": bucket,
        "table_prefix": TABLE_NAME,
        "version": dt.version(),
        "file_count": len(paths),
        "total_bytes": int(sum(sizes)),
        "total_records": int(sum(int(r) for r in records)),
        "row_count_by_scan": int(row_count),
        "largest_file_bytes": int(max(sizes)),
        "files_per_partition": per_partition,
        "partition_columns": ["region"],
        "history_length": len(list(dt.history())),
    }
    # Time-travel oracles: versions spanning JSON-only replay, a checkpoint, a compaction and a delete.
    final_version = dt.version()
    by_version = {}
    for v in sorted({10, 24, 25, 27, 33, final_version}):
        if v > final_version:
            continue
        snap = DeltaTable(uri, version=v, storage_options=storage_options)
        acts = pa.table(snap.get_add_actions(flatten=True)).to_pydict()
        by_version[str(v)] = {
            "file_count": len(acts["path"]),
            "total_bytes": int(sum(acts["size_bytes"])),
            "total_records": int(sum(int(r) for r in acts["num_records"])),
        }
    oracle["versions"] = by_version

    out = Path(__file__).parent / "generated" / "s3_delta_oracle.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(oracle, indent=2))
    print(json.dumps(oracle, indent=2))


if __name__ == "__main__":
    main()
