"""Writes an Apache Iceberg v2 table with PyIceberg DIRECTLY into an S3-compatible object store.

Complements generate_s3_delta.py so both Delta Lake and Apache Iceberg have real engine
direct-to-object-store S3 integration proofs (including schema evolution, historical
time-travel snapshots, partition pruning, and row deletes).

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
from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, LongType, NestedField, StringType

REGIONS = ["us-east", "eu-west", "ap-south"]


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"Missing environment variable {name}")
    return value


def make_batch_v1(first_id: int, regions_seq: list[str], payload_chars: int = 40) -> pa.Table:
    rows = len(regions_seq)
    payload = [os.urandom(max(1, payload_chars // 2)).hex() for _ in range(rows)]
    return pa.table({
        "id": pa.array(range(first_id, first_id + rows), type=pa.int64()),
        "region": pa.array(regions_seq, type=pa.string()),
        "amount": pa.array([float((first_id + i) % 997) / 7.0 for i in range(rows)], type=pa.float64()),
        "payload": pa.array(payload, type=pa.string()),
    })


def make_batch_v2(first_id: int, rows: int, payload_chars: int = 128) -> pa.Table:
    regions = [REGIONS[(first_id + i) % len(REGIONS)] for i in range(rows)]
    promos = [["NONE", "SUMMER", "VIP"][(first_id + i) % 3] for i in range(rows)]
    payload = [os.urandom(max(1, payload_chars // 2)).hex() for _ in range(rows)]
    return pa.table({
        "id": pa.array(range(first_id, first_id + rows), type=pa.int64()),
        "region": pa.array(regions, type=pa.string()),
        "total_amount": pa.array([float((first_id + i) % 997) / 7.0 for i in range(rows)], type=pa.float64()),
        "payload": pa.array(payload, type=pa.string()),
        "promo_code": pa.array(promos, type=pa.string()),
    })


def summarize_files(files_dict: dict) -> dict:
    # Filter content == 0 (DATA files) in case delete files exist
    contents = files_dict.get("content", [0] * len(files_dict["file_path"]))
    data_indices = [i for i, c in enumerate(contents) if c == 0]
    paths = [files_dict["file_path"][i] for i in data_indices]
    sizes = [int(files_dict["file_size_in_bytes"][i]) for i in data_indices]
    records = [int(files_dict["record_count"][i]) for i in data_indices]
    partitions = [files_dict["partition"][i] for i in data_indices]

    per_partition = {}
    for p in partitions:
        reg = p.get("region") if isinstance(p, dict) else str(p)
        per_partition[reg] = per_partition.get(reg, 0) + 1

    return {
        "file_count": len(paths),
        "total_bytes": int(sum(sizes)),
        "total_records": int(sum(records)),
        "files_per_partition": per_partition,
    }


def main() -> None:
    endpoint = require_env("LAKEHOUSE_S3_ENDPOINT")
    access_key = require_env("LAKEHOUSE_S3_ACCESS_KEY")
    secret_key = require_env("LAKEHOUSE_S3_SECRET_KEY")
    bucket = os.environ.get("LAKEHOUSE_S3_BUCKET", "lakehouse-engine-it")
    parsed = urlparse(endpoint)

    fs = pafs.S3FileSystem(
        access_key=access_key,
        secret_key=secret_key,
        endpoint_override=parsed.netloc,
        scheme=parsed.scheme or "http",
        region="us-east-1",
        allow_bucket_creation=True,
    )
    fs.create_dir(bucket)
    try:
        fs.delete_dir(f"{bucket}/iceberg_s3_warehouse")
    except FileNotFoundError:
        pass

    out_dir = Path(__file__).parent / "generated"
    out_dir.mkdir(parents=True, exist_ok=True)
    db_path = out_dir / "s3_iceberg_catalog.db"
    if db_path.exists():
        db_path.unlink()

    catalog = load_catalog(
        "s3_sql",
        **{
            "type": "sql",
            "uri": f"sqlite:///{db_path.as_posix()}",
            "warehouse": f"s3://{bucket}/iceberg_s3_warehouse",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": endpoint,
            "s3.access-key-id": access_key,
            "s3.secret-access-key": secret_key,
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
        },
    )
    catalog.create_namespace("analytics")

    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=False),
        NestedField(field_id=2, name="region", field_type=StringType(), required=False),
        NestedField(field_id=3, name="amount", field_type=DoubleType(), required=False),
        NestedField(field_id=4, name="payload", field_type=StringType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region"),
    )
    table = catalog.create_table(
        identifier="analytics.events_s3",
        schema=schema,
        partition_spec=spec,
    )

    # 4 initial small appends across specific partitions
    table.append(make_batch_v1(0, ["us-east"] * 20))
    table.append(make_batch_v1(20, ["eu-west"] * 15))
    table.append(make_batch_v1(35, ["ap-south"] * 25))
    table.append(make_batch_v1(60, ["us-east"] * 10))
    pre_evolution_snap_id = int(table.current_snapshot().snapshot_id)

    # Schema evolution: rename amount -> total_amount + add promo_code
    with table.update_schema() as upd:
        upd.rename_column("amount", "total_amount")
        upd.add_column("promo_code", StringType())

    # Larger append spanning all 3 regions after schema evolution
    table.append(make_batch_v2(100, rows=25_000, payload_chars=128))
    post_evolution_snap_id = int(table.current_snapshot().snapshot_id)

    # Row-level delete (Copy-on-Write rewrite in PyIceberg)
    table.delete("region == 'ap-south' and id < 50")

    table = catalog.load_table("analytics.events_s3")
    latest_snap_id = int(table.current_snapshot().snapshot_id)

    # Derive S3 table_prefix directly from metadata_location (`s3://<bucket>/<table_prefix>/metadata/...`)
    meta_loc = table.metadata_location
    expected_prefix = f"s3://{bucket}/"
    if not meta_loc.startswith(expected_prefix):
        raise RuntimeError(f"Unexpected Iceberg S3 metadata_location: {meta_loc}")
    rel_meta = meta_loc[len(expected_prefix):]
    table_prefix = rel_meta.split("/metadata/", 1)[0]

    latest_summary = summarize_files(table.inspect.files().to_pydict())
    snaps_tbl = table.inspect.snapshots().to_pydict()
    try:
        scanned_rows = int(table.scan().to_arrow().num_rows)
    except Exception:
        scanned_rows = latest_summary["total_records"]

    snap_oracles = {}
    for sid in [pre_evolution_snap_id, post_evolution_snap_id, latest_snap_id]:
        s_dict = summarize_files(table.inspect.files(snapshot_id=sid).to_pydict())
        snap_oracles[str(sid)] = s_dict

    oracle = {
        "engine": "pyiceberg",
        "engine_version": __import__("pyiceberg").__version__,
        "bucket": bucket,
        "table_prefix": table_prefix,
        "metadata_location": meta_loc,
        "metadata_relative_path": "metadata/" + rel_meta.split("/metadata/", 1)[1],
        "current_snapshot_id": latest_snap_id,
        "pre_evolution_snapshot_id": pre_evolution_snap_id,
        "post_evolution_snapshot_id": post_evolution_snap_id,
        "snapshot_count": len(snaps_tbl["snapshot_id"]),
        "file_count": latest_summary["file_count"],
        "total_bytes": latest_summary["total_bytes"],
        "total_records": latest_summary["total_records"],
        "row_count_by_scan": scanned_rows,
        "files_per_partition": latest_summary["files_per_partition"],
        "us_east_file_count": latest_summary["files_per_partition"].get("us-east", 0),
        "schema_columns": [f.name for f in table.schema().fields],
        "snapshots": snap_oracles,
    }

    out = out_dir / "s3_iceberg_oracle.json"
    out.write_text(json.dumps(oracle, indent=2), encoding="utf-8")
    print(json.dumps(oracle, indent=2))


if __name__ == "__main__":
    main()
