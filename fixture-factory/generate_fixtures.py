import json
import os
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import deltalake
from deltalake import DeltaTable, write_deltalake
import pyiceberg
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema as IcebergSchema
from pyiceberg.types import NestedField, LongType, StringType, DoubleType
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import IdentityTransform


def clean_dir(path: Path):
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def build_delta_real_snappy(base_dir: Path):
    tbl_dir = base_dir / "delta_real_snappy"
    clean_dir(tbl_dir)

    # Nested struct + map column + dictionary-friendly string partition column
    tags_type = pa.map_(pa.string(), pa.string())
    meta_type = pa.struct([("source", pa.string()), ("priority", pa.int32())])
    arrow_schema = pa.schema([
        ("id", pa.int64()),
        ("region", pa.string()),
        ("amount", pa.float64()),
        ("tags", tags_type),
        ("meta", meta_type),
    ])

    batch1 = pa.table({
        "id": pa.array([1, 2, 3, 4], type=pa.int64()),
        "region": pa.array(["us-east", "us-east", "eu-west", "eu-west"], type=pa.string()),
        "amount": pa.array([10.5, 20.0, 30.25, 40.75], type=pa.float64()),
        "tags": pa.array([
            [("env", "prod")],
            [("env", "prod"), ("tier", "gold")],
            [("env", "stage")],
            [("env", "prod")],
        ], type=tags_type),
        "meta": pa.array([
            {"source": "api", "priority": 1},
            {"source": "api", "priority": 2},
            {"source": "batch", "priority": 1},
            {"source": "batch", "priority": 3},
        ], type=meta_type),
    }, schema=arrow_schema)

    write_deltalake(
        str(tbl_dir),
        batch1,
        mode="overwrite",
        partition_by=["region"],
        name="real_delta_snappy",
    )

    batch2 = pa.table({
        "id": pa.array([5, 6], type=pa.int64()),
        "region": pa.array(["ap-south", "us-east"], type=pa.string()),
        "amount": pa.array([99.0, 55.5], type=pa.float64()),
        "tags": pa.array([[("env", "prod")], [("env", "prod")]], type=tags_type),
        "meta": pa.array([
            {"source": "stream", "priority": 1},
            {"source": "stream", "priority": 2},
        ], type=meta_type),
    }, schema=arrow_schema)

    write_deltalake(str(tbl_dir), batch2, mode="append")

    dt = DeltaTable(str(tbl_dir))
    # Delete id = 3 (triggers real remove + rewrite in delta-rs)
    dt.delete("id = 3")
    # Create authentic Snappy-compressed Parquet checkpoint written by delta-rs / arrow
    dt.create_checkpoint()

    # Reload after checkpoint and compute ground-truth oracle
    dt = DeltaTable(str(tbl_dir))
    files = dt.file_uris()
    total_bytes = sum(os.path.getsize(f.replace("file:///", "").replace("file://", "")) for f in files)
    pa_tbl = dt.to_pyarrow_table(engine="datafusion")
    total_rows = pa_tbl.num_rows
    us_east_rows = sum(
        1 for row in pa_tbl.to_pylist()
        if row["region"] == "us-east" and row["id"] == 2
    )

    oracle = {
        "engine": "deltalake",
        "engine_version": deltalake.__version__,
        "version": dt.version(),
        "protocol_min_reader": dt.protocol().min_reader_version,
        "protocol_min_writer": dt.protocol().min_writer_version,
        "file_count": len(files),
        "total_bytes": total_bytes,
        "total_records": total_rows,
        "partition_columns": dt.metadata().partition_columns,
        "schema_columns": [f.name for f in dt.schema().fields],
        "pruning_oracle_us_east_id_2_rows": us_east_rows,
        "checkpoint_files": [p.name for p in (tbl_dir / "_delta_log").glob("*.checkpoint*")],
    }
    (tbl_dir / "oracle.json").write_text(json.dumps(oracle, indent=2), encoding="utf-8")


def build_delta_real_column_mapped(base_dir: Path):
    tbl_dir = base_dir / "delta_real_colmap"
    clean_dir(tbl_dir)

    arrow_schema = pa.schema([
        ("order_id", pa.int64()),
        ("event_date", pa.string()),
        ("customer_id", pa.int64()),
    ])
    t1 = pa.table({
        "order_id": pa.array([101, 102], type=pa.int64()),
        "event_date": pa.array(["2026-11-01", "2026-11-01"], type=pa.string()),
        "customer_id": pa.array([10, 42], type=pa.int64()),
    }, schema=arrow_schema)
    t2 = pa.table({
        "order_id": pa.array([103], type=pa.int64()),
        "event_date": pa.array(["2026-11-02"], type=pa.string()),
        "customer_id": pa.array([42], type=pa.int64()),
    }, schema=arrow_schema)

    write_deltalake(
        str(tbl_dir),
        t1,
        mode="overwrite",
        partition_by=["event_date"],
        configuration={"delta.columnMapping.mode": "name"},
        name="real_delta_colmap",
    )
    write_deltalake(str(tbl_dir), t2, mode="append")
    dt = DeltaTable(str(tbl_dir))
    dt.create_checkpoint()

    # Reload with datafusion engine (required for columnMapping reader feature in deltalake 1.7.0)
    dt = DeltaTable(str(tbl_dir))
    files = dt.file_uris()
    total_bytes = sum(os.path.getsize(f.replace("file:///", "").replace("file://", "")) for f in files)
    pa_tbl = dt.to_pyarrow_table(engine="datafusion")
    oracle = {
        "engine": "deltalake",
        "engine_version": deltalake.__version__,
        "version": dt.version(),
        "file_count": len(files),
        "total_bytes": total_bytes,
        "total_records": pa_tbl.num_rows,
        "partition_columns": dt.metadata().partition_columns,
        "schema_columns": [f.name for f in dt.schema().fields],
        "column_mapping_mode": dt.metadata().configuration.get("delta.columnMapping.mode"),
    }
    (tbl_dir / "oracle.json").write_text(json.dumps(oracle, indent=2), encoding="utf-8")


def build_delta_real_zstd(base_dir: Path):
    """Copies delta_real_snappy, re-compresses its authentic checkpoint using PyArrow ZSTD,
    and verifies deltalake 1.7.0 itself still opens and queries the table without error."""
    src_dir = base_dir / "delta_real_snappy"
    tbl_dir = base_dir / "delta_real_zstd"
    clean_dir(tbl_dir)
    shutil.rmtree(tbl_dir)
    shutil.copytree(src_dir, tbl_dir)

    log_dir = tbl_dir / "_delta_log"
    ckpts = sorted(log_dir.glob("*.checkpoint.parquet"))
    if not ckpts:
        raise RuntimeError(f"Expected checkpoint parquet inside {log_dir}")
    ckpt_path = ckpts[0]
    ckpt_table = pq.read_table(ckpt_path)
    pq.write_table(ckpt_table, ckpt_path, compression="ZSTD", use_dictionary=True)

    # Delete post-checkpoint JSON commits if any aren't needed? Wait: delta-rs version == 2 has 0..2 JSON;
    # keep all files intact and verify deltalake reads the ZSTD checkpoint cleanly
    dt = DeltaTable(str(tbl_dir))
    files = dt.file_uris()
    total_bytes = sum(os.path.getsize(f.replace("file:///", "").replace("file://", "")) for f in files)
    pa_tbl = dt.to_pyarrow_table(engine="datafusion")
    oracle = {
        "engine": "deltalake+pyarrow-zstd",
        "engine_version": f"deltalake-{deltalake.__version__}/pyarrow-{pa.__version__}",
        "version": dt.version(),
        "file_count": len(files),
        "total_bytes": total_bytes,
        "total_records": pa_tbl.num_rows,
        "checkpoint_file": ckpt_path.name,
        "checkpoint_codec": pq.read_metadata(ckpt_path).row_group(0).column(0).compression,
    }
    (tbl_dir / "oracle.json").write_text(json.dumps(oracle, indent=2), encoding="utf-8")


def build_iceberg_real_v2(base_dir: Path):
    wh_dir = base_dir / "iceberg_real_warehouse"
    clean_dir(wh_dir)

    db_path = wh_dir / "catalog.db"
    catalog = load_catalog(
        "local_sql",
        **{
            "type": "sql",
            "uri": f"sqlite:///{db_path.as_posix()}",
            "warehouse": wh_dir.resolve().as_posix(),
        },
    )
    catalog.create_namespace("analytics")

    schema = IcebergSchema(
        NestedField(field_id=1, name="customer_id", field_type=LongType(), required=False),
        NestedField(field_id=2, name="event_date", field_type=StringType(), required=False),
        NestedField(field_id=3, name="amount", field_type=DoubleType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="event_date")
    )
    table = catalog.create_table(
        identifier="analytics.orders",
        schema=schema,
        partition_spec=spec,
    )

    arrow_v1 = pa.schema([
        ("customer_id", pa.int64()),
        ("event_date", pa.string()),
        ("amount", pa.float64()),
    ])
    df1 = pa.table({
        "customer_id": [5, 10],
        "event_date": ["2026-11-01", "2026-11-01"],
        "amount": [12.5, 19.0],
    }, schema=arrow_v1)
    df2 = pa.table({
        "customer_id": [40, 50],
        "event_date": ["2026-11-01", "2026-11-01"],
        "amount": [100.0, 200.0],
    }, schema=arrow_v1)
    df3 = pa.table({
        "customer_id": [42],
        "event_date": ["2026-11-02"],
        "amount": [77.0],
    }, schema=arrow_v1)

    table.append(df1)
    table.append(df2)
    table.append(df3)

    # Evolve schema in PyIceberg and append 4th file
    with table.update_schema() as upd:
        upd.add_column("country", StringType(), doc="ISO country code")

    arrow_v2 = pa.schema([
        ("customer_id", pa.int64()),
        ("event_date", pa.string()),
        ("amount", pa.float64()),
        ("country", pa.string()),
    ])
    df4 = pa.table({
        "customer_id": [300, 305],
        "event_date": ["2026-11-02", "2026-11-02"],
        "amount": [88.0, 91.0],
        "country": ["IN", "US"],
    }, schema=arrow_v2)
    table.append(df4)

    # Refresh and collect PyIceberg's own .files / .partitions / .snapshots oracle tables!
    table = catalog.load_table("analytics.orders")
    files_tbl = table.inspect.files().to_pydict()
    parts_tbl = table.inspect.partitions().to_pydict()
    snaps_tbl = table.inspect.snapshots().to_pydict()

    tbl_root = wh_dir / "analytics.db" / "orders"
    if not tbl_root.exists():
        # PyIceberg SqlCatalog may place it under analytics/orders
        alt = wh_dir / "analytics" / "orders"
        if alt.exists():
            tbl_root = alt

    oracle = {
        "engine": "pyiceberg",
        "engine_version": pyiceberg.__version__,
        "table_root": str(tbl_root),
        "metadata_location": table.metadata_location,
        "current_snapshot_id": table.current_snapshot().snapshot_id,
        "snapshot_count": len(snaps_tbl["snapshot_id"]),
        "file_count": len(files_tbl["file_path"]),
        "total_bytes": sum(files_tbl["file_size_in_bytes"]),
        "total_records": sum(files_tbl["record_count"]),
        "partition_count": len(parts_tbl["partition"]),
        "schema_columns": [f.name for f in table.schema().fields],
        "files": [
            {
                "file_path": p,
                "size": s,
                "records": r,
            }
            for p, s, r in zip(
                files_tbl["file_path"],
                files_tbl["file_size_in_bytes"],
                files_tbl["record_count"],
            )
        ],
    }
    (tbl_root / "oracle.json").write_text(json.dumps(oracle, indent=2), encoding="utf-8")


def build_delta_real_healthy_daily(base_dir: Path):
    """Builds a real production-shaped daily-partitioned Delta table (24 partitions x 1 file = 24 files).
    Not below minimum scale, yet zero partitions have multiple compactable small files -> healthy 100/100."""
    tbl_dir = base_dir / "delta_real_healthy_daily"
    clean_dir(tbl_dir)

    days = [f"2026-11-{d:02d}" for d in range(1, 25)]
    ids = list(range(1, 25))
    amounts = [100.0 + d for d in range(24)]
    batch = pa.table({
        "id": pa.array(ids, type=pa.int64()),
        "event_date": pa.array(days, type=pa.string()),
        "amount": pa.array(amounts, type=pa.float64()),
    })
    write_deltalake(
        str(tbl_dir),
        batch,
        mode="overwrite",
        partition_by=["event_date"],
        name="real_delta_healthy_daily",
    )
    dt = DeltaTable(str(tbl_dir))
    dt.create_checkpoint()
    dt = DeltaTable(str(tbl_dir))
    files = dt.file_uris()
    total_bytes = sum(os.path.getsize(f.replace("file:///", "").replace("file://", "")) for f in files)
    pa_tbl = dt.to_pyarrow_table(engine="datafusion")
    oracle = {
        "engine": "deltalake",
        "engine_version": deltalake.__version__,
        "version": dt.version(),
        "file_count": len(files),
        "total_bytes": total_bytes,
        "total_records": pa_tbl.num_rows,
        "partition_count": len(days),
    }
    (tbl_dir / "oracle.json").write_text(json.dumps(oracle, indent=2), encoding="utf-8")


def build_delta_real_sick_storm(base_dir: Path):
    """Builds a real small-file storm Delta table (30 appends x 3 regions = 90 tiny parquet files)."""
    tbl_dir = base_dir / "delta_real_sick_storm"
    clean_dir(tbl_dir)

    regions = ["us-east", "eu-west", "ap-south"]
    for step in range(30):
        batch = pa.table({
            "id": pa.array([step * 3 + i for i in range(3)], type=pa.int64()),
            "region": pa.array(regions, type=pa.string()),
            "amount": pa.array([10.0 + step, 20.0 + step, 30.0 + step], type=pa.float64()),
        })
        write_deltalake(
            str(tbl_dir),
            batch,
            mode="overwrite" if step == 0 else "append",
            partition_by=["region"],
            name="real_delta_sick_storm",
        )
    dt = DeltaTable(str(tbl_dir))
    dt.create_checkpoint()
    dt = DeltaTable(str(tbl_dir))
    files = dt.file_uris()
    total_bytes = sum(os.path.getsize(f.replace("file:///", "").replace("file://", "")) for f in files)
    pa_tbl = dt.to_pyarrow_table(engine="datafusion")
    oracle = {
        "engine": "deltalake",
        "engine_version": deltalake.__version__,
        "version": dt.version(),
        "file_count": len(files),
        "total_bytes": total_bytes,
        "total_records": pa_tbl.num_rows,
        "partition_count": len(regions),
    }
    (tbl_dir / "oracle.json").write_text(json.dumps(oracle, indent=2), encoding="utf-8")


def main():
    out_root = Path(__file__).resolve().parent / "generated"
    out_root.mkdir(parents=True, exist_ok=True)

    build_delta_real_snappy(out_root)
    build_delta_real_column_mapped(out_root)
    build_delta_real_zstd(out_root)
    build_iceberg_real_v2(out_root)
    build_delta_real_healthy_daily(out_root)
    build_delta_real_sick_storm(out_root)

    versions = {
        "python": sys.version.split()[0],
        "pyarrow": pa.__version__,
        "deltalake": deltalake.__version__,
        "pyiceberg": pyiceberg.__version__,
    }
    (out_root / "engine_versions.json").write_text(json.dumps(versions, indent=2), encoding="utf-8")
    print("Generated real-engine fixtures successfully:", json.dumps(versions))


if __name__ == "__main__":
    main()
