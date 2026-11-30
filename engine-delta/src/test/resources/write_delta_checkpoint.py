import json
import sys
import pyarrow as pa
import pyarrow.parquet as pq


def main():
    if len(sys.argv) < 3:
        raise SystemExit("Usage: write_delta_checkpoint.py <spec.json> <output.parquet>")

    spec_path = sys.argv[1]
    out_path = sys.argv[2]
    with open(spec_path, "r", encoding="utf-8") as f:
        spec = json.load(f)

    compression = spec.get("compression", "SNAPPY")
    sidecar_only = bool(spec.get("sidecarOnly", False))
    rows = spec.get("rows", [])

    dv_type = pa.struct([
        ("storageType", pa.string()),
        ("pathOrInlineDv", pa.string()),
        ("offset", pa.int32()),
        ("sizeInBytes", pa.int32()),
        ("cardinality", pa.int64()),
    ])
    str_map = pa.map_(pa.string(), pa.string())
    str_list = pa.list_(pa.string())

    add_type = pa.struct([
        ("path", pa.string()),
        ("partitionValues", str_map),
        ("size", pa.int64()),
        ("modificationTime", pa.int64()),
        ("dataChange", pa.bool_()),
        ("stats", pa.string()),
        ("deletionVector", dv_type),
    ])
    remove_type = pa.struct([
        ("path", pa.string()),
        ("deletionTimestamp", pa.int64()),
        ("dataChange", pa.bool_()),
        ("deletionVector", dv_type),
    ])
    metadata_type = pa.struct([
        ("id", pa.string()),
        ("name", pa.string()),
        ("description", pa.string()),
        ("schemaString", pa.string()),
        ("partitionColumns", str_list),
        ("configuration", str_map),
    ])
    protocol_type = pa.struct([
        ("minReaderVersion", pa.int32()),
        ("minWriterVersion", pa.int32()),
        ("readerFeatures", str_list),
        ("writerFeatures", str_list),
    ])
    domain_type = pa.struct([
        ("domain", pa.string()),
        ("configuration", pa.string()),
        ("removed", pa.bool_()),
    ])
    sidecar_type = pa.struct([
        ("path", pa.string()),
        ("sizeInBytes", pa.int64()),
        ("modificationTime", pa.int64()),
    ])

    def map_items(d):
        if d is None:
            return None
        return [(k, v) for k, v in d.items()]

    adds = []
    removes = []
    metadatas = []
    protocols = []
    domains = []
    sidecars = []

    for r in rows:
        a = r.get("add")
        if a is not None:
            adds.append({
                "path": a.get("path"),
                "partitionValues": map_items(a.get("partitionValues", {})),
                "size": a.get("size", 0),
                "modificationTime": a.get("modificationTime", 0),
                "dataChange": a.get("dataChange", True),
                "stats": a.get("stats"),
                "deletionVector": a.get("deletionVector"),
            })
        else:
            adds.append(None)

        rem = r.get("remove")
        if rem is not None:
            removes.append({
                "path": rem.get("path"),
                "deletionTimestamp": rem.get("deletionTimestamp", 0),
                "dataChange": rem.get("dataChange", True),
                "deletionVector": rem.get("deletionVector"),
            })
        else:
            removes.append(None)

        m = r.get("metaData")
        if m is not None:
            metadatas.append({
                "id": m.get("id", ""),
                "name": m.get("name"),
                "description": m.get("description"),
                "schemaString": m.get("schemaString"),
                "partitionColumns": m.get("partitionColumns", []),
                "configuration": map_items(m.get("configuration", {})),
            })
        else:
            metadatas.append(None)

        p = r.get("protocol")
        if p is not None:
            protocols.append({
                "minReaderVersion": p.get("minReaderVersion", 1),
                "minWriterVersion": p.get("minWriterVersion", 2),
                "readerFeatures": p.get("readerFeatures", []),
                "writerFeatures": p.get("writerFeatures", []),
            })
        else:
            protocols.append(None)

        dm = r.get("domainMetadata")
        if dm is not None:
            domains.append({
                "domain": dm.get("domain", ""),
                "configuration": dm.get("configuration", ""),
                "removed": dm.get("removed", False),
            })
        else:
            domains.append(None)

        sc = r.get("sidecar")
        if sc is not None:
            sidecars.append({
                "path": sc.get("path", ""),
                "sizeInBytes": sc.get("sizeInBytes", 0),
                "modificationTime": sc.get("modificationTime", 0),
            })
        else:
            sidecars.append(None)

    if sidecar_only:
        schema = pa.schema([
            ("add", add_type),
            ("remove", remove_type),
        ])
        table = pa.Table.from_arrays([
            pa.array(adds, type=add_type),
            pa.array(removes, type=remove_type),
        ], schema=schema)
    else:
        schema = pa.schema([
            ("add", add_type),
            ("remove", remove_type),
            ("metaData", metadata_type),
            ("protocol", protocol_type),
            ("domainMetadata", domain_type),
            ("sidecar", sidecar_type),
        ])
        table = pa.Table.from_arrays([
            pa.array(adds, type=add_type),
            pa.array(removes, type=remove_type),
            pa.array(metadatas, type=metadata_type),
            pa.array(protocols, type=protocol_type),
            pa.array(domains, type=domain_type),
            pa.array(sidecars, type=sidecar_type),
        ], schema=schema)

    pq.write_table(table, out_path, compression=compression)


if __name__ == "__main__":
    main()
