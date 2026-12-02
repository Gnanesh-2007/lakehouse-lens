# Lakehouse Lens

**Inspect, scrub, diff, and diagnose Apache Iceberg and Delta Lake tables directly inside IntelliJ IDEA, PyCharm, and DataGrip — with zero Spark, Trino, or Hadoop cluster required.**

100% Free & Open Source under the [Apache 2.0 License](LICENSE). Supports JetBrains IDEs `2024.3+` (build `243+`).

---

## Why Lakehouse Lens?

Streaming pipelines and frequent `MERGE` / `DELETE` jobs silently fragment cloud tables into thousands of tiny files and delete overlays. Normally, diagnosing small-file bloat, partition skew, or poor data skipping requires booting a Spark/Databricks/Trino cluster just to inspect table layout.

Lakehouse Lens never downloads your Parquet row data. It reads **only table metadata** (`metadata.json` + Avro manifests for Apache Iceberg; `_delta_log/` JSON commits, `.checkpoint.parquet`, `.crc`, and `_sidecars/` for Delta Lake) straight from local disk or S3/R2-compatible object storage inside your IDE.

---

## Key Features

- **Time-Scrub File-Layout Heatmap:** Scrub across historical snapshots/versions to watch small-file storms grow and compact into healthy blocks, with delete-file & Deletion Vector overlays and automatic partition-by-bucket density rendering for huge tables (`> 5,000` files).
- **Health & FinOps Profiler:** Scores layout health (`0–100`) across small-file bloat, delete-file / DV amplification, partition skew (Liquid Clustering & Z-Order aware; suppresses false alarms on small dev tables), and snapshot bloat (`> 100` snapshots), alongside transparent lower-bound monthly S3 `GET` and scan cost estimates.
- **Offline SQL `WHERE` Data-Skipping Simulator:** Test SQL predicates (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `IS NULL`, `AND`/`OR`/`NOT`) against Iceberg manifests and Delta partition/`add.stats` bounds to preview which files and bytes would be scanned vs. pruned, based on those bounds.
- **Snapshot Lineage & Field-ID Schema Diff:** Explore full commit history, Iceberg branches/tags, physical-to-logical column mappings, schema renames via Field IDs, type widening, nullability changes, and file/byte deltas between snapshots.
- **Safe Maintenance SQL Generator:** Copy diagnosis-parameterized maintenance commands for **Spark SQL**, **Trino**, and **DuckDB** (`rewrite_data_files`, `OPTIMIZE`, `expire_snapshots`, `VACUUM`), with dry-run inspection queries and safe `168`-hour retention defaults.
- **Direct Local & Cloud Storage:** Connects to local folders, **AWS S3** (Default Credential Chain, AWS SSO/AssumeRole Profiles, Static Keys, Anonymous), **Cloudflare R2**, **SeaweedFS**, **Ceph**, and **MinIO** via HTTP byte-range reads and JetBrains OS `PasswordSafe` credential storage.
- **1-Click Demo Lakehouse:** Generates a spec-valid 10-version Delta table (`ecommerce_orders`, ~80 KB metadata) locally in well under a second, showing a healthy start, streaming + DV storm, compaction recovery, and fresh drift.

---

## Getting Started

1. **Install** from the JetBrains Marketplace: *Settings → Plugins → Marketplace → "Lakehouse Lens"*. A **Lakehouse Lens** tool window appears at the bottom of the IDE.
2. **Try the demo:** click **Load Demo Lakehouse** to explore a sample Delta table with 10 versions.
3. **Use your own table:** click **Open Local Table...** and choose the table's root folder (it contains `_delta_log/` for Delta, or `metadata/` for Iceberg), or right-click that folder in the Project tree and choose **Inspect in Lakehouse Lens**. For S3, R2, MinIO and other S3-compatible storage, click **Connect Remote...**.

### Reading the heatmap

- **Each tile is one data file; each row is a partition.** A wall of red tiles means small-file bloat.
- **Colour shows file size:** red `< 1 MB`, orange `1-16 MB`, teal `16-64 MB`, green `64-256 MB`, blue `> 256 MB`.
- **Hatched tiles** carry deletion vectors or delete files.
- **Drag the slider** (or press **Play**) to move through table versions and watch the layout change.
- The **Top Diagnosis** card summarizes the most important finding. Dollar figures are rough estimates, and their assumptions are listed in the Overview tab.

### What each tab is for

| Tab | Use it to |
| :--- | :--- |
| Time-Scrub Heatmap | See file sizes per partition and how they changed across versions |
| Overview & Findings | Read the table summary, health findings and a per-partition breakdown |
| Data-Skipping Simulator | Type a SQL `WHERE` clause and see which files would be scanned vs. skipped, without running a query |
| Lineage & Diff | Browse version history and diff files, bytes and columns between two versions |
| Maintenance SQL | Copy `OPTIMIZE` / `VACUUM` / `rewrite_data_files` SQL scoped to the partitions that need it. Lakehouse Lens only generates SQL; it never runs anything on your tables |

---

## Feedback

Found a bug, or something confusing? Please [open an issue](https://github.com/Gnanesh-2007/lakehouse-lens/issues). Include your IDE version, the table format (Delta or Iceberg) and whether it is local or remote storage. If Lakehouse Lens helped, a short [review on the Marketplace](https://plugins.jetbrains.com/plugin/36609-lakehouse-lens/reviews) is a big help. The in-IDE **?** button links to both.

---

## Build from Source

### Build & Run Sandboxed IDE Locally

Requires **JDK 21** (all Gradle commands use `--no-daemon`):

```bash
# Linux / macOS
./gradlew :ide-plugin:runIde --no-daemon

# Windows (PowerShell)
.\gradlew.bat :ide-plugin:runIde --no-daemon
```

Inside the IDE, open the bottom **Lakehouse Lens** tool window and click **Load Demo Lakehouse** — or right-click any local Iceberg/Delta table directory in the Project tree and choose **Inspect in Lakehouse Lens**.

### Build Production Plugin ZIP

```bash
./gradlew :ide-plugin:buildPlugin :ide-plugin:verifyPluginDistClean --no-daemon
```

The clean, lean production archive (~30 MB, zero Hadoop jars) is written to `ide-plugin/build/distributions/`.

---

## Architecture

Lakehouse Lens decouples storage, table-format parsing, and diagnostics completely from the JetBrains Platform SDK:

| Module | Responsibility | Key Libraries & Patterns |
| :--- | :--- | :--- |
| `:core-model` | Format-agnostic snapshot, schema, and `WHERE` AST models | Primitive struct-of-arrays `FileColumnarStore` with sampled-mode streaming aggregates (`> 250k` files) |
| `:engine-storage` | Local disk, S3/R2/S3-compatible reads, URI rebasing, LRU disk cache | AWS SDK v2 (`url-connection-client`, zero Netty/Hadoop), HTTP byte-range reads, ETag-fingerprinted `DiskMetadataCache` |
| `:engine-iceberg` | Apache Iceberg table reader & offline pruning evaluator | `iceberg-core` (`StaticTableOperations` + read-only `StorageBackedFileIO`), `ClassLoaderGuard` |
| `:engine-delta` | Delta Lake log replay, checkpoints, DVs, column mapping & pruning | `dev.hardwood:hardwood-core` pure-Java Parquet reader (zero Hadoop / no `winutils.exe`), Snappy & Zstd |
| `:engine-diagnostics` | Health scoring, heatmap frame builder, diffs, SQL generator, demo generator | Format-aware `TableHealthAnalyzer`, Field-ID `SnapshotDiffEngine`, safe `MaintenanceSqlGenerator` |
| `:ide-plugin` | Coroutine background service, OS vault, memory-weighted caches, Swing UI | `LakehouseProjectService` (`seqLock`), Caffeine `BundleWeigher`, OS `PasswordSafe`, HTML-escaped renderers |

---

## Testing & Verification

To generate real-engine Python fixtures (`deltalake==1.7.0`, `pyiceberg==0.12.0`, `pyarrow==26.0.1`, `sqlalchemy==2.1.9`) for the full fixture/smoke suite:

```bash
python fixture-factory/generate_fixtures.py
```

Then run verification checks:

```bash
# Unit/UI tests + Zero-Hadoop guard + Descriptor check + ZIP size/cleanliness + package collision audit
./gradlew test verifyNoHadoopOnRuntime :ide-plugin:verifyPluginProjectConfiguration :ide-plugin:verifyPluginDistClean :ide-plugin:checkPlatformPackageCollisions --no-daemon

# Boot a real headless IDE with the unmodified production ZIP and run the live smoke harness
./gradlew :ide-plugin:runSmoke -PsmokeRequireFixtures=true --no-daemon

# Verify compatibility across IntelliJ IDEA Community, PyCharm, and DataGrip 2024.3
./gradlew :ide-plugin:verifyPlugin -PverifyAudienceIdes=true --no-daemon
```

---

## Current Scope & Roadmap

- **Supported today:** Direct local folders and direct S3 / Cloudflare R2 / S3-compatible paths (including automatic detection of Databricks UniForm dual-metadata tables).
- **Planned:** Iceberg REST Catalog (Apache Polaris / AWS Glue / Unity Catalog) discovery, Google Cloud Storage (`gs://`) & Azure ADLS (`abfss://`) adapters, and standalone CLI / CI regression checks.

---

*Independent open-source tool; not affiliated with or endorsed by JetBrains, the Apache Software Foundation, The Linux Foundation, or Databricks.*

Licensed under the [Apache License, Version 2.0](LICENSE).
