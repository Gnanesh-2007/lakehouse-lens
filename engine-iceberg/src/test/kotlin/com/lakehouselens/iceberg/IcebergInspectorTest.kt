package com.lakehouselens.iceberg

import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.storage.LocalFileStorage
import org.apache.iceberg.BaseTable
import org.apache.iceberg.DataFiles
import org.apache.iceberg.FileFormat
import org.apache.iceberg.FileMetadata
import org.apache.iceberg.Files as IcebergFiles
import org.apache.iceberg.Metrics
import org.apache.iceberg.PartitionData
import org.apache.iceberg.PartitionSpec
import org.apache.iceberg.Schema
import org.apache.iceberg.SnapshotRef
import org.apache.iceberg.SortOrder
import org.apache.iceberg.TableMetadata
import org.apache.iceberg.TableMetadataParser
import org.apache.iceberg.TableOperations
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.io.InputFile
import org.apache.iceberg.io.LocationProvider
import org.apache.iceberg.io.OutputFile
import org.apache.iceberg.types.Conversions
import org.apache.iceberg.types.Types
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.zip.GZIPOutputStream

class IcebergInspectorTest {

    /** Minimal local writable FileIO strictly for test fixture creation (zero Hadoop). */
    private class LocalTestFileIO : FileIO {
        override fun newInputFile(path: String): InputFile = IcebergFiles.localInput(toFile(path))
        override fun newOutputFile(path: String): OutputFile = IcebergFiles.localOutput(toFile(path))
        override fun deleteFile(path: String) {
            toFile(path).delete()
        }

        private fun toFile(path: String): File {
            val clean = if (path.startsWith("file:")) {
                Path.of(java.net.URI.create(path.replace(" ", "%20"))).toFile()
            } else {
                File(path)
            }
            clean.parentFile?.mkdirs()
            return clean
        }
    }

    /** Minimal local TableOperations committing authentic Iceberg v2 metadata files without Hadoop. */
    private class LocalTestTableOperations(
        private val tableDir: Path,
        private val fileIO: FileIO = LocalTestFileIO(),
    ) : TableOperations {
        private var version = 0
        private var currentMeta: TableMetadata? = null

        fun initialize(schema: Schema, spec: PartitionSpec, locationOverride: String? = null): BaseTable {
            val loc = locationOverride ?: tableDir.toAbsolutePath().toString().replace('\\', '/')
            val initial = TableMetadata.newTableMetadata(schema, spec, SortOrder.unsorted(), loc, mapOf("format-version" to "2"))
            commit(null, initial)
            return BaseTable(this, "test_table")
        }

        override fun current(): TableMetadata = currentMeta ?: error("Uninitialized table")

        override fun refresh(): TableMetadata = current()

        override fun commit(base: TableMetadata?, metadata: TableMetadata) {
            version++
            val metaFile = tableDir.resolve("metadata/v$version.metadata.json")
            Files.createDirectories(metaFile.parent)
            val metaPath = metaFile.toAbsolutePath().toString().replace('\\', '/')
            TableMetadataParser.write(metadata, fileIO.newOutputFile(metaPath))
            Files.writeString(tableDir.resolve("metadata/version-hint.text"), version.toString())
            currentMeta = TableMetadataParser.read(fileIO.newInputFile(metaPath))
        }

        override fun io(): FileIO = fileIO

        override fun metadataFileLocation(fileName: String): String =
            tableDir.resolve("metadata/$fileName").toAbsolutePath().toString().replace('\\', '/')

        override fun locationProvider(): LocationProvider =
            org.apache.iceberg.LocationProviders.locationsFor(current().location(), current().properties())
    }

    @Test
    fun `streaming burst followed by compaction tracks snapshot time travel and tombstones cleanly`(@TempDir tmp: Path) {
        val schema = Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "event_date", Types.StringType.get()),
        )
        val spec = PartitionSpec.builderFor(schema).identity("event_date").build()
        val ops = LocalTestTableOperations(tmp)
        val table = ops.initialize(schema, spec)

        val part1 = PartitionData(spec.partitionType()).apply { set(0, "2026-11-01") }
        val part2 = PartitionData(spec.partitionType()).apply { set(0, "2026-11-02") }

        val tinyFiles = (1..40).map { i ->
            val p = if (i % 2 == 0) part1 else part2
            DataFiles.builder(spec)
                .withPath("${table.location()}/data/tiny-$i.parquet")
                .withFormat(FileFormat.PARQUET)
                .withPartition(p)
                .withRecordCount(500L)
                .withFileSizeInBytes(250_000L)
                .build()
        }
        val append = table.newFastAppend()
        tinyFiles.forEach { append.appendFile(it) }
        append.commit()
        val burstSnapId = table.currentSnapshot().snapshotId()

        val compacted = listOf(part1, part2).mapIndexed { idx, p ->
            DataFiles.builder(spec)
                .withPath("${table.location()}/data/compacted-$idx.parquet")
                .withFormat(FileFormat.PARQUET)
                .withPartition(p)
                .withRecordCount(10_000L)
                .withFileSizeInBytes(260_000_000L)
                .build()
        }
        table.newRewrite().rewriteFiles(tinyFiles.toSet(), emptySet(), compacted.toSet(), emptySet()).commit()
        val compactedSnapId = table.currentSnapshot().snapshotId()

        val storage = LocalFileStorage(tmp)

        // Fast summary check
        val fastSummary = IcebergInspector.readFastSummary(storage)
        assertEquals(compactedSnapId, fastSummary.currentSnapshotId)
        assertEquals(2L, fastSummary.summaryTotalDataFiles)

        // Inspect latest compacted snapshot
        val latestState = IcebergInspector.inspect(storage)
        assertEquals(TableFormat.ICEBERG, latestState.format)
        assertEquals(TableHealthMode.PARTITIONED, latestState.healthMode)
        assertEquals(2L, latestState.files.totalObservedDataFiles)
        assertEquals(520_000_000L, latestState.files.totalObservedDataBytes)
        assertEquals(2, latestState.snapshots.size)

        // Time travel back to burst snapshot
        val burstState = IcebergInspector.inspect(storage, requestedSnapshotId = burstSnapId)
        assertEquals(40L, burstState.files.totalObservedDataFiles)
        assertEquals(10_000_000L, burstState.files.totalObservedDataBytes)
    }

    @Test
    fun `handles schema evolution, partition spec evolution separation, deletes, refs, and orphan DAG`(@TempDir tmp: Path) {
        val schema1 = Schema(
            Types.NestedField.required(1, "customer_id", Types.IntegerType.get()),
            Types.NestedField.required(2, "event_date", Types.StringType.get()),
            Types.NestedField.optional(3, "legacy_col", Types.StringType.get()),
            Types.NestedField.optional(4, "temp_flag", Types.BooleanType.get()),
        )
        val spec0 = PartitionSpec.builderFor(schema1).identity("event_date").build()
        val ops = LocalTestTableOperations(tmp)
        val table = ops.initialize(schema1, spec0)

        val p0 = PartitionData(spec0.partitionType()).apply { set(0, "2026-11-01") }
        val df0 = DataFiles.builder(spec0)
            .withPath("${table.location()}/data/df0.parquet")
            .withFormat(FileFormat.PARQUET)
            .withPartition(p0)
            .withRecordCount(1000L)
            .withFileSizeInBytes(32_000_000L)
            .build()
        table.newFastAppend().appendFile(df0).commit()
        val snap0Id = table.currentSnapshot().snapshotId()

        // Evolve schema & partition spec (spec1 adds region while keeping same event_date string prefix possibility)
        table.updateSchema()
            .addColumn("region", Types.StringType.get())
            .updateColumn("customer_id", Types.LongType.get())
            .renameColumn("legacy_col", "notes")
            .deleteColumn("temp_flag")
            .commit()
        table.updateSpec().addField("region").commit()

        val spec1 = table.spec()
        assertEquals(1, spec1.specId())
        val p1 = PartitionData(spec1.partitionType()).apply {
            set(0, "2026-11-01")
            set(1, "us-east")
        }
        val df1 = DataFiles.builder(spec1)
            .withPath("${table.location()}/data/df1.parquet")
            .withFormat(FileFormat.PARQUET)
            .withPartition(p1)
            .withRecordCount(2000L)
            .withFileSizeInBytes(64_000_000L)
            .build()
        table.newFastAppend().appendFile(df1).commit()

        // Add position + equality delete files
        val posDel = FileMetadata.deleteFileBuilder(spec1)
            .ofPositionDeletes()
            .withPath("${table.location()}/data/pos-del-1.parquet")
            .withFormat(FileFormat.PARQUET)
            .withPartition(p1)
            .withRecordCount(15L)
            .withFileSizeInBytes(4096L)
            .withReferencedDataFile("${table.location()}/data/df1.parquet")
            .build()
        val eqDel = FileMetadata.deleteFileBuilder(spec1)
            .ofEqualityDeletes(1)
            .withPath("${table.location()}/data/eq-del-1.parquet")
            .withFormat(FileFormat.PARQUET)
            .withPartition(p1)
            .withRecordCount(4L)
            .withFileSizeInBytes(2048L)
            .build()
        table.newRowDelta().addDeletes(posDel).addDeletes(eqDel).commit()

        // Add branch & tag
        table.manageSnapshots()
            .createBranch("staging", table.currentSnapshot().snapshotId())
            .createTag("release_v1", snap0Id)
            .commit()

        val storage = LocalFileStorage(tmp)
        val state = IcebergInspector.inspect(storage)

        assertEquals(2L, state.files.totalObservedDataFiles)
        assertEquals(1L, state.files.totalObservedPosDeleteFiles)
        assertEquals(1L, state.files.totalObservedEqDeleteFiles)
        assertTrue(state.deleteSummary.isEstimate, "Equality deletes must mark delete summary as estimate")
        assertTrue(state.schemas.size >= 2)
        assertTrue(state.refs.any { it.name == "staging" && it.type.name == "BRANCH" })
        assertTrue(state.refs.any { it.name == "release_v1" && it.type.name == "TAG" })

        // Verify partition stats never merge across spec 0 and spec 1
        val specsInPartitions = state.files.streamingAggregates.partitionStats.map { it.partition.specId }.toSet()
        assertEquals(setOf(0, 1), specsInPartitions)

        // Simulate expired parent snapshot (orphan DAG node) by removing snap0 from metadata copy
        val currentMeta = ops.current()
        val orphanMeta = TableMetadata.buildFrom(currentMeta)
            .removeSnapshots(listOf(snap0Id))
            .build()
        val orphanPath = tmp.resolve("metadata/v99.metadata.json")
        TableMetadataParser.write(orphanMeta, LocalTestFileIO().newOutputFile(orphanPath.toString()))
        val orphanState = IcebergInspector.inspect(storage, explicitMetadataPath = "metadata/v99.metadata.json")
        assertTrue(orphanState.snapshots.any { it.parentId == snap0Id })
    }

    @Test
    fun `rebases s3a baked paths onto copied local dir and reads gzipped metadata`(@TempDir tmp: Path) {
        val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get()))
        val spec = PartitionSpec.unpartitioned()
        val ops = LocalTestTableOperations(tmp)
        val table = ops.initialize(schema, spec)

        val df = DataFiles.builder(spec)
            .withPath("${table.location()}/data/part-0.parquet")
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(100L)
            .withFileSizeInBytes(10_000_000L)
            .build()
        table.newFastAppend().appendFile(df).commit()

        // Rewrite v2 metadata JSON replacing local root with s3a://old-bucket/warehouse/orders and gzip it
        val metaFiles = Files.list(tmp.resolve("metadata")).use { s ->
            s.filter { it.fileName.toString().endsWith(".metadata.json") }.sorted().toList()
        }
        val latestMetaFile = metaFiles.last()
        val localRootNorm = tmp.toAbsolutePath().toString().replace('\\', '/')
        val rewrittenJson = Files.readString(latestMetaFile)
            .replace(localRootNorm, "s3a://old-bucket/warehouse/orders")

        val gzPath = tmp.resolve("metadata/v50.metadata.json.gz")
        GZIPOutputStream(Files.newOutputStream(gzPath)).use { gz ->
            gz.write(rewrittenJson.toByteArray(Charsets.UTF_8))
        }
        Files.writeString(tmp.resolve("metadata/version-hint.text"), "50")

        val storage = LocalFileStorage(tmp)
        val state = IcebergInspector.inspect(storage)
        assertEquals(ResolutionMethod.VERSION_HINT, state.resolutionMethod)
        assertEquals("metadata/v50.metadata.json.gz", state.resolvedMetadataPath)
        assertEquals(1L, state.files.totalObservedDataFiles)
        assertTrue(state.warnings.isNotEmpty())
    }

    @Test
    fun `Hadoop-style gz metadata file name is resolved via the version hint`(@TempDir tmp: Path) {
        val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get()))
        val spec = PartitionSpec.unpartitioned()
        val ops = LocalTestTableOperations(tmp)
        val table = ops.initialize(schema, spec)

        val df = DataFiles.builder(spec)
            .withPath("${table.location()}/data/part-0.parquet")
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(100L)
            .withFileSizeInBytes(10_000_000L)
            .build()
        table.newFastAppend().appendFile(df).commit()

        // Rewrite v2 metadata JSON replacing local root with s3a://old-bucket/warehouse/orders and gzip it
        val metaFiles = Files.list(tmp.resolve("metadata")).use { s ->
            s.filter { it.fileName.toString().endsWith(".metadata.json") }.sorted().toList()
        }
        val latestMetaFile = metaFiles.last()
        val localRootNorm = tmp.toAbsolutePath().toString().replace('\\', '/')
        val rewrittenJson = Files.readString(latestMetaFile)
            .replace(localRootNorm, "s3a://old-bucket/warehouse/orders")

        val gzPath = tmp.resolve("metadata/v50.gz.metadata.json")
        GZIPOutputStream(Files.newOutputStream(gzPath)).use { gz ->
            gz.write(rewrittenJson.toByteArray(Charsets.UTF_8))
        }
        Files.writeString(tmp.resolve("metadata/version-hint.text"), "50")

        val storage = LocalFileStorage(tmp)
        val state = IcebergInspector.inspect(storage)
        assertEquals(ResolutionMethod.VERSION_HINT, state.resolutionMethod)
        assertEquals("metadata/v50.gz.metadata.json", state.resolvedMetadataPath)
        assertEquals(1L, state.files.totalObservedDataFiles)
        assertTrue(state.warnings.isNotEmpty())
    }

    @Test
    fun `Hadoop-style gz metadata file name is found by directory listing without a hint`(@TempDir tmp: Path) {
        val schema = Schema(Types.NestedField.required(1, "id", Types.LongType.get()))
        val spec = PartitionSpec.unpartitioned()
        val ops = LocalTestTableOperations(tmp)
        val table = ops.initialize(schema, spec)

        val df = DataFiles.builder(spec)
            .withPath("${table.location()}/data/part-0.parquet")
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(100L)
            .withFileSizeInBytes(10_000_000L)
            .build()
        table.newFastAppend().appendFile(df).commit()

        // Rewrite v2 metadata JSON replacing local root with s3a://old-bucket/warehouse/orders and gzip it
        val metaFiles = Files.list(tmp.resolve("metadata")).use { s ->
            s.filter { it.fileName.toString().endsWith(".metadata.json") }.sorted().toList()
        }
        val latestMetaFile = metaFiles.last()
        val localRootNorm = tmp.toAbsolutePath().toString().replace('\\', '/')
        val rewrittenJson = Files.readString(latestMetaFile)
            .replace(localRootNorm, "s3a://old-bucket/warehouse/orders")

        val gzPath = tmp.resolve("metadata/v50.gz.metadata.json")
        GZIPOutputStream(Files.newOutputStream(gzPath)).use { gz ->
            gz.write(rewrittenJson.toByteArray(Charsets.UTF_8))
        }
        
        Files.deleteIfExists(tmp.resolve("metadata/version-hint.text"))

        val storage = LocalFileStorage(tmp)
        val state = IcebergInspector.inspect(storage)
        assertEquals(ResolutionMethod.HIGHEST_METADATA_LISTING, state.resolutionMethod)
        assertEquals("metadata/v50.gz.metadata.json", state.resolvedMetadataPath)
        assertEquals(1L, state.files.totalObservedDataFiles)
        assertTrue(state.warnings.isNotEmpty())
    }

    @Test
    fun `offline pruning simulator uses StaticTable planFiles and prunes exact files`(@TempDir tmp: Path) {
        val schema = Schema(
            Types.NestedField.required(1, "customer_id", Types.IntegerType.get()),
            Types.NestedField.required(2, "event_date", Types.StringType.get()),
        )
        val spec = PartitionSpec.builderFor(schema).identity("event_date").build()
        val ops = LocalTestTableOperations(tmp)
        val table = ops.initialize(schema, spec)

        fun buildBoundedFile(name: String, date: String, minCust: Int, maxCust: Int, size: Long): org.apache.iceberg.DataFile {
            val part = PartitionData(spec.partitionType()).apply { set(0, date) }
            val metrics = Metrics(
                1000L,
                mapOf(1 to 4000L, 2 to 8000L),
                mapOf(1 to 1000L, 2 to 1000L),
                mapOf(1 to 0L, 2 to 0L),
                emptyMap(),
                mapOf(
                    1 to Conversions.toByteBuffer(Types.IntegerType.get(), minCust),
                    2 to Conversions.toByteBuffer(Types.StringType.get(), date),
                ),
                mapOf(
                    1 to Conversions.toByteBuffer(Types.IntegerType.get(), maxCust),
                    2 to Conversions.toByteBuffer(Types.StringType.get(), date),
                ),
            )
            return DataFiles.builder(spec)
                .withPath("${table.location()}/data/$name.parquet")
                .withFormat(FileFormat.PARQUET)
                .withPartition(part)
                .withMetrics(metrics)
                .withRecordCount(1000L)
                .withFileSizeInBytes(size)
                .build()
        }

        val f1 = buildBoundedFile("f1", "2026-11-01", 1, 10, 10_000_000L)
        val f2 = buildBoundedFile("f2", "2026-11-01", 40, 50, 15_000_000L) // ONLY matching file!
        val f3 = buildBoundedFile("f3", "2026-11-01", 100, 200, 20_000_000L)
        val f4 = buildBoundedFile("f4", "2026-11-02", 40, 50, 25_000_000L)

        table.newFastAppend()
            .appendFile(f1)
            .appendFile(f2)
            .appendFile(f3)
            .appendFile(f4)
            .commit()

        val ctx = IcebergInspector.inspectWithContext(LocalFileStorage(tmp))
        val result = IcebergPruningSimulator.simulate(ctx, "WHERE event_date = '2026-11-01' AND customer_id = 42")

        assertEquals(4L, result.totalFiles)
        assertEquals(1L, result.scannedFiles)
        assertEquals(3L, result.skippedFiles)
        assertEquals(15_000_000L, result.scannedBytes)
        assertFalse(result.isEstimate)

        var matchedIdx = -1
        for (i in 0 until ctx.snapshotState.files.storedCount) {
            if (result.scannedMask.get(i)) matchedIdx = i
        }
        assertTrue(matchedIdx >= 0)
        assertTrue(ctx.snapshotState.files.pathAt(matchedIdx).endsWith("f2.parquet"))
    }

    @Test
    fun `supports Iceberg v1 inline manifests with no manifest-list and marks heuristic resolution`(@TempDir tmp: Path) {
        val metaDir = tmp.resolve("metadata")
        Files.createDirectories(metaDir)
        val schema = Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "day", Types.StringType.get()),
        )
        val spec = PartitionSpec.builderFor(schema).identity("day").build()
        val loc = tmp.toAbsolutePath().toString().replace('\\', '/')
        val snapId = 500L

        val mfFile = metaDir.resolve("v1-inline-manifest.avro")
        val writer = org.apache.iceberg.ManifestFiles.write(1, spec, IcebergFiles.localOutput(mfFile.toFile()), snapId)
        val part = PartitionData(spec.partitionType()).apply { set(0, "2026-11-01") }
        writer.use { w ->
            w.add(
                DataFiles.builder(spec)
                    .withPath("$loc/data/day=2026-11-01/v1.parquet")
                    .withFormat(FileFormat.PARQUET)
                    .withPartition(part)
                    .withRecordCount(250L)
                    .withFileSizeInBytes(1_500_000L)
                    .build(),
            )
        }
        val mf = writer.toManifestFile()
        val v1Json = """
            {
              "format-version": 1,
              "table-uuid": "33333333-3333-3333-3333-333333333333",
              "location": "$loc",
              "last-updated-ms": 1700000000000,
              "last-column-id": 2,
              "schema": {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"},{"id":2,"name":"day","required":true,"type":"string"}]},
              "partition-spec": [{"name":"day","transform":"identity","source-id":2,"field-id":1000}],
              "properties": {},
              "current-snapshot-id": $snapId,
              "snapshots": [
                {
                  "snapshot-id": $snapId,
                  "timestamp-ms": 1700000000000,
                  "summary": {"operation":"append"},
                  "manifests": ["${mf.path().replace("\\", "/")}"]
                }
              ],
              "snapshot-log": [{"timestamp-ms":1700000000000,"snapshot-id":$snapId}]
            }
        """.trimIndent()
        Files.writeString(metaDir.resolve("00001-inline.metadata.json"), v1Json)

        val storage = LocalFileStorage(tmp)
        val listedState = IcebergInspector.inspect(storage)
        assertEquals(ResolutionMethod.HIGHEST_METADATA_LISTING, listedState.resolutionMethod)
        assertTrue(listedState.isHeuristicResolution)
        assertEquals(1L, listedState.files.totalObservedDataFiles)
        assertEquals(1_500_000L, listedState.files.totalObservedDataBytes)

        val explicitState = IcebergInspector.inspect(storage, explicitMetadataPath = "metadata/00001-inline.metadata.json")
        assertEquals(ResolutionMethod.EXPLICIT_METADATA, explicitState.resolutionMethod)
        assertFalse(explicitState.isHeuristicResolution)
    }

    @Test
    fun `supports Iceberg v3 metadata with variant, timestamp_ns, row lineage, and Puffin DV`(@TempDir tmp: Path) {
        val metaDir = tmp.resolve("metadata")
        Files.createDirectories(metaDir)
        val schema = Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "payload", Types.VariantType.get()),
            Types.NestedField.optional(3, "ts_ns", Types.TimestampNanoType.withoutZone()),
        )
        val spec = PartitionSpec.unpartitioned()
        val loc = tmp.toAbsolutePath().toString().replace('\\', '/')
        val snapId = 900L

        val dataMfPath = metaDir.resolve("v3-data.avro")
        val dataWriter = org.apache.iceberg.ManifestFiles.write(3, spec, IcebergFiles.localOutput(dataMfPath.toFile()), snapId)
        dataWriter.use { w ->
            w.add(
                DataFiles.builder(spec)
                    .withPath("$loc/data/v3-0.parquet")
                    .withFormat(FileFormat.PARQUET)
                    .withRecordCount(1000L)
                    .withFileSizeInBytes(8_000_000L)
                    .withFirstRowId(0L)
                    .build(),
            )
        }
        val dataMf = dataWriter.toManifestFile()

        val delMfPath = metaDir.resolve("v3-del.avro")
        val delWriter = org.apache.iceberg.ManifestFiles.writeDeleteManifest(3, spec, IcebergFiles.localOutput(delMfPath.toFile()), snapId)
        delWriter.use { w ->
            w.add(
                FileMetadata.deleteFileBuilder(spec)
                    .ofPositionDeletes()
                    .withPath("$loc/data/puffin-dv-1.puffin")
                    .withFormat(FileFormat.PUFFIN)
                    .withRecordCount(17L)
                    .withFileSizeInBytes(4096L)
                    .withReferencedDataFile("$loc/data/v3-0.parquet")
                    .withContentOffset(64L)
                    .withContentSizeInBytes(256L)
                    .build(),
            )
        }
        val delMf = delWriter.toManifestFile()

        // Write v3 manifest list via Iceberg's public Snapshot + TableMetadata JSON builder
        val v3Meta = TableMetadata.buildFromEmpty(3)
            .assignUUID()
            .setLocation(loc)
            .addSchema(schema)
            .addPartitionSpec(spec)
            .addSortOrder(SortOrder.unsorted())
            .build()

        // Write a manifest list via TableMetadataParser + BaseTable? Even simpler:
        // Use LocalTestTableOperations? Wait: TableMetadata.buildFrom(v3Meta) + BaseTable writes manifest list!
        val v3MetaPath = metaDir.resolve("v1.metadata.json")
        TableMetadataParser.write(v3Meta, LocalTestFileIO().newOutputFile(v3MetaPath.toString()))
        // Now commit data + Puffin DV through BaseTable on v3 metadata!
        val v3Ops = object : TableOperations {
            private var ver = 1
            private var cur = TableMetadataParser.read(LocalTestFileIO().newInputFile(v3MetaPath.toString()))
            override fun current(): TableMetadata = cur
            override fun refresh(): TableMetadata = cur
            override fun commit(base: TableMetadata?, metadata: TableMetadata) {
                ver++
                val p = metaDir.resolve("v$ver.metadata.json").toAbsolutePath().toString().replace('\\', '/')
                TableMetadataParser.write(metadata, LocalTestFileIO().newOutputFile(p))
                Files.writeString(metaDir.resolve("version-hint.text"), ver.toString())
                cur = TableMetadataParser.read(LocalTestFileIO().newInputFile(p))
            }
            override fun io(): FileIO = LocalTestFileIO()
            override fun metadataFileLocation(fileName: String): String =
                metaDir.resolve(fileName).toAbsolutePath().toString().replace('\\', '/')
            override fun locationProvider(): LocationProvider =
                org.apache.iceberg.LocationProviders.locationsFor(cur.location(), cur.properties())
        }
        val v3Table = BaseTable(v3Ops, "v3_tbl")
        v3Table.newFastAppend().appendFile(
            DataFiles.builder(spec)
                .withPath("$loc/data/v3-0.parquet")
                .withFormat(FileFormat.PARQUET)
                .withRecordCount(1000L)
                .withFileSizeInBytes(8_000_000L)
                .build(),
        ).commit()
        v3Table.newRowDelta().addDeletes(
            FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath("$loc/data/puffin-dv-1.puffin")
                .withFormat(FileFormat.PUFFIN)
                .withRecordCount(17L)
                .withFileSizeInBytes(4096L)
                .withReferencedDataFile("$loc/data/v3-0.parquet")
                .withContentOffset(64L)
                .withContentSizeInBytes(256L)
                .build(),
        ).commit()

        val state = IcebergInspector.inspect(LocalFileStorage(tmp))
        assertEquals(1L, state.files.totalObservedDataFiles)
        assertEquals(1L, state.files.totalObservedPosDeleteFiles)
        assertEquals(1L, state.files.totalObservedDeletionVectors)
        assertEquals(1L, state.deleteSummary.deletionVectorCount)
        assertEquals(17L, state.deleteSummary.exactDeletedRows)
        val fieldTypes = state.currentSchema()!!.fields.associate { it.name to it.typeString }
        assertEquals("variant", fieldTypes["payload"])
        assertEquals("timestamp_ns", fieldTypes["ts_ns"])
    }
}
