package com.lakehouselens.delta

import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

class DeltaInspectorTest {

    private val mapper = ObjectMapper()

    private fun writeParquetCheckpoint(
        tmpDir: Path,
        outFile: Path,
        compression: String,
        sidecarOnly: Boolean = false,
        rows: List<Map<String, Any?>>,
    ) {
        Files.createDirectories(outFile.parent)
        val scriptStream = DeltaInspectorTest::class.java.getResourceAsStream("/write_delta_checkpoint.py")
            ?: error("Missing test resource /write_delta_checkpoint.py")
        val scriptFile = tmpDir.resolve("write_delta_checkpoint.py")
        if (!Files.exists(scriptFile)) {
            Files.write(scriptFile, scriptStream.readAllBytes())
        }
        val specFile = Files.createTempFile(tmpDir, "cp-spec-", ".json")
        val spec = mapOf(
            "compression" to compression,
            "sidecarOnly" to sidecarOnly,
            "rows" to rows,
        )
        Files.writeString(specFile, mapper.writeValueAsString(spec))

        val proc = ProcessBuilder("python", scriptFile.toString(), specFile.toString(), outFile.toString())
            .redirectErrorStream(true)
            .start()
        val output = proc.inputStream.bufferedReader().readText()
        val code = proc.waitFor()
        assertEquals(0, code, "pyarrow checkpoint writer failed ($code): $output")
    }

    private fun verName(v: Long): String = "%020d".format(v)

    @Test
    fun `reads snappy single checkpoint, falls back from incomplete multipart, and skips stats unless requested`(@TempDir tmp: Path) {
        val logDir = tmp.resolve("_delta_log")
        Files.createDirectories(logDir)

        val schemaStr = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}},{"name":"day","type":"string","nullable":false,"metadata":{}}]}"""
        // Commit 0 & 1
        Files.writeString(
            logDir.resolve("${verName(0)}.json"),
            """
            {"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
            {"metaData":{"id":"t1","name":"events","schemaString":${mapper.writeValueAsString(schemaStr)},"partitionColumns":["day"],"configuration":{}}}
            {"add":{"path":"day=2026-11-01/f0.parquet","partitionValues":{"day":"2026-11-01"},"size":500000,"modificationTime":1000,"dataChange":true,"stats":"{\"numRecords\":100}"}}
            {"commitInfo":{"timestamp":1000,"operation":"WRITE"}}
            """.trimIndent(),
        )
        Files.writeString(
            logDir.resolve("${verName(1)}.json"),
            """
            {"add":{"path":"day=2026-11-01/f1.parquet","partitionValues":{"day":"2026-11-01"},"size":600000,"modificationTime":2000,"dataChange":true,"stats":"{\"numRecords\":200}"}}
            {"commitInfo":{"timestamp":2000,"operation":"WRITE"}}
            """.trimIndent(),
        )
        Files.writeString(
            logDir.resolve("${verName(2)}.json"),
            """
            {"add":{"path":"day=2026-11-02/f2.parquet","partitionValues":{"day":"2026-11-02"},"size":700000,"modificationTime":3000,"dataChange":true}}
            {"commitInfo":{"timestamp":3000,"operation":"WRITE"}}
            """.trimIndent(),
        )

        // Snappy single-file V1 checkpoint at version 2
        val cp2Path = logDir.resolve("${verName(2)}.checkpoint.parquet")
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = cp2Path,
            compression = "SNAPPY",
            rows = listOf(
                mapOf("protocol" to mapOf("minReaderVersion" to 1, "minWriterVersion" to 2)),
                mapOf("metaData" to mapOf("id" to "t1", "name" to "events", "schemaString" to schemaStr, "partitionColumns" to listOf("day"), "configuration" to emptyMap<String, String>())),
                mapOf("add" to mapOf("path" to "day=2026-11-01/f0.parquet", "partitionValues" to mapOf("day" to "2026-11-01"), "size" to 500_000L, "modificationTime" to 1000L, "dataChange" to true, "stats" to """{"numRecords":100}""")),
                mapOf("add" to mapOf("path" to "day=2026-11-01/f1.parquet", "partitionValues" to mapOf("day" to "2026-11-01"), "size" to 600_000L, "modificationTime" to 2000L, "dataChange" to true, "stats" to """{"numRecords":200}""")),
                mapOf("add" to mapOf("path" to "day=2026-11-02/f2.parquet", "partitionValues" to mapOf("day" to "2026-11-02"), "size" to 700_000L, "modificationTime" to 3000L, "dataChange" to true, "stats" to """{"numRecords":300}""")),
            ),
        )

        // Also test uncompressed multipart checkpoint at version 3 (complete 2/2) AND incomplete multipart at version 4 (1/2)
        Files.writeString(
            logDir.resolve("${verName(3)}.json"),
            """
            {"remove":{"path":"day=2026-11-01/f0.parquet"}}
            {"add":{"path":"day=2026-11-02/f3.parquet","partitionValues":{"day":"2026-11-02"},"size":1000000,"modificationTime":4000,"dataChange":true}}
            {"commitInfo":{"timestamp":4000,"operation":"MERGE"}}
            """.trimIndent(),
        )
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = logDir.resolve("${verName(3)}.checkpoint.0000000001.0000000002.parquet"),
            compression = "NONE",
            rows = listOf(
                mapOf("protocol" to mapOf("minReaderVersion" to 1, "minWriterVersion" to 2)),
                mapOf("metaData" to mapOf("id" to "t1", "name" to "events", "schemaString" to schemaStr, "partitionColumns" to listOf("day"), "configuration" to emptyMap<String, String>())),
                mapOf("add" to mapOf("path" to "day=2026-11-01/f1.parquet", "partitionValues" to mapOf("day" to "2026-11-01"), "size" to 600_000L, "modificationTime" to 2000L, "dataChange" to true, "stats" to """{"numRecords":200}""")),
            ),
        )
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = logDir.resolve("${verName(3)}.checkpoint.0000000002.0000000002.parquet"),
            compression = "NONE",
            rows = listOf(
                mapOf("add" to mapOf("path" to "day=2026-11-02/f2.parquet", "partitionValues" to mapOf("day" to "2026-11-02"), "size" to 700_000L, "modificationTime" to 3000L, "dataChange" to true, "stats" to """{"numRecords":300}""")),
                mapOf("add" to mapOf("path" to "day=2026-11-02/f3.parquet", "partitionValues" to mapOf("day" to "2026-11-02"), "size" to 1_000_000L, "modificationTime" to 4000L, "dataChange" to true, "stats" to """{"numRecords":400}""")),
            ),
        )

        // Commit 4 + INCOMPLETE multipart checkpoint at version 4 (only part 1 of 2!) + stale _last_checkpoint pointing to 4
        Files.writeString(
            logDir.resolve("${verName(4)}.json"),
            """
            {"add":{"path":"day=2026-11-03/f4.parquet","partitionValues":{"day":"2026-11-03"},"size":2000000,"modificationTime":5000,"dataChange":true}}
            {"commitInfo":{"timestamp":5000,"operation":"WRITE"}}
            """.trimIndent(),
        )
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = logDir.resolve("${verName(4)}.checkpoint.0000000001.0000000002.parquet"),
            compression = "NONE",
            rows = listOf(
                mapOf("protocol" to mapOf("minReaderVersion" to 1, "minWriterVersion" to 2)),
            ),
        )
        Files.writeString(logDir.resolve("_last_checkpoint"), """{"version":4,"size":1,"parts":2}""")

        val inspector = DeltaInspector()
        val storage = LocalFileStorage(tmp)

        // Inspect with includeStats = false -> stats are skipped in Parquet projection!
        val ctxNoStats = inspector.inspectWithContext(storage, includeStats = false)
        assertEquals(TableFormat.DELTA, ctxNoStats.snapshotState.format)
        assertEquals(4L, ctxNoStats.snapshotState.currentSnapshotId)
        assertEquals(4L, ctxNoStats.snapshotState.files.totalObservedDataFiles)
        assertEquals(4_300_000L, ctxNoStats.snapshotState.files.totalObservedDataBytes)
        assertTrue(ctxNoStats.snapshotState.warnings.any { it.contains("incomplete multipart checkpoint", ignoreCase = true) })
        // Files coming from v3 checkpoint must have statsJson == null when includeStats=false
        val f1FromCp = ctxNoStats.activeFiles.values.first { it.decodedPath.endsWith("f1.parquet") }
        assertNull(f1FromCp.statsJson)

        // Inspect with includeStats = true -> stats are read from Parquet checkpoint
        val ctxWithStats = inspector.inspectWithContext(storage, includeStats = true)
        val f1WithStats = ctxWithStats.activeFiles.values.first { it.decodedPath.endsWith("f1.parquet") }
        assertTrue(f1WithStats.statsJson?.contains("200") == true)

        // Time travel to version 2 (uses snappy single-file checkpoint!)
        val v2State = inspector.inspect(storage, requestedVersion = 2L)
        assertEquals(2L, v2State.currentSnapshotId)
        assertEquals(3L, v2State.files.totalObservedDataFiles)
        assertEquals(1_800_000L, v2State.files.totalObservedDataBytes)
    }

    @Test
    fun `reads V2 checkpoint with sidecars and reconciles Deletion Vectors by path and dv uniqueId`(@TempDir tmp: Path) {
        val logDir = tmp.resolve("_delta_log")
        val sidecarDir = logDir.resolve("_sidecars")
        Files.createDirectories(sidecarDir)

        val schemaStr = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}}]}"""
        val dv1 = mapOf("storageType" to "u", "pathOrInlineDv" to "dv-file-1", "offset" to 4, "sizeInBytes" to 40, "cardinality" to 12L)
        val dv2 = mapOf("storageType" to "u", "pathOrInlineDv" to "dv-file-2", "offset" to 8, "sizeInBytes" to 44, "cardinality" to 37L)
        val dvInline = mapOf("storageType" to "i", "pathOrInlineDv" to "wi7^", "offset" to null, "sizeInBytes" to 24, "cardinality" to 5L)

        // Sidecar contains part-A with dv1 + part-C (to be removed in v1)
        val sidecarName = "sidecar-001.parquet"
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = sidecarDir.resolve(sidecarName),
            compression = "SNAPPY",
            sidecarOnly = true,
            rows = listOf(
                mapOf("add" to mapOf("path" to "part%20A.parquet", "partitionValues" to emptyMap<String, String>(), "size" to 10_000_000L, "modificationTime" to 1000L, "dataChange" to true, "deletionVector" to dv1)),
                mapOf("add" to mapOf("path" to "part-C.parquet", "partitionValues" to emptyMap<String, String>(), "size" to 5_000_000L, "modificationTime" to 1000L, "dataChange" to true)),
            ),
        )

        // V2 checkpoint at version 0 pointing to sidecar
        val cpV2 = logDir.resolve("${verName(0)}.checkpoint.${java.util.UUID.randomUUID()}.parquet")
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = cpV2,
            compression = "SNAPPY",
            rows = listOf(
                mapOf("protocol" to mapOf("minReaderVersion" to 3, "minWriterVersion" to 7, "readerFeatures" to listOf("deletionVectors", "v2Checkpoint"), "writerFeatures" to listOf("deletionVectors", "v2Checkpoint"))),
                mapOf("metaData" to mapOf("id" to "v2tbl", "schemaString" to schemaStr, "partitionColumns" to emptyList<String>(), "configuration" to emptyMap<String, String>())),
                mapOf("sidecar" to mapOf("path" to sidecarName, "sizeInBytes" to Files.size(sidecarDir.resolve(sidecarName)), "modificationTime" to 1000L)),
            ),
        )

        // Commit 1 removes (part A, dv1), adds (part A, dv2), removes part-C, adds part-B with inline DV
        Files.writeString(
            logDir.resolve("${verName(1)}.json"),
            """
            {"remove":{"path":"part%20A.parquet","deletionVector":{"storageType":"u","pathOrInlineDv":"dv-file-1","offset":4,"sizeInBytes":40,"cardinality":12}}}
            {"add":{"path":"part%20A.parquet","partitionValues":{},"size":10000000,"modificationTime":2000,"dataChange":false,"deletionVector":{"storageType":"u","pathOrInlineDv":"dv-file-2","offset":8,"sizeInBytes":44,"cardinality":37}}}
            {"remove":{"path":"part-C.parquet"}}
            {"add":{"path":"part-B.parquet","partitionValues":{},"size":20000000,"modificationTime":2000,"dataChange":true,"deletionVector":{"storageType":"i","pathOrInlineDv":"wi7^","sizeInBytes":24,"cardinality":5}}}
            {"commitInfo":{"inCommitTimestamp":9000000,"operation":"DELETE"}}
            """.trimIndent(),
        )

        val state = DeltaInspector().inspect(LocalFileStorage(tmp))
        assertEquals(2L, state.files.totalObservedDataFiles)
        assertEquals(30_000_000L, state.files.totalObservedDataBytes)
        assertEquals(2L, state.deleteSummary.deletionVectorCount)
        assertEquals(42L, state.deleteSummary.exactDeletedRows)
        assertFalse(state.deleteSummary.isEstimate)
        assertTrue((0 until state.files.storedCount).any { state.files.pathAt(it) == "part A.parquet" })
        assertEquals(9000000L, state.snapshots.last().timestampMs)
    }

    @Test
    fun `maps physical column names, detects liquid clustering, reads crc, enforces protocol gate, and prunes`(@TempDir tmp: Path) {
        val logDir = tmp.resolve("_delta_log")
        Files.createDirectories(logDir)

        val schemaV0 = """{"type":"struct","fields":[{"name":"event_date","type":"string","nullable":false,"metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-uuid-date"}},{"name":"customer_id","type":"long","nullable":false,"metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"col-uuid-cust"}}]}"""
        val schemaV1 = """{"type":"struct","fields":[{"name":"event_date","type":"string","nullable":false,"metadata":{"delta.columnMapping.id":1,"delta.columnMapping.physicalName":"col-uuid-date"}},{"name":"customer_id","type":"long","nullable":false,"metadata":{"delta.columnMapping.id":2,"delta.columnMapping.physicalName":"col-uuid-cust"}},{"name":"amount","type":"double","nullable":true,"metadata":{"delta.columnMapping.id":3,"delta.columnMapping.physicalName":"col-uuid-amt"}}]}"""

        Files.writeString(
            logDir.resolve("${verName(0)}.json"),
            """
            {"protocol":{"minReaderVersion":2,"minWriterVersion":5}}
            {"metaData":{"id":"cm1","schemaString":${mapper.writeValueAsString(schemaV0)},"partitionColumns":["col-uuid-date"],"configuration":{"delta.columnMapping.mode":"name"}}}
            {"add":{"path":"part-1.parquet","partitionValues":{"col-uuid-date":"2026-11-01"},"size":5000000,"modificationTime":1000,"dataChange":true,"stats":"{\"numRecords\":100,\"minValues\":{\"col-uuid-cust\":1},\"maxValues\":{\"col-uuid-cust\":20}}"}}
            {"add":{"path":"part-2.parquet","partitionValues":{"col-uuid-date":"2026-11-01"},"size":8000000,"modificationTime":1000,"dataChange":true,"stats":"{\"numRecords\":100,\"minValues\":{\"col-uuid-cust\":40},\"maxValues\":{\"col-uuid-cust\":50}}"}}
            {"add":{"path":"part-3.parquet","partitionValues":{"col-uuid-date":"2026-11-02"},"size":9000000,"modificationTime":1000,"dataChange":true,"stats":"{\"numRecords\":100,\"minValues\":{\"col-uuid-cust\":40},\"maxValues\":{\"col-uuid-cust\":50}}"}}
            {"commitInfo":{"timestamp":1000,"operation":"WRITE"}}
            """.trimIndent(),
        )
        Files.writeString(
            logDir.resolve("${verName(1)}.json"),
            """
            {"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["columnMapping","domainMetadata","clustering"],"writerFeatures":["columnMapping","domainMetadata","clustering"]}}
            {"metaData":{"id":"cm1","schemaString":${mapper.writeValueAsString(schemaV1)},"partitionColumns":["col-uuid-date"],"configuration":{"delta.columnMapping.mode":"name"}}}
            {"domainMetadata":{"domain":"delta.clustering","configuration":"{\"clusteringColumns\":[[\"col-uuid-cust\"]]}","removed":false}}
            {"commitInfo":{"timestamp":2000,"operation":"SET TBLPROPERTIES"}}
            """.trimIndent(),
        )
        Files.writeString(
            logDir.resolve("${verName(1)}.crc"),
            """{"tableSizeBytes":22000000,"numFiles":3,"numDeletedRecordsOpt":0}""",
        )

        val inspector = DeltaInspector()
        val storage = LocalFileStorage(tmp)

        // CRC fast path check
        val crc = inspector.readCrcFastPath(storage)
        assertEquals(3L, crc?.numFiles)
        assertEquals(22_000_000L, crc?.tableSizeBytes)

        val ctx = inspector.inspectWithContext(storage, includeStats = true)
        val state = ctx.snapshotState
        assertEquals(TableHealthMode.LIQUID_CLUSTERED, state.healthMode)
        assertEquals(2, state.schemas.size)
        assertEquals(0, state.snapshots[0].schemaId)
        assertEquals(1, state.snapshots[1].schemaId)

        // Partition displays must use logical name "event_date=...", NEVER "col-uuid-date=..."
        assertTrue(state.files.partitions.any { it.displayValue == "event_date=2026-11-01" })
        assertFalse(state.files.partitions.any { it.displayValue.contains("col-uuid-date") })

        // Offline pruning over physical-mapped partitionValues + minValues/maxValues
        val prune = DeltaPruningSimulator.simulate(ctx, "WHERE event_date = '2026-11-01' AND customer_id = 42")
        assertEquals(3L, prune.totalFiles)
        assertEquals(1L, prune.scannedFiles)
        assertEquals(2L, prune.skippedFiles)
        assertEquals(8_000_000L, prune.scannedBytes)

        // Protocol gate rejects unknown future readerFeatures cleanly
        Files.writeString(
            logDir.resolve("${verName(2)}.json"),
            """{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["columnMapping","unknownAlienEncryption"],"writerFeatures":[]}}""",
        )
        val ex = assertThrows(UnsupportedDeltaProtocolException::class.java) {
            inspector.inspect(storage)
        }
        assertTrue("unknownAlienEncryption" in ex.unsupportedFeatures)
    }

    @Test
    fun `decodes ZSTD checkpoints, compacted json, dataChange false removes, missing numRecords, URL plus, and stale _last_checkpoint`(@TempDir tmp: Path) {
        val logDir = tmp.resolve("_delta_log")
        Files.createDirectories(logDir)

        val schemaStr = """{"type":"struct","fields":[{"name":"id","type":"long","nullable":false,"metadata":{}}]}"""

        // Use .compacted.json covering versions 0..2 directly (with 00..02 raw JSONs pruned),
        // plus URL-encoded '+' and '%20', absolute shallow-clone path, missing numRecords, dataChange=false remove,
        // ZSTD checkpoint at version 3, and stale _last_checkpoint pointing to nonexistent v99!
        Files.writeString(
            logDir.resolve("${verName(0)}.${verName(2)}.compacted.json"),
            """
            {"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
            {"metaData":{"id":"z1","name":"compacted_tbl","schemaString":${mapper.writeValueAsString(schemaStr)},"partitionColumns":[],"configuration":{}}}
            {"add":{"path":"part+2026%20a.parquet","partitionValues":{},"size":1000000,"modificationTime":1000,"dataChange":true,"stats":"{\"minValues\":{\"id\":1}}"}}
            {"add":{"path":"s3://source-clone-bucket/data/cloned.parquet","partitionValues":{},"size":2000000,"modificationTime":1000,"dataChange":true}}
            {"add":{"path":"to_rebalance.parquet","partitionValues":{},"size":500000,"modificationTime":1000,"dataChange":true}}
            """.trimIndent(),
        )
        Files.writeString(
            logDir.resolve("${verName(3)}.json"),
            """
            {"remove":{"path":"to_rebalance.parquet","dataChange":false}}
            {"commitInfo":{"timestamp":4000,"operation":"REORG"}}
            """.trimIndent(),
        )

        // Write a ZSTD-compressed checkpoint at version 3 (also write version 4 commit after it)
        writeParquetCheckpoint(
            tmpDir = tmp,
            outFile = logDir.resolve("${verName(3)}.checkpoint.parquet"),
            compression = "ZSTD",
            rows = listOf(
                mapOf("protocol" to mapOf("minReaderVersion" to 1, "minWriterVersion" to 2)),
                mapOf("metaData" to mapOf("id" to "z1", "name" to "compacted_tbl", "schemaString" to schemaStr, "partitionColumns" to emptyList<String>(), "configuration" to emptyMap<String, String>())),
                mapOf("add" to mapOf("path" to "part+2026%20a.parquet", "partitionValues" to emptyMap<String, String>(), "size" to 1_000_000L, "modificationTime" to 1000L, "dataChange" to true, "stats" to """{"minValues":{"id":1}}""")),
                mapOf("add" to mapOf("path" to "s3://source-clone-bucket/data/cloned.parquet", "partitionValues" to emptyMap<String, String>(), "size" to 2_000_000L, "modificationTime" to 1000L, "dataChange" to true)),
            ),
        )
        // Also test stale _last_checkpoint pointing to v99
        Files.writeString(logDir.resolve("_last_checkpoint"), """{"version":99,"size":10}""")

        val storage = LocalFileStorage(tmp)
        val inspector = DeltaInspector()

        // First test replaying .compacted.json directly at version 2 (before ZSTD v3 checkpoint)
        val compactedOnlyState = inspector.inspect(storage, requestedVersion = 2L)
        assertEquals(3L, compactedOnlyState.files.totalObservedDataFiles)
        assertEquals(3_500_000L, compactedOnlyState.files.totalObservedDataBytes)

        // Now test latest (reads ZSTD v3 checkpoint + ignores stale v99 _last_checkpoint)
        val latestState = inspector.inspect(storage)
        assertEquals(3L, latestState.currentSnapshotId)
        assertEquals(2L, latestState.files.totalObservedDataFiles)
        assertEquals(3_000_000L, latestState.files.totalObservedDataBytes)
        // Missing numRecords yields -1L per-file recordCounts and an INCOMPLETE record total:
        // the partial sum must never be presented as the table's row count.
        assertEquals(0L, latestState.files.totalObservedRecords)
        assertFalse(latestState.files.recordsComplete)
        assertNull(latestState.files.knownRecordsOrNull)
        assertEquals(-1L, latestState.files.recordCounts[0])

        val paths = (0 until latestState.files.storedCount).map { latestState.files.pathAt(it) }.toSet()
        assertTrue("part+2026 a.parquet" in paths, "Expected literal '+' preserved and '%20' decoded, got $paths")
        assertTrue("s3://source-clone-bucket/data/cloned.parquet" in paths)
        assertTrue(latestState.warnings.any { it.contains("exceeds discovered log files", ignoreCase = true) })
    }
}
