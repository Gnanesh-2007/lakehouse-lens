package com.lakehouselens.diagnostics

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.model.SchemaChangeType
import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.DiskMetadataCache
import com.lakehouselens.storage.S3CompatibleStorage
import com.lakehouselens.storage.S3StorageConfig
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/**
 * Inspects an Apache Iceberg v2 table that PyIceberg wrote DIRECTLY into a real S3-compatible
 * object store (see fixture-factory/generate_s3_iceberg.py), and asserts every metric, time-travel
 * snapshot, schema evolution diff, and pruning result against PyIceberg's own oracle.
 *
 * Skipped unless LAKEHOUSE_S3_ENDPOINT / LAKEHOUSE_S3_ACCESS_KEY / LAKEHOUSE_S3_SECRET_KEY are set
 * and fixture-factory/generated/s3_iceberg_oracle.json exists.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RealEngineIcebergS3WriteIT {

    private val endpoint: String? = System.getenv("LAKEHOUSE_S3_ENDPOINT")?.takeIf { it.isNotBlank() }
    private val accessKey: String? = System.getenv("LAKEHOUSE_S3_ACCESS_KEY")?.takeIf { it.isNotBlank() }
    private val secretKey: String? = System.getenv("LAKEHOUSE_S3_SECRET_KEY")?.takeIf { it.isNotBlank() }

    private lateinit var oracle: JsonNode

    @BeforeAll
    fun load() {
        assumeTrue(endpoint != null && accessKey != null && secretKey != null) {
            "Set LAKEHOUSE_S3_ENDPOINT / LAKEHOUSE_S3_ACCESS_KEY / LAKEHOUSE_S3_SECRET_KEY"
        }
        val oracleFile = listOf(
            Path.of("../fixture-factory/generated/s3_iceberg_oracle.json"),
            Path.of("fixture-factory/generated/s3_iceberg_oracle.json"),
        ).firstOrNull { Files.exists(it) }
        assumeTrue(oracleFile != null) { "Run fixture-factory/generate_s3_iceberg.py first" }
        oracle = ObjectMapper().readTree(Files.readString(oracleFile!!))
    }

    private fun storage(cache: DiskMetadataCache? = null) = S3CompatibleStorage(
        S3StorageConfig.forMinIO(
            endpoint = endpoint!!,
            bucket = oracle.path("bucket").asText(),
            prefix = oracle.path("table_prefix").asText(),
            accessKeyId = accessKey!!,
            secretAccessKey = secretKey!!,
        ),
        diskCache = cache,
    )

    @Test
    fun `latest snapshot matches the pyiceberg oracle`(@TempDir cacheDir: Path) {
        val bundle = storage(DiskMetadataCache(cacheDir)).use { s ->
            LakehouseInspector().inspect(s, TableFormat.ICEBERG)
        }
        val state = bundle.state

        assertEquals(TableFormat.ICEBERG, state.format)
        assertEquals(oracle.path("current_snapshot_id").asLong(), state.currentSnapshotId)
        assertEquals(oracle.path("snapshot_count").asInt(), state.snapshots.size)
        assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
        assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)
        assertEquals(oracle.path("total_records").asLong(), oracle.path("row_count_by_scan").asLong())

        val actualPerPartition = state.files.streamingAggregates.partitionStats
            .filter { it.dataFileCount > 0L }
            .associate { it.partition.displayValue.substringAfter("region=") to it.dataFileCount }
        val expectedPerPartition = oracle.path("files_per_partition").properties().asSequence()
            .associate { it.key to it.value.asLong() }
        assertEquals(expectedPerPartition, actualPerPartition)

        val actualColumns = state.currentSchema()?.fields?.map { it.name }.orEmpty()
        assertTrue("total_amount" in actualColumns, "Expected renamed column total_amount in $actualColumns")
        assertTrue("promo_code" in actualColumns, "Expected added column promo_code in $actualColumns")

        println(
            "S3_ICEBERG_LATEST: snapshot=${state.currentSnapshotId}, files=${state.files.totalObservedDataFiles}, " +
                "bytes=${state.files.totalObservedDataBytes}, records=${state.files.totalObservedRecords}, " +
                "snapshots=${state.snapshots.size}, health=${bundle.healthReport.healthScore}",
        )
    }

    @Test
    fun `time travel and schema evolution diff match the pyiceberg oracle`() {
        val snapshots = oracle.path("snapshots")
        assertTrue(snapshots.size() >= 3, "oracle must cover at least 3 snapshots")

        val inspector = LakehouseInspector()
        for ((snapKey, expected) in snapshots.properties().asSequence().map { it.key to it.value }) {
            val sid = snapKey.toLong()
            val bundle = storage().use { s ->
                inspector.inspect(s, TableFormat.ICEBERG, targetSnapshotOrVersion = sid)
            }
            val label = "snapshot=$sid"
            assertEquals(sid, bundle.state.currentSnapshotId, label)
            assertEquals(expected.path("file_count").asLong(), bundle.state.files.totalObservedDataFiles, label)
            assertEquals(expected.path("total_bytes").asLong(), bundle.state.files.totalObservedDataBytes, label)
            assertEquals(expected.path("total_records").asLong(), bundle.state.files.totalObservedRecords, label)
        }

        val preEvoId = oracle.path("pre_evolution_snapshot_id").asLong()
        val latestId = oracle.path("current_snapshot_id").asLong()
        val preEvo = storage().use { inspector.inspect(it, TableFormat.ICEBERG, targetSnapshotOrVersion = preEvoId) }
        val latest = storage().use { inspector.inspect(it, TableFormat.ICEBERG, targetSnapshotOrVersion = latestId) }

        val diff = SnapshotDiffEngine.diff(preEvo.state, latest.state, summaryOnly = false)
        assertTrue(
            diff.schemaDiffs.any {
                it.changeType == SchemaChangeType.RENAMED &&
                    it.before == "amount" &&
                    it.after == "total_amount"
            },
            "Expected field-ID rename amount -> total_amount in ${diff.schemaDiffs}",
        )
        assertTrue(
            diff.schemaDiffs.any {
                it.changeType == SchemaChangeType.ADDED &&
                    it.fieldPath == "promo_code"
            },
            "Expected added column promo_code in ${diff.schemaDiffs}",
        )
    }

    @Test
    fun `offline pruning on S3 Iceberg table scans only matching region partition`() {
        val inspector = LakehouseInspector()
        val bundle = storage().use { inspector.inspect(it, TableFormat.ICEBERG) }
        val expectedUsEastFiles = oracle.path("us_east_file_count").asLong()
        val totalFiles = oracle.path("file_count").asLong()

        val prune = inspector.simulatePruning(bundle, "WHERE region = 'us-east'")
        assertEquals(totalFiles, prune.totalFiles)
        assertEquals(expectedUsEastFiles, prune.scannedFiles)
        assertEquals(totalFiles - expectedUsEastFiles, prune.skippedFiles)
    }

    @Test
    fun `second Iceberg S3 inspection hits disk metadata cache`(@TempDir cacheDir: Path) {
        val cache = DiskMetadataCache(cacheDir)
        storage(cache).use { LakehouseInspector().inspect(it, TableFormat.ICEBERG) }
        val hitsAfterFirst = cache.stats().hits
        storage(cache).use { LakehouseInspector().inspect(it, TableFormat.ICEBERG) }
        assertTrue(cache.stats().hits > hitsAfterFirst, "expected cache hits on second Iceberg S3 inspection")
    }
}
