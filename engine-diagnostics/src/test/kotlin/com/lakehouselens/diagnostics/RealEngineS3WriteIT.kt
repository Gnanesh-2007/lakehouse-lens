package com.lakehouselens.diagnostics

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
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
 * Inspects a Delta table that delta-rs wrote DIRECTLY into a real S3-compatible object store
 * (see fixture-factory/generate_s3_delta.py), and compares every number with delta-rs' own oracle.
 *
 * Skipped unless LAKEHOUSE_S3_ENDPOINT / LAKEHOUSE_S3_ACCESS_KEY / LAKEHOUSE_S3_SECRET_KEY are set
 * and fixture-factory/generated/s3_delta_oracle.json exists.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RealEngineS3WriteIT {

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
            Path.of("../fixture-factory/generated/s3_delta_oracle.json"),
            Path.of("fixture-factory/generated/s3_delta_oracle.json"),
        ).firstOrNull { Files.exists(it) }
        assumeTrue(oracleFile != null) { "Run fixture-factory/generate_s3_delta.py first" }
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
    fun `latest version matches the delta-rs oracle`(@TempDir cacheDir: Path) {
        // Record counts live in add.stats, which checkpoint reads skip unless stats are requested.
        // Without stats the record total is reported as unknown (knownRecordsOrNull == null), not a
        // partial sum, so this test requests stats to check the exact numbers.
        val bundle = storage(DiskMetadataCache(cacheDir)).use { s ->
            LakehouseInspector().inspect(s, TableFormat.DELTA, includeDeltaStatsForPruning = true)
        }
        val state = bundle.state

        assertEquals(TableFormat.DELTA, state.format)
        assertEquals(oracle.path("version").asLong(), state.currentSnapshotId)
        assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
        assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)
        assertEquals(oracle.path("total_records").asLong(), oracle.path("row_count_by_scan").asLong())

        // Per-partition file counts (3 regions x 11 files in the oracle).
        val actualPerPartition = state.files.streamingAggregates.partitionStats
            .filter { it.dataFileCount > 0L }
            .associate { it.partition.displayValue.substringAfter("region=") to it.dataFileCount }
        val expectedPerPartition = oracle.path("files_per_partition").fields().asSequence()
            .associate { it.key to it.value.asLong() }
        assertEquals(expectedPerPartition, actualPerPartition)

        // The largest object forces real ranged reads / readahead against the store.
        assertTrue(oracle.path("largest_file_bytes").asLong() > 8_000_000L)

        val replayedCommits = state.snapshots.size
        assertTrue(replayedCommits > 0, "expected a commit timeline")
        println(
            "S3_DELTA_LATEST: version=${state.currentSnapshotId}, files=${state.files.totalObservedDataFiles}, " +
                "bytes=${state.files.totalObservedDataBytes}, records=${state.files.totalObservedRecords}, " +
                "snapshotsShown=$replayedCommits/${oracle.path("history_length").asInt()}, " +
                "health=${bundle.healthReport.healthScore}",
        )
    }

    @Test
    fun `time travel across checkpoint, compaction and delete matches the oracle`() {
        val versions = oracle.path("versions")
        assertTrue(versions.size() >= 4, "oracle must cover several versions")
        for ((versionKey, expected) in versions.fields().asSequence().map { it.key to it.value }) {
            val v = versionKey.toLong()
            val bundle = storage().use { s ->
                LakehouseInspector().inspect(
                    s,
                    TableFormat.DELTA,
                    targetSnapshotOrVersion = v,
                    includeDeltaStatsForPruning = true,
                )
            }
            val label = "version=$v"
            assertEquals(v, bundle.state.currentSnapshotId, label)
            assertEquals(expected.path("file_count").asLong(), bundle.state.files.totalObservedDataFiles, label)
            assertEquals(expected.path("total_bytes").asLong(), bundle.state.files.totalObservedDataBytes, label)
            assertEquals(expected.path("total_records").asLong(), bundle.state.files.totalObservedRecords, label)
        }
    }

    @Test
    fun `files and bytes stay exact even when checkpoint stats are skipped`() {
        val bundle = storage().use { s -> LakehouseInspector().inspect(s, TableFormat.DELTA) }
        assertEquals(oracle.path("version").asLong(), bundle.state.currentSnapshotId)
        assertEquals(oracle.path("file_count").asLong(), bundle.state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), bundle.state.files.totalObservedDataBytes)
        // Never a partial sum: the total is either exact or reported as unknown.
        bundle.state.files.knownRecordsOrNull?.let { assertEquals(oracle.path("total_records").asLong(), it) }
    }

    @Test
    fun `second inspection is served from the immutable metadata cache`(@TempDir cacheDir: Path) {
        val cache = DiskMetadataCache(cacheDir)
        storage(cache).use { LakehouseInspector().inspect(it, TableFormat.DELTA) }
        val hits = cache.stats().hits
        storage(cache).use { LakehouseInspector().inspect(it, TableFormat.DELTA) }
        assertTrue(cache.stats().hits > hits, "expected cache hits for commits/checkpoints on the rerun")
    }
}
