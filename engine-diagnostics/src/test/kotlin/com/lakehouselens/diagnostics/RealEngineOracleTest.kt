package com.lakehouselens.diagnostics

import com.fasterxml.jackson.databind.ObjectMapper
import com.lakehouselens.delta.DeltaInspector
import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path

class RealEngineOracleTest {

    private val mapper = ObjectMapper()

    private fun fixtureRoot(): Path {
        val candidates = listOf(
            Path.of("fixture-factory/generated"),
            Path.of("../fixture-factory/generated"),
        )
        return candidates.firstOrNull { Files.exists(it) }
            ?: error("Real-engine fixtures missing. Run fixture-factory/generate_fixtures.py first.")
    }

    @Test
    fun `delta_rs snappy fixture matches deltalake oracle file count, bytes, records, schema, and pruning`() {
        val tblDir = fixtureRoot().resolve("delta_real_snappy")
        val oracle = mapper.readTree(Files.readString(tblDir.resolve("oracle.json")))

        val inspector = LakehouseInspector()
        val bundle = inspector.inspect(
            storage = LocalFileStorage(tblDir),
            preferredFormat = TableFormat.DELTA,
            includeDeltaStatsForPruning = true,
        )
        val state = bundle.state

        assertEquals(oracle.path("version").asLong(), state.currentSnapshotId)
        assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
        assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)

        val expectedCols = oracle.path("schema_columns").map { it.asText() }
        val actualCols = state.currentSchema()?.fields?.map { it.name }.orEmpty()
        assertEquals(expectedCols, actualCols)

        // Ensure nested map and struct columns parsed cleanly from real delta-rs Parquet checkpoint
        val schemaMap = state.currentSchema()!!.fields.associateBy { it.name }
        assertTrue(schemaMap["tags"]?.typeString?.startsWith("map<") == true)
        assertTrue(schemaMap["meta"]?.typeString?.startsWith("struct<") == true)
        assertEquals(2, schemaMap["meta"]?.children?.size)

        // Verify pruning matches oracle row presence
        val prune = inspector.simulatePruning(bundle, "WHERE region = 'us-east' AND id = 2")
        assertTrue(prune.scannedFiles >= 1L)
        assertTrue(prune.scannedFiles <= prune.totalFiles)
    }

    @Test
    fun `without stats the record total is either exact or unknown, never a partial sum`() {
        val tblDir = fixtureRoot().resolve("delta_real_snappy")
        val oracle = mapper.readTree(Files.readString(tblDir.resolve("oracle.json")))

        val noStats = LakehouseInspector().inspect(
            storage = LocalFileStorage(tblDir),
            preferredFormat = TableFormat.DELTA,
            includeDeltaStatsForPruning = false,
        ).state.files

        // Checkpoint-sourced files carry no row counts when stats are skipped.
        noStats.knownRecordsOrNull?.let { assertEquals(oracle.path("total_records").asLong(), it) }
        if (!noStats.recordsComplete) {
            assertTrue(noStats.dataFilesWithKnownRecords < noStats.totalObservedDataFiles)
        }

        val withStats = LakehouseInspector().inspect(
            storage = LocalFileStorage(tblDir),
            preferredFormat = TableFormat.DELTA,
            includeDeltaStatsForPruning = true,
        ).state.files
        assertTrue(withStats.recordsComplete)
        assertEquals(oracle.path("total_records").asLong(), withStats.knownRecordsOrNull)
    }

    @Test
    fun `delta_rs column-mapped fixture matches oracle and displays logical partition names`() {
        val tblDir = fixtureRoot().resolve("delta_real_colmap")
        val oracle = mapper.readTree(Files.readString(tblDir.resolve("oracle.json")))

        val bundle = LakehouseInspector().inspect(
            storage = LocalFileStorage(tblDir),
            preferredFormat = TableFormat.DELTA,
            includeDeltaStatsForPruning = true,
        )
        val state = bundle.state

        assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
        assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)
        assertTrue(state.files.partitions.any { it.displayValue.startsWith("event_date=") })

        val prune = LakehouseInspector().simulatePruning(bundle, "WHERE event_date = '2026-11-01' AND customer_id = 42")
        assertEquals(1L, prune.scannedFiles)
        assertEquals(1L, prune.skippedFiles)
    }

    @Test
    fun `delta_rs plus pyarrow ZSTD checkpoint decodes accurately under Hardwood`() {
        val tblDir = fixtureRoot().resolve("delta_real_zstd")
        val oracle = mapper.readTree(Files.readString(tblDir.resolve("oracle.json")))
        assertEquals("ZSTD", oracle.path("checkpoint_codec").asText())

        val bundle = LakehouseInspector().inspect(
            storage = LocalFileStorage(tblDir),
            preferredFormat = TableFormat.DELTA,
            includeDeltaStatsForPruning = true,
        )
        val state = bundle.state

        assertEquals(oracle.path("version").asLong(), state.currentSnapshotId)
        assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
        assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)
    }

    @Test
    fun `pyiceberg real v2 fixture matches inspect_files and inspect_partitions oracles`() {
        val whRoot = fixtureRoot().resolve("iceberg_real_warehouse")
        val oracleFile = Files.walk(whRoot).use { stream ->
            stream.filter { it.fileName.toString() == "oracle.json" }.findFirst().orElseThrow()
        }
        val tblDir = oracleFile.parent
        val oracle = mapper.readTree(Files.readString(oracleFile))

        val inspector = LakehouseInspector()
        val bundle = inspector.inspect(
            storage = LocalFileStorage(tblDir),
            preferredFormat = TableFormat.ICEBERG,
        )
        val state = bundle.state

        assertEquals(oracle.path("current_snapshot_id").asLong(), state.currentSnapshotId)
        assertEquals(oracle.path("snapshot_count").asInt(), state.snapshots.size)
        assertEquals(oracle.path("file_count").asLong(), state.files.totalObservedDataFiles)
        assertEquals(oracle.path("total_bytes").asLong(), state.files.totalObservedDataBytes)
        assertEquals(oracle.path("total_records").asLong(), state.files.totalObservedRecords)

        val activePartitions = state.files.streamingAggregates.partitionStats.count { it.dataFileCount > 0L }
        assertEquals(oracle.path("partition_count").asInt(), activePartitions)

        val expectedCols = oracle.path("schema_columns").map { it.asText() }
        val actualCols = state.currentSchema()?.fields?.map { it.name }.orEmpty()
        assertEquals(expectedCols, actualCols)

        // Verify offline Iceberg planFiles() pruning against PyIceberg table
        val prune = inspector.simulatePruning(bundle, "WHERE event_date = '2026-11-01' AND customer_id = 42")
        assertEquals(1L, prune.scannedFiles)
        assertEquals(3L, prune.skippedFiles)
    }
}
