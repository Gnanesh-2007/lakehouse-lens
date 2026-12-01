package com.lakehouselens.diagnostics

import com.lakehouselens.model.DeleteOverheadSummary
import com.lakehouselens.model.FileColumnarStoreBuilder
import com.lakehouselens.model.FindingSeverity
import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.model.TableSnapshotState
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path

class HealthScoreCalibrationTest {

    private fun fixtureRoot(): Path {
        val candidates = listOf(
            Path.of("fixture-factory/generated"),
            Path.of("../fixture-factory/generated"),
        )
        return candidates.firstOrNull { Files.exists(it) }
            ?: error("Real-engine fixtures missing.")
    }

    private fun buildState(
        files: com.lakehouselens.model.FileColumnarStore,
        healthMode: TableHealthMode = TableHealthMode.PARTITIONED,
        snapshotCount: Int = 5,
        deleteSummary: DeleteOverheadSummary = DeleteOverheadSummary(0, 0, 0, 0, 0, false, ""),
    ): TableSnapshotState {
        val snapshots = (0L until snapshotCount.toLong()).map { idx ->
            SnapshotNode(
                id = idx,
                parentId = (idx - 1L).takeIf { it >= 0L },
                timestampMs = 1_700_000_000_000L + idx * 60_000L,
                operation = "WRITE",
                schemaId = 0,
            )
        }
        return TableSnapshotState(
            tableId = "calibration_table",
            format = TableFormat.DELTA,
            rootLocation = "file:///calibration",
            resolvedMetadataPath = "_delta_log/00000000000000000000.json",
            resolutionMethod = ResolutionMethod.DELTA_LOG_REPLAY,
            healthMode = healthMode,
            currentSnapshotId = (snapshotCount - 1).toLong(),
            snapshots = snapshots,
            refs = emptyList(),
            schemas = emptyList(),
            files = files,
            deleteSummary = deleteSummary,
        )
    }

    @Test
    fun `health calibration corpus separates dev tables, healthy layouts, moderate fragmentation, and critical storms`() {
        val rows = ArrayList<String>()

        // 1. Tiny 4-file / 8 KB dev table
        val devBuilder = FileColumnarStoreBuilder()
        repeat(4) { i ->
            devBuilder.append("part-$i.parquet", 2_048L, 100L, 0, "p=$i")
        }
        val devReport = TableHealthAnalyzer.analyze(buildState(devBuilder.build()))
        assertEquals(100, devReport.healthScore)
        assertTrue(devReport.isBelowMinimumScale)
        assertTrue(devReport.findings.none { it.severity == FindingSeverity.WARNING || it.severity == FindingSeverity.CRITICAL })
        assertEquals(0.0, devReport.costEstimate.monthlyExtraS3GetUsd)
        rows += "1_dev_4_files=${devReport.healthScore}"

        // 2. All 4 real-engine fixtures
        val inspector = LakehouseInspector()
        val realRoot = fixtureRoot()
        for (dir in listOf(
            realRoot.resolve("delta_real_snappy"),
            realRoot.resolve("delta_real_colmap"),
            realRoot.resolve("delta_real_zstd"),
            realRoot.resolve("iceberg_real_warehouse/analytics/orders"),
        )) {
            val report = inspector.inspect(LocalFileStorage(dir)).healthReport
            assertTrue(report.healthScore >= 95, "Expected >=95 for tiny real fixture ${dir.fileName}, got ${report.healthScore}")
            assertTrue(report.isBelowMinimumScale, "Expected isBelowMinimumScale=true for ${dir.fileName}")
            rows += "2_real_${dir.fileName}=${report.healthScore}"
        }

        // 3. Healthy daily partitioned table: 30 partitions x 1 file of 10 MB (not compactable across partitions)
        val dailyBuilder = FileColumnarStoreBuilder()
        repeat(30) { d ->
            dailyBuilder.append("day=2026-11-${d + 1}/part-0.parquet", 10L * 1024L * 1024L, 50_000L, 0, "day=2026-11-${d + 1}")
        }
        val dailyReport = TableHealthAnalyzer.analyze(buildState(dailyBuilder.build(), healthMode = TableHealthMode.PARTITIONED))
        assertEquals(100, dailyReport.healthScore)
        assertFalse(dailyReport.isBelowMinimumScale)
        assertTrue(dailyReport.findings.none { it.severity == FindingSeverity.WARNING || it.severity == FindingSeverity.CRITICAL })
        rows += "3_healthy_daily_30p=${dailyReport.healthScore}"

        // 4. Healthy large production table: 50 files x 128 MB
        val prodBuilder = FileColumnarStoreBuilder()
        repeat(50) { i ->
            prodBuilder.append("part=p${i % 5}/f-$i.parquet", 128L * 1024L * 1024L, 1_000_000L, 0, "part=p${i % 5}")
        }
        val prodReport = TableHealthAnalyzer.analyze(buildState(prodBuilder.build()))
        assertEquals(100, prodReport.healthScore)
        assertTrue(prodReport.findings.none { it.severity == FindingSeverity.WARNING || it.severity == FindingSeverity.CRITICAL })
        rows += "4_healthy_prod_50=${prodReport.healthScore}"

        // 5. Moderate fragmentation: 80 files across 4 partitions (40 x 5 MB + 40 x 128 MB)
        val modBuilder = FileColumnarStoreBuilder()
        repeat(40) { i ->
            modBuilder.append("p=${i % 4}/small-$i.parquet", 5L * 1024L * 1024L, 25_000L, 0, "p=${i % 4}")
            modBuilder.append("p=${i % 4}/good-$i.parquet", 128L * 1024L * 1024L, 500_000L, 0, "p=${i % 4}")
        }
        val modReport = TableHealthAnalyzer.analyze(buildState(modBuilder.build()))
        assertTrue(modReport.healthScore in 70..89, "Expected 70..89 for moderate fragmentation, got ${modReport.healthScore}")
        assertEquals("MODERATE_SMALL_FILES", modReport.topFinding?.code)
        assertEquals(FindingSeverity.WARNING, modReport.topFinding?.severity)
        rows += "5_moderate_80=${modReport.healthScore}"

        // 6. Severe micro-batch small-file storm: 350 x 250 KB files across 5 partitions
        val stormBuilder = FileColumnarStoreBuilder()
        repeat(350) { i ->
            stormBuilder.append("p=${i % 5}/tiny-$i.parquet", 250L * 1024L, 500L, 0, "p=${i % 5}")
        }
        val stormReport = TableHealthAnalyzer.analyze(buildState(stormBuilder.build()))
        assertTrue(stormReport.healthScore in 45..60, "Expected 45..60 for small-file storm, got ${stormReport.healthScore}")
        assertEquals("SMALL_FILE_BLOAT", stormReport.topFinding?.code)
        assertEquals(FindingSeverity.CRITICAL, stormReport.topFinding?.severity)
        rows += "6_storm_350=${stormReport.healthScore}"

        // 7. Delete-heavy healthy-sized table: 100 x 128 MB + 15 equality deletes + 30% deleted rows
        val eqBuilder = FileColumnarStoreBuilder()
        repeat(100) { i ->
            eqBuilder.append("p=${i % 4}/f-$i.parquet", 128L * 1024L * 1024L, 1_000L, 0, "p=${i % 4}")
        }
        val eqReport = TableHealthAnalyzer.analyze(
            buildState(
                eqBuilder.build(),
                deleteSummary = DeleteOverheadSummary(
                    positionDeleteFiles = 0L,
                    equalityDeleteFiles = 15L,
                    deletionVectorCount = 0L,
                    exactDeletedRows = 30_000L,
                    estimatedAffectedDataFiles = 100L,
                    isEstimate = false,
                    note = "15 equality deletes",
                ),
            ),
        )
        assertTrue(eqReport.healthScore in 65..82, "Expected 65..82 for delete-heavy healthy table, got ${eqReport.healthScore}")
        assertEquals("EQUALITY_DELETE_STORM", eqReport.topFinding?.code)
        assertEquals(FindingSeverity.CRITICAL, eqReport.topFinding?.severity)
        rows += "7_eq_deletes=${eqReport.healthScore}"

        // 8. Critically sick combined table: 400 tiny files + 15 eq-deletes + 10x skew + 250 snapshots
        val sickBuilder = FileColumnarStoreBuilder()
        repeat(364) { i ->
            sickBuilder.append("p=hot/tiny-$i.parquet", 150L * 1024L, 200L, 0, "p=hot")
        }
        for (p in 1..10) {
            val count = if (p <= 6) 4 else 3
            repeat(count) { j ->
                sickBuilder.append("p=cold$p/tiny-$j.parquet", 150L * 1024L, 200L, 0, "p=cold$p")
            }
        }
        val sickReport = TableHealthAnalyzer.analyze(
            buildState(
                sickBuilder.build(),
                snapshotCount = 250,
                deleteSummary = DeleteOverheadSummary(
                    positionDeleteFiles = 0L,
                    equalityDeleteFiles = 15L,
                    deletionVectorCount = 0L,
                    exactDeletedRows = 25_000L,
                    estimatedAffectedDataFiles = 400L,
                    isEstimate = false,
                    note = "15 equality deletes + 25k dead rows",
                ),
            ),
        )
        assertTrue(sickReport.healthScore <= 25, "Expected <=25 for critically sick combined table, got ${sickReport.healthScore}")
        assertTrue(sickReport.findings.count { it.severity == FindingSeverity.CRITICAL } >= 2)
        assertTrue(sickReport.findings.any { it.code == "PARTITION_SKEW" })
        assertTrue(sickReport.findings.any { it.code == "SNAPSHOT_BLOAT" })
        rows += "8_critically_sick=${sickReport.healthScore}"

        println("HEALTH_CALIBRATION_CORPUS: ${rows.joinToString(", ")}")
    }

    @Test
    fun `snapshot bloat penalty and finding threshold align at SNAPSHOT_BLOAT_THRESHOLD and cost model documents lower-bound GETs`() {
        val prodBuilder = FileColumnarStoreBuilder()
        repeat(50) { i ->
            prodBuilder.append("part=p${i % 5}/f-$i.parquet", 128L * 1024L * 1024L, 1_000_000L, 0, "part=p${i % 5}")
        }
        val prodFiles = prodBuilder.build()

        // 75 snapshots (<= 100) must neither dock score nor emit SNAPSHOT_BLOAT
        val midReport = TableHealthAnalyzer.analyze(buildState(prodFiles, snapshotCount = 75))
        assertEquals(100, midReport.healthScore)
        assertFalse(midReport.findings.any { it.code == "SNAPSHOT_BLOAT" })

        // 150 snapshots (> 100) must both dock score and emit SNAPSHOT_BLOAT
        val bloatedReport = TableHealthAnalyzer.analyze(buildState(prodFiles, snapshotCount = 150))
        assertTrue(bloatedReport.healthScore < 100)
        assertTrue(bloatedReport.findings.any { it.code == "SNAPSHOT_BLOAT" })

        // Cost model assumptions on a fragmented table must state lower-bound "at least 1 GET"
        val fragBuilder = FileColumnarStoreBuilder()
        repeat(60) { i ->
            fragBuilder.append("part=p${i % 3}/small-$i.parquet", 500_000L, 1_000L, 0, "part=p${i % 3}")
        }
        val fragReport = TableHealthAnalyzer.analyze(buildState(fragBuilder.build()))
        assertTrue(
            fragReport.costEstimate.assumptions.any { it.contains("at least 1 GET", ignoreCase = true) },
            "Expected cost assumptions to state 'at least 1 GET': ${fragReport.costEstimate.assumptions}",
        )
    }

    @Test
    fun `many small files holding almost no bytes are a warning, not critical`() {
        // Mirrors the demo table's latest snapshot: 32 tiny files (~11 MB) next to 54 large files (~8.6 GB).
        val builder = FileColumnarStoreBuilder()
        repeat(32) { i ->
            builder.append("event_date=2026-11-12/tiny-$i.parquet", 365L * 1024L, 500L, 0, "event_date=2026-11-12")
        }
        repeat(54) { i ->
            builder.append("event_date=2026-11-${(i % 9) + 1}/big-$i.parquet", 160L * 1024L * 1024L, 1_000_000L, 0, "event_date=2026-11-${(i % 9) + 1}")
        }
        val report = TableHealthAnalyzer.analyze(buildState(builder.build()))

        assertTrue(report.findings.none { it.severity == FindingSeverity.CRITICAL }, "Expected no CRITICAL, got ${report.findings}")
        assertEquals("MODERATE_SMALL_FILES", report.topFinding?.code)
        assertEquals(FindingSeverity.WARNING, report.topFinding?.severity)
        assertTrue(report.topFinding!!.title.contains("low impact"), report.topFinding!!.title)
    }

    @Test
    fun `real-engine healthy daily table and small-file storm table separate cleanly`() {
        val inspector = LakehouseInspector()
        val realRoot = fixtureRoot()

        val healthyDir = realRoot.resolve("delta_real_healthy_daily")
        val sickDir = realRoot.resolve("delta_real_sick_storm")

        val healthy = inspector.inspect(LocalFileStorage(healthyDir))
        assertEquals(24L, healthy.state.files.totalObservedDataFiles)
        assertFalse(healthy.healthReport.isBelowMinimumScale)
        assertEquals(100, healthy.healthReport.healthScore)
        assertTrue(
            healthy.healthReport.findings.none {
                it.severity == FindingSeverity.WARNING || it.severity == FindingSeverity.CRITICAL
            },
        )

        val sick = inspector.inspect(LocalFileStorage(sickDir))
        assertEquals(90L, sick.state.files.totalObservedDataFiles)
        assertFalse(sick.healthReport.isBelowMinimumScale)
        assertTrue(
            sick.healthReport.healthScore <= 65,
            "Expected <=65 for real delta_real_sick_storm, got ${sick.healthReport.healthScore}",
        )
        assertEquals("SMALL_FILE_BLOAT", sick.healthReport.topFinding?.code)
        assertEquals(FindingSeverity.CRITICAL, sick.healthReport.topFinding?.severity)

        println(
            "REAL_CALIBRATION_DELTA: healthyDaily=${healthy.healthReport.healthScore} " +
                "(files=${healthy.state.files.totalObservedDataFiles}), " +
                "sickStorm=${sick.healthReport.healthScore} (files=${sick.state.files.totalObservedDataFiles})",
        )
    }
}
