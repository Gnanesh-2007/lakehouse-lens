package com.lakehouselens.diagnostics

import com.lakehouselens.model.CostEstimateConfig
import com.lakehouselens.model.DeleteOverheadSummary
import com.lakehouselens.model.FileColumnarStoreBuilder
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.model.SchemaField
import com.lakehouselens.model.SchemaVersion
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.model.TableSnapshotState
import com.lakehouselens.model.WhereExpr
import com.lakehouselens.model.WherePredicateParser
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class DiagnosticsAndScaleTest {

    @Test
    fun `where predicate parser parses compound SQL predicates and extracts columns`() {
        val expr = WherePredicateParser.parse(
            "WHERE event_date = '2026-11-01' AND (customer_id = 42 OR region IN ('us', 'eu')) AND deleted_at IS NULL",
        )
        assertTrue(expr is WhereExpr.And)
        val cols = WherePredicateParser.extractColumns(expr)
        assertEquals(setOf("event_date", "customer_id", "region", "deleted_at"), cols)
    }

    @Test
    fun `maintenance sql generator never emits RETAIN 0 HOURS and always includes dry run and safety warnings`() {
        val builder = FileColumnarStoreBuilder()
        repeat(60) { idx ->
            builder.append(
                path = "data/event_date=2026-11-01/part-$idx.parquet",
                sizeBytes = 250_000L,
                recordCount = 500L,
                specId = 0,
                partitionDisplay = "event_date=2026-11-01",
            )
        }
        val state = TableSnapshotState(
            tableId = "analytics.orders",
            format = TableFormat.DELTA,
            rootLocation = "s3://bucket/orders",
            resolvedMetadataPath = "_delta_log/00000000000000000010.json",
            resolutionMethod = ResolutionMethod.DELTA_LOG_REPLAY,
            healthMode = TableHealthMode.PARTITIONED,
            currentSnapshotId = 10L,
            snapshots = (0L..10L).map {
                SnapshotNode(id = it, parentId = (it - 1).takeIf { p -> p >= 0 }, timestampMs = 1_700_000_000_000L + it * 1000, operation = "WRITE", schemaId = 0)
            },
            refs = emptyList(),
            schemas = listOf(SchemaVersion(0, listOf(SchemaField(1, "id", "id", "long", false)))),
            files = builder.build(),
            deleteSummary = DeleteOverheadSummary(0, 0, 2, 120, 2, false, "2 deletion vectors"),
        )
        val health = TableHealthAnalyzer.analyze(state, CostEstimateConfig())
        assertTrue(health.healthScore < 75, "Expected degraded health score for tiny files, got ${health.healthScore}")
        assertTrue(health.costEstimate.monthlyExtraS3GetUsd > 0.0)

        for (engine in SqlEngineTarget.entries) {
            val plans = MaintenanceSqlGenerator.generate(state, health, "analytics.orders", engine)
            assertTrue(plans.isNotEmpty(), "Expected maintenance plans for $engine")
            for (plan in plans) {
                assertFalse(plan.sql.contains("RETAIN 0 HOURS", ignoreCase = true))
                assertTrue(plan.warnings.isNotEmpty(), "Expected safety warnings on plan ${plan.title}")
            }
            if (engine == SqlEngineTarget.SPARK_SQL) {
                assertTrue(plans.any { it.isDryRun && it.sql.contains("DRY RUN") })
                assertTrue(plans.any { it.sql.contains("RETAIN 168 HOURS") })
            }
        }
    }

    private fun deltaStateFor(
        files: com.lakehouselens.model.FileColumnarStore,
        deletionVectors: Long,
        healthMode: TableHealthMode = TableHealthMode.PARTITIONED,
    ) = TableSnapshotState(
        tableId = "analytics.orders",
        format = TableFormat.DELTA,
        rootLocation = "s3://bucket/orders",
        resolvedMetadataPath = "_delta_log/00000000000000000010.json",
        resolutionMethod = ResolutionMethod.DELTA_LOG_REPLAY,
        healthMode = healthMode,
        currentSnapshotId = 10L,
        snapshots = (0L..10L).map {
            SnapshotNode(id = it, parentId = (it - 1).takeIf { p -> p >= 0 }, timestampMs = 1_700_000_000_000L + it * 1000, operation = "WRITE", schemaId = 0)
        },
        refs = emptyList(),
        schemas = listOf(SchemaVersion(0, listOf(SchemaField(1, "id", "id", "long", false)))),
        files = files,
        deleteSummary = DeleteOverheadSummary(0, 0, deletionVectors, 120, deletionVectors, false, "$deletionVectors deletion vectors"),
    )

    @Test
    fun `z-ordered table with more partitions than the display list still gets a partition scoped OPTIMIZE`() {
        val b = FileColumnarStoreBuilder()
        // 12 partitions (more than the top-10 list): healthy 200 MB files everywhere except 11-12.
        for (d in 1..11) {
            val part = "event_date=2026-11-${d.toString().padStart(2, '0')}"
            repeat(3) { i -> b.append("$part/big-$i.parquet", 200L * 1024L * 1024L, 1_000_000L, 0, part) }
        }
        repeat(32) { i -> b.append("event_date=2026-11-12/s-$i.parquet", 350_000L, 500L, 0, "event_date=2026-11-12") }
        val state = deltaStateFor(b.build(), deletionVectors = 0, healthMode = TableHealthMode.Z_ORDERED)
        val health = TableHealthAnalyzer.analyze(state)

        assertEquals(12, health.partitionCount)
        assertEquals(TableHealthAnalyzer.DEFAULT_TOP_SKEW_LIMIT, health.partitionSkewTopN.size)
        assertTrue(health.findings.none { it.code == "PARTITION_SKEW" }, "Skew is not judged for Z-ordered layouts")

        // Only one of the 12 partitions holds small files, so the command is scoped to it even though
        // the displayed top-10 list does not cover every partition.
        val optimize = MaintenanceSqlGenerator.generate(state, health, "analytics.orders", SqlEngineTarget.SPARK_SQL)
            .single { it.sql.startsWith("OPTIMIZE") }
        assertEquals("OPTIMIZE analytics.orders WHERE event_date = '2026-11-12';", optimize.sql)
    }

    @Test
    fun `z-ordered table with all partitions listed gets a partition scoped OPTIMIZE`() {
        val b = FileColumnarStoreBuilder()
        for (d in 1..5) {
            val part = "event_date=2026-11-0$d"
            repeat(3) { i -> b.append("$part/big-$i.parquet", 200L * 1024L * 1024L, 1_000_000L, 0, part) }
        }
        repeat(32) { i -> b.append("event_date=2026-11-06/s-$i.parquet", 350_000L, 500L, 0, "event_date=2026-11-06") }
        val state = deltaStateFor(b.build(), deletionVectors = 0, healthMode = TableHealthMode.Z_ORDERED)
        val health = TableHealthAnalyzer.analyze(state)
        assertEquals(6, health.partitionCount)

        val optimize = MaintenanceSqlGenerator.generate(state, health, "analytics.orders", SqlEngineTarget.SPARK_SQL)
            .single { it.sql.startsWith("OPTIMIZE") }
        assertEquals("OPTIMIZE analytics.orders WHERE event_date = '2026-11-06';", optimize.sql)
        assertTrue(optimize.warnings.any { it.contains("32 small files") && it.contains("in 1 partition(s)") }, optimize.warnings.toString())
    }

    @Test
    fun `delta maintenance sql targets every affected partition and its notes match the scope`() {
        val b = FileColumnarStoreBuilder()
        // 11-01: 10 small files, 2 of them carry a deletion vector
        repeat(10) { i ->
            b.append("event_date=2026-11-01/s-$i.parquet", 250_000L, 500L, 0, "event_date=2026-11-01", deleteOverlayCount = if (i < 2) 1 else 0, hasDeletionVector = i < 2)
        }
        // 11-02: 8 small files
        repeat(8) { i -> b.append("event_date=2026-11-02/s-$i.parquet", 250_000L, 500L, 0, "event_date=2026-11-02") }
        // 11-03..11-05: healthy 200 MB files; 11-05 has one deletion vector
        for (d in 3..5) {
            repeat(3) { i ->
                b.append(
                    "event_date=2026-11-0$d/big-$i.parquet", 200L * 1024L * 1024L, 1_000_000L, 0, "event_date=2026-11-0$d",
                    deleteOverlayCount = if (d == 5 && i == 0) 1 else 0, hasDeletionVector = d == 5 && i == 0,
                )
            }
        }
        val state = deltaStateFor(b.build(), deletionVectors = 3)
        val health = TableHealthAnalyzer.analyze(state)
        val plans = MaintenanceSqlGenerator.generate(state, health, "analytics.orders", SqlEngineTarget.SPARK_SQL)

        val optimize = plans.single { it.sql.startsWith("OPTIMIZE") }
        assertTrue(optimize.sql.contains("event_date = '2026-11-01'") && optimize.sql.contains("event_date = '2026-11-02'"), optimize.sql)
        assertFalse(optimize.sql.contains("2026-11-05"), optimize.sql)
        assertFalse(optimize.title.contains("Deletion Vector", ignoreCase = true), optimize.title)
        assertTrue(optimize.warnings.any { it.contains("18 small files") && it.contains("in 2 partition(s)") }, optimize.warnings.toString())

        val reorg = plans.single { it.sql.startsWith("REORG TABLE") }
        assertTrue(reorg.sql.endsWith("APPLY (PURGE);"), reorg.sql)
        assertTrue(reorg.sql.contains("2026-11-01") && reorg.sql.contains("2026-11-05"), reorg.sql)
        assertFalse(reorg.sql.contains("2026-11-02"), reorg.sql)
        assertTrue(reorg.warnings.any { it.contains("3 deletion vector(s)") && it.contains("in 2 partition(s)") }, reorg.warnings.toString())
    }

    @Test
    fun `delta maintenance sql falls back to the whole table when partitions are truncated`() {
        val b = FileColumnarStoreBuilder()
        // 12 partitions all holding small files: more than the 5 a WHERE clause will list, so the whole table is targeted.
        for (d in 1..12) {
            val part = "event_date=2026-10-${d.toString().padStart(2, '0')}"
            repeat(4) { i -> b.append("$part/s-$i.parquet", 250_000L, 500L, 0, part) }
        }
        val state = deltaStateFor(b.build(), deletionVectors = 0)
        val health = TableHealthAnalyzer.analyze(state)
        val optimize = MaintenanceSqlGenerator.generate(state, health, "analytics.orders", SqlEngineTarget.SPARK_SQL)
            .single { it.sql.startsWith("OPTIMIZE") }

        assertEquals("OPTIMIZE analytics.orders;", optimize.sql)
        assertTrue(optimize.warnings.any { it.contains("48 small files") && it.contains("across the whole table") }, optimize.warnings.toString())
    }

    @Test
    fun `snapshot diff engine detects schema renames by field id and exact file deltas`() {
        val fromBuilder = FileColumnarStoreBuilder()
        fromBuilder.append("data/a.parquet", 10_000_000L, 1000L, 0, "p=1")
        fromBuilder.append("data/b.parquet", 20_000_000L, 2000L, 0, "p=1")

        val toBuilder = FileColumnarStoreBuilder()
        toBuilder.append("data/b.parquet", 20_000_000L, 2000L, 0, "p=1")
        toBuilder.append("data/c.parquet", 50_000_000L, 5000L, 0, "p=2")

        val s1 = SchemaVersion(
            0,
            listOf(
                SchemaField(1, "cust_id", "col-1", "int", false),
                SchemaField(2, "legacy_col", "col-2", "string", true),
            ),
        )
        val s2 = SchemaVersion(
            1,
            listOf(
                SchemaField(1, "customer_id", "col-1", "long", false),
                SchemaField(3, "country", "col-3", "string", true),
            ),
        )

        val state1 = TableSnapshotState(
            "t", TableFormat.ICEBERG, "file:///t", "m1", ResolutionMethod.EXPLICIT_METADATA,
            TableHealthMode.PARTITIONED, 1L,
            listOf(SnapshotNode(1L, null, 1000L, "append", 0)),
            emptyList(), listOf(s1), fromBuilder.build(),
            DeleteOverheadSummary(0, 0, 0, 0, 0, false, ""),
        )
        val state2 = TableSnapshotState(
            "t", TableFormat.ICEBERG, "file:///t", "m2", ResolutionMethod.EXPLICIT_METADATA,
            TableHealthMode.PARTITIONED, 2L,
            listOf(SnapshotNode(1L, null, 1000L, "append", 0), SnapshotNode(2L, 1L, 2000L, "overwrite", 1)),
            emptyList(), listOf(s1, s2), toBuilder.build(),
            DeleteOverheadSummary(1, 0, 0, 10, 1, false, "1 pos delete"),
        )

        val diff = SnapshotDiffEngine.diff(state1, state2, summaryOnly = false)
        assertEquals(1L, diff.filesAdded)
        assertEquals(1L, diff.filesRemoved)
        assertEquals(40_000_000L, diff.bytesDelta)
        assertEquals(4000L, diff.recordsDelta)
        assertEquals(1L, diff.deleteFilesDelta)
        assertTrue(diff.schemaDiffs.any { it.before == "cust_id" && it.after == "customer_id" })
        assertTrue(diff.schemaDiffs.any { it.fieldPath == "customer_id" && it.before == "int" && it.after == "long" })
        assertTrue(diff.schemaDiffs.any { it.fieldPath == "legacy_col" && it.changeType.name == "REMOVED" })
        assertTrue(diff.schemaDiffs.any { it.fieldPath == "country" && it.changeType.name == "ADDED" })
    }

    @Test
    fun `file columnar store in-memory microbenchmark for 200k synthetic entries stays under 150MB heap`() {
        val memBean = java.lang.management.ManagementFactory.getMemoryMXBean()
        repeat(3) {
            System.gc()
            Thread.sleep(40)
        }
        val baselineBytes = memBean.heapMemoryUsage.used

        val startNanos = System.nanoTime()
        val builder = FileColumnarStoreBuilder(maxExactFiles = 250_000)
        for (i in 0 until 200_000) {
            val part = "event_date=2026-11-${(i % 30) + 1}"
            val size = when {
                i % 5 == 0 -> 400_000L
                i % 5 == 1 -> 5_000_000L
                else -> 120_000_000L
            }
            builder.append(
                path = "warehouse/events/$part/part-${i % 1000}-$i.parquet",
                sizeBytes = size,
                recordCount = 10_000L,
                specId = 0,
                partitionDisplay = part,
                addedSnapshotId = 100L + (i % 10),
                contentType = FileContentType.DATA,
            )
        }
        val store = builder.build()
        val state = TableSnapshotState(
            tableId = "bench_200k",
            format = TableFormat.ICEBERG,
            rootLocation = "s3://bench/events",
            resolvedMetadataPath = "metadata/v10.metadata.json",
            resolutionMethod = ResolutionMethod.VERSION_HINT,
            healthMode = TableHealthMode.PARTITIONED,
            currentSnapshotId = 109L,
            snapshots = listOf(SnapshotNode(109L, 108L, 1_700_000_000_000L, "append", 0)),
            refs = emptyList(),
            schemas = emptyList(),
            files = store,
            deleteSummary = DeleteOverheadSummary(0, 0, 0, 0, 0, false, ""),
        )

        val report = TableHealthAnalyzer.analyze(state)
        val heatmap = HeatmapBuilder.build(state)
        val elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L

        repeat(3) {
            System.gc()
            Thread.sleep(40)
        }
        val usedAfterBytes = memBean.heapMemoryUsage.used
        val retainedMb = (usedAfterBytes - baselineBytes).coerceAtLeast(0L) / (1024.0 * 1024.0)

        assertEquals(200_000L, store.totalObservedDataFiles)
        assertTrue(heatmap.isDensityMode, "200k files must trigger density-map mode in HeatmapBuilder")
        assertTrue(heatmap.densityCells.isNotEmpty())
        assertTrue(report.healthScore in 0..100)
        assertTrue(elapsedMs < 5_000L, "200k in-memory microbenchmark took ${elapsedMs}ms (limit 5000ms)")
        assertTrue(retainedMb < 150.0, "200k in-memory microbenchmark retained ${String.format("%.1f", retainedMb)} MB (limit 150MB)")
        println("200k in-memory microbenchmark: ${elapsedMs}ms, retained ~${String.format("%.1f", retainedMb)} MB (MemoryMXBean forced-GC delta), densityCells=${heatmap.densityCells.size}")
    }
}
