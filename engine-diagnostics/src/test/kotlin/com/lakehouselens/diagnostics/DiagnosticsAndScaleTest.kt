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
