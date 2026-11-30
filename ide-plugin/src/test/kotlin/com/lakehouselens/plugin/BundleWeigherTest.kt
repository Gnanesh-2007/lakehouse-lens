package com.lakehouselens.plugin

import com.github.benmanes.caffeine.cache.Caffeine
import com.lakehouselens.diagnostics.DemoLakehouseGenerator
import com.lakehouselens.diagnostics.LakehouseInspector
import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path

class BundleWeigherTest {

    private fun forcedUsedHeapKb(): Long {
        val memBean = ManagementFactory.getMemoryMXBean()
        repeat(4) {
            System.gc()
            Thread.sleep(50)
        }
        return memBean.heapMemoryUsage.used / 1024L
    }

    private fun measureRetainedBundleKb(
        load: () -> com.lakehouselens.diagnostics.LakehouseInspectionBundle,
    ): Pair<Long, Int> {
        // Run once for JIT / classloader warmup, then measure reclaimed heap across during -> after release.
        load()
        val beforeKb = forcedUsedHeapKb()
        var held: com.lakehouselens.diagnostics.LakehouseInspectionBundle? = load()
        val duringKb = forcedUsedHeapKb()
        val estKb = BundleWeigher.weightKb(held!!)
        held = null
        val afterFreeKb = forcedUsedHeapKb()
        val reclaimedKb = (duringKb - afterFreeKb).coerceAtLeast(duringKb - beforeKb).coerceAtLeast(1L)
        return reclaimedKb to estKb
    }

    private fun writeSyntheticDelta25k(dir: Path) {
        val logDir = dir.resolve("_delta_log")
        Files.createDirectories(logDir)
        val sb = StringBuilder(25_000 * 340)
        sb.append(
            """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""",
        ).append('\n')
        sb.append(
            """{"metaData":{"id":"bench-25k","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"event_date\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"amount\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":["event_date"],"configuration":{},"createdTime":1762000000000}}""",
        ).append('\n')
        for (i in 0 until 25_000) {
            val day = "2026-11-${((i % 25) + 1).toString().padStart(2, '0')}"
            sb.append(
                """{"add":{"path":"event_date=$day/part-${i.toString().padStart(5, '0')}.snappy.parquet","partitionValues":{"event_date":"$day"},"size":65536,"modificationTime":1762000001000,"dataChange":true,"stats":"{\"numRecords\":1000,\"minValues\":{\"id\":$i,\"amount\":1.0},\"maxValues\":{\"id\":${i + 999},\"amount\":999.0},\"nullCount\":{\"id\":0,\"amount\":0}}"}}""",
            ).append('\n')
        }
        Files.writeString(logDir.resolve("00000000000000000000.json"), sb.toString())
    }

    @Test
    fun `weight grows with hydrated stats and a weight-bounded cache evicts by footprint not count`(@TempDir tmp: Path) {
        val dir = DemoLakehouseGenerator.generate(tmp.resolve("t"))
        val inspector = LakehouseInspector()
        val plain = inspector.inspect(LocalFileStorage(dir), TableFormat.DELTA, targetSnapshotOrVersion = 5L)
        val withStats = inspector.inspect(
            LocalFileStorage(dir),
            TableFormat.DELTA,
            targetSnapshotOrVersion = 5L,
            includeDeltaStatsForPruning = true,
        )

        val plainKb = BundleWeigher.weightKb(plain)
        val statsKb = BundleWeigher.weightKb(withStats)
        assertTrue(plainKb >= 16, "base weight applies: $plainKb")
        assertTrue(statsKb > plainKb, "stats-hydrated bundle must weigh more: $statsKb vs $plainKb")

        // A budget that fits two stats-bundles but not three: the third insert must evict, however many entries exist.
        val cache = Caffeine.newBuilder()
            .maximumWeight(statsKb.toLong() * 2 + 1)
            .weigher<Int, Any> { _, _ -> statsKb }
            .executor { it.run() }
            .build<Int, Any>()
        (1..3).forEach { cache.put(it, withStats) }
        cache.cleanUp()
        assertEquals(2, cache.estimatedSize())
    }

    @Test
    fun `empirical 25k Delta heap measurement validates BundleWeigher and sampled-mode accounting`(@TempDir tmp: Path) {
        val inspector = LakehouseInspector()
        val warmupDir = DemoLakehouseGenerator.generate(tmp.resolve("warmup"))
        inspector.inspect(LocalFileStorage(warmupDir), TableFormat.DELTA, includeDeltaStatsForPruning = true)

        val dir25k = tmp.resolve("delta_25k")
        writeSyntheticDelta25k(dir25k)

        val (plainMeasuredKb, plainEstimatedKb) = measureRetainedBundleKb {
            LocalFileStorage(dir25k).use {
                inspector.inspect(it, TableFormat.DELTA, includeDeltaStatsForPruning = false)
            }
        }
        val (statsMeasuredKb, statsEstimatedKb) = measureRetainedBundleKb {
            LocalFileStorage(dir25k).use {
                inspector.inspect(it, TableFormat.DELTA, includeDeltaStatsForPruning = true)
            }
        }
        val (sampledPlainMeasuredKb, sampledPlainKb) = measureRetainedBundleKb {
            LocalFileStorage(dir25k).use {
                inspector.inspect(it, TableFormat.DELTA, includeDeltaStatsForPruning = false, maxExactFiles = 1_000)
            }
        }
        val sampledStats = LocalFileStorage(dir25k).use {
            inspector.inspect(it, TableFormat.DELTA, includeDeltaStatsForPruning = true, maxExactFiles = 1_000)
        }
        assertTrue(sampledStats.state.files.sampled)
        assertEquals(1_000, sampledStats.state.files.storedCount)
        assertEquals(25_000, sampledStats.deltaContext?.activeFiles?.size)
        val sampledStatsKb = BundleWeigher.weightKb(sampledStats)

        println(
            "BUNDLE_WEIGHER_CALIBRATION: files=25000, plainMeasuredKb=$plainMeasuredKb, " +
                "plainEstimatedKb=$plainEstimatedKb, statsMeasuredKb=$statsMeasuredKb, " +
                "statsEstimatedKb=$statsEstimatedKb, sampled25kMeasuredKb=$sampledPlainMeasuredKb, " +
                "sampled25kPlainKb=$sampledPlainKb, sampled25kStatsKb=$sampledStatsKb",
        )

        assertTrue(
            plainEstimatedKb >= plainMeasuredKb,
            "plainEstimatedKb ($plainEstimatedKb) should conservatively cover plainMeasuredKb ($plainMeasuredKb)",
        )
        assertTrue(
            statsEstimatedKb >= statsMeasuredKb,
            "statsEstimatedKb ($statsEstimatedKb) should conservatively cover statsMeasuredKb ($statsMeasuredKb)",
        )
        assertTrue(sampledStatsKb > sampledPlainKb)
        assertTrue(
            sampledPlainKb >= sampledPlainMeasuredKb,
            "sampled25kPlainKb ($sampledPlainKb) should conservatively cover sampled25kMeasuredKb ($sampledPlainMeasuredKb)",
        )
    }

    @Test
    fun `production cache budgets cannot be exceeded by a few huge bundles`() {
        // 2M-file Delta table hits sampled storedCount=250_000 while activeFiles holds all 2,000,000 entries.
        val sampled2MEstimatedKb = (
            16L + (
                250_000L * BundleWeigher.BYTES_PER_STORED_FILE +
                    2_000_000L * BundleWeigher.BYTES_PER_DELTA_ACTIVE_FILE +
                    2_000_000L * BundleWeigher.BYTES_PER_STATS_FILE
                ) / 1024L
            )
        assertTrue(sampled2MEstimatedKb > LakehouseProjectService.SNAPSHOT_CACHE_BUDGET_KB)
        assertTrue(sampled2MEstimatedKb > LakehouseProjectService.PRUNING_CACHE_BUDGET_KB)
    }
}
