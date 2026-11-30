package com.lakehouselens.diagnostics

import com.lakehouselens.model.TableFormat
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path

class DemoLakehouseGeneratorTest {

    @Test
    fun `demo generator builds 10-version Delta table with healthy start, storm nadir, DV lifecycle, and clean compaction`(@TempDir tmp: Path) {
        val t0 = System.nanoTime()
        val demoDir = DemoLakehouseGenerator.generate(tmp.resolve("ecommerce_orders"))
        val elapsedMs = (System.nanoTime() - t0) / 1_000_000L
        assertTrue(elapsedMs < 2_000L, "Demo generation took too long: ${elapsedMs}ms")

        val inspector = LakehouseInspector()
        val scores = LinkedHashMap<Long, Int>()
        val dvs = LinkedHashMap<Long, Long>()

        for (v in 0L..9L) {
            val bundle = inspector.inspect(
                storage = LocalFileStorage(demoDir),
                preferredFormat = TableFormat.DELTA,
                targetSnapshotOrVersion = v,
            )
            scores[v] = bundle.healthReport.healthScore
            dvs[v] = bundle.state.deleteSummary.deletionVectorCount
            assertEquals("ecommerce_orders", bundle.state.tableId)
            assertFalseIfEmpty(bundle.heatmapFrame.items.size)
        }

        assertEquals(100, scores[0])
        assertEquals(100, scores[1])
        assertTrue(scores.getValue(3) < 65, "Expected v3 storm score < 65, got ${scores[3]}")
        assertTrue(scores.getValue(5) < 50, "Expected v5 nadir score < 50, got ${scores[5]}")
        assertTrue(dvs.getValue(5) >= 35L, "Expected v5 >= 35 active DVs, got ${dvs[5]}")

        // Schema evolution on v5 adds promo_channel
        val v5 = inspector.inspect(LocalFileStorage(demoDir), TableFormat.DELTA, targetSnapshotOrVersion = 5L)
        assertTrue(v5.state.currentSchema()?.fields?.any { it.name == "promo_channel" } == true)
        assertTrue(v5.heatmapFrame.items.any { it.deleteOverlayCount > 0 })

        // v7 Z-Order Optimize eliminates small files & deletion vectors
        assertTrue(scores.getValue(7) >= 95, "Expected v7 post-optimize >= 95, got ${scores[7]}")
        assertEquals(0L, dvs.getValue(7))
        val v7 = inspector.inspect(LocalFileStorage(demoDir), TableFormat.DELTA, targetSnapshotOrVersion = 7L)
        assertTrue(v7.heatmapFrame.items.none { it.deleteOverlayCount > 0 })

        // v9 landing version shows full 10-snapshot timeline & moderate drift
        val latest = inspector.inspect(LocalFileStorage(demoDir), TableFormat.DELTA)
        assertEquals(9L, latest.state.currentSnapshotId)
        assertEquals(10, latest.state.snapshots.size)
        assertTrue(latest.healthReport.healthScore in 65..92, "Expected v9 landing score in 65..92, got ${latest.healthReport.healthScore}")

        println("DEMO_TRAJECTORY(${elapsedMs}ms): scores=$scores, dvs=$dvs")
    }

    private fun assertFalseIfEmpty(size: Int) {
        assertTrue(size > 0, "Expected non-empty HeatmapFrame items")
    }
}
