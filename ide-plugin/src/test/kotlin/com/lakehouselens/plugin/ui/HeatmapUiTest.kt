package com.lakehouselens.plugin.ui

import com.lakehouselens.diagnostics.DemoLakehouseGenerator
import com.lakehouselens.diagnostics.HeatmapBuilder
import com.lakehouselens.diagnostics.LakehouseInspector
import com.lakehouselens.diagnostics.TableHealthAnalyzer
import com.lakehouselens.model.DeleteOverheadSummary
import com.lakehouselens.model.FileColumnarStoreBuilder
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.ResolutionMethod
import com.lakehouselens.model.SizeBucket
import com.lakehouselens.model.SnapshotNode
import com.lakehouselens.model.TableFormat
import com.lakehouselens.model.TableHealthMode
import com.lakehouselens.model.TableSnapshotState
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.awt.BorderLayout
import java.awt.image.BufferedImage
import java.nio.file.Path
import javax.swing.JPanel
import javax.swing.SwingUtilities

class HeatmapUiTest {

    @Test
    fun `heatmap panel, health strip, and time-scrub bar paint cleanly on EDT across demo snapshots and 200k density matrix`(
        @TempDir tmp: Path,
    ) {
        val demoDir = DemoLakehouseGenerator.generate(tmp.resolve("ecommerce_orders"))
        val inspector = LakehouseInspector()
        val bundles = (0L..9L).associateWith { v ->
            inspector.inspect(LocalFileStorage(demoDir), TableFormat.DELTA, targetSnapshotOrVersion = v)
        }
        val latest = bundles.getValue(9L)

        // Build 200k-file density-matrix frame for density paint test
        val builder200k = FileColumnarStoreBuilder(maxExactFiles = 5_000)
        repeat(200_000) { i ->
            val part = "day=2026-11-${((i % 12) + 1).toString().padStart(2, '0')}"
            val sz = if (i % 4 == 0) 400_000L else 128L * 1024L * 1024L
            builder200k.append("data/$part/f-$i.parquet", sz, 1_000L, 0, part, contentType = FileContentType.DATA)
        }
        val state200k = TableSnapshotState(
            tableId = "density_200k",
            format = TableFormat.ICEBERG,
            rootLocation = "s3://demo/density_200k",
            resolvedMetadataPath = "metadata/v1.metadata.json",
            resolutionMethod = ResolutionMethod.EXPLICIT_METADATA,
            healthMode = TableHealthMode.PARTITIONED,
            currentSnapshotId = 1L,
            snapshots = listOf(SnapshotNode(1L, null, 1_700_000_000_000L, "append", 0)),
            refs = emptyList(),
            schemas = emptyList(),
            files = builder200k.build(),
            deleteSummary = DeleteOverheadSummary(0, 0, 0, 0, 0, false, ""),
        )
        val densityFrame = HeatmapBuilder.build(state200k)
        assertTrue(densityFrame.isDensityMode)

        var edtError: Throwable? = null
        SwingUtilities.invokeAndWait {
            try {
                val scrubbedTo = ArrayList<Long>()
                var selectedPath: String? = null

                val strip = HealthSummaryStrip {}
                val heatmap = FileLayoutHeatmapPanel { item -> selectedPath = item?.path }
                val scrubBar = TimeScrubControlsBar { snapId -> scrubbedTo += snapId }

                val container = JPanel(BorderLayout()).apply {
                    add(strip, BorderLayout.NORTH)
                    add(heatmap, BorderLayout.CENTER)
                    add(scrubBar, BorderLayout.SOUTH)
                    setSize(1200, 700)
                }

                // 1. Paint Free tier on v5 (nadir with deletion vectors): dollar estimate must stay hidden
                val v5 = bundles.getValue(5L)
                strip.update(v5.healthReport, isProActive = false)
                assertFalse(strip.finOpsDisplayedText().contains("$"), "Free tier must hide dollar numbers: ${strip.finOpsDisplayedText()}")
                assertTrue(strip.startTrialButton.isVisible)

                // 2. Switch to Pro tier on v5: dollar numbers render explicitly
                strip.update(v5.healthReport, isProActive = true)
                assertTrue(strip.finOpsDisplayedText().contains("$"), "Pro tier must show FinOps dollars: ${strip.finOpsDisplayedText()}")
                assertFalse(strip.startTrialButton.isVisible)

                // 3. Verify exact-mode layout, painting, hitTest, and bucket filtering on v0, v5, v7, v9
                for (ver in listOf(0L, 5L, 7L, 9L)) {
                    val b = bundles.getValue(ver)
                    heatmap.setFrame(b.heatmapFrame)
                    scrubBar.updateTimeline(
                        timeline = latest.state.snapshots,
                        activeSnapshotId = b.state.currentSnapshotId,
                        activeFiles = b.state.files.totalObservedDataFiles,
                        activeBytes = b.state.files.totalObservedDataBytes,
                        healthScore = b.healthReport.healthScore,
                        isScrubbing = false,
                    )
                    container.doLayout()
                    heatmap.setBounds(0, 0, 1200, heatmap.preferredSize.height.coerceAtLeast(450))

                    val img = BufferedImage(1200, 700, BufferedImage.TYPE_INT_ARGB)
                    val g2 = img.createGraphics()
                    try {
                        container.paint(g2)
                    } finally {
                        g2.dispose()
                    }
                    assertTrue(countNonUniformPixels(img) > 500, "Expected non-empty rendered UI pixels on v$ver")
                    assertTrue(heatmap.renderedTileCount() > 0)
                    assertEquals(10, scrubBar.slider.maximum + 1)
                }

                // 4. Verify interactive hitTest on v5 and Deletes Only filter
                heatmap.setFrame(v5.heatmapFrame)
                heatmap.setSize(1200, heatmap.preferredSize.height)
                val firstPt = heatmap.firstTileCenter()
                assertNotNull(firstPt)
                val hit = heatmap.hitTest(firstPt!!.x, firstPt.y)
                assertNotNull(hit, "Expected hitTest to hit first rendered file tile")
                assertFalse(hit!!.path.isBlank())

                heatmap.setFilters(SizeBucket.TINY_LT_1MB, deletesOnly = false)
                assertTrue(heatmap.renderedTileCount() > 0)
                heatmap.setFilters(null, deletesOnly = true)
                assertEquals(v5.state.deleteSummary.deletionVectorCount.toInt(), heatmap.renderedTileCount())
                heatmap.setFilters(null, deletesOnly = false)

                // 5. Verify 200k-file density-matrix rendering
                val report200k = TableHealthAnalyzer.analyze(state200k)
                strip.update(report200k, isProActive = false)
                heatmap.setFrame(densityFrame)
                heatmap.setSize(1200, heatmap.preferredSize.height.coerceAtLeast(450))
                val densityImg = BufferedImage(1200, 520, BufferedImage.TYPE_INT_ARGB)
                val dg = densityImg.createGraphics()
                try {
                    heatmap.paint(dg)
                } finally {
                    dg.dispose()
                }
                assertTrue(heatmap.renderedDensityCellCount() > 0)
                assertTrue(countNonUniformPixels(densityImg) > 500, "Expected non-empty density matrix pixels")

                scrubBar.dispose()
            } catch (t: Throwable) {
                edtError = t
            }
        }
        edtError?.let { throw it }
    }

    private fun countNonUniformPixels(img: BufferedImage): Int {
        val bg = img.getRGB(0, 0)
        var diff = 0
        var y = 0
        while (y < img.height) {
            var x = 0
            while (x < img.width) {
                if (img.getRGB(x, y) != bg) diff++
                x += 4
            }
            y += 4
        }
        return diff
    }
}
