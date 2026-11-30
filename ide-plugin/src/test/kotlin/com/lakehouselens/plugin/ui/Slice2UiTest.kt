package com.lakehouselens.plugin.ui

import com.lakehouselens.diagnostics.DemoLakehouseGenerator
import com.lakehouselens.diagnostics.LakehouseInspector
import com.lakehouselens.diagnostics.SnapshotDiffEngine
import com.lakehouselens.diagnostics.SqlEngineTarget
import com.lakehouselens.model.SchemaChangeType
import com.lakehouselens.model.SnapshotDiff
import com.lakehouselens.model.TableFormat
import com.lakehouselens.plugin.ConnectionConfigStore
import com.lakehouselens.plugin.ConnectionKind
import com.lakehouselens.plugin.ConnectionProfile
import com.lakehouselens.plugin.LicenseStatus
import com.lakehouselens.plugin.ProLicenseRequiredException
import com.lakehouselens.storage.LocalFileStorage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.awt.image.BufferedImage
import java.nio.file.Path
import javax.swing.JLabel
import javax.swing.SwingUtilities

class Slice2UiTest {

    @Test
    fun `slice 2 tabs render cleanly on EDT across Free and Pro states and enforce HTML disabling`(
        @TempDir tmp: Path,
    ) {
        val demoDir = DemoLakehouseGenerator.generate(tmp.resolve("ecommerce_orders"))
        val inspector = LakehouseInspector()
        val v4 = inspector.inspect(LocalFileStorage(demoDir), TableFormat.DELTA, targetSnapshotOrVersion = 4L)
        val v5WithStats = inspector.inspect(
            LocalFileStorage(demoDir),
            TableFormat.DELTA,
            targetSnapshotOrVersion = 5L,
            includeDeltaStatsForPruning = true,
        )
        val v9 = inspector.inspect(LocalFileStorage(demoDir), TableFormat.DELTA)

        val realPrune = inspector.simulatePruning(v5WithStats, "WHERE event_date = '2026-11-08' AND customer_id = 42")
        val realDiff = SnapshotDiffEngine.diff(v4.state, v5WithStats.state, summaryOnly = false)
        assertTrue(realDiff.schemaDiffs.any { it.changeType == SchemaChangeType.ADDED && it.fieldPath == "promo_channel" })

        val unknownRecordDiff = SnapshotDiff(
            fromSnapshotId = 4L,
            toSnapshotId = 5L,
            schemaDiffs = realDiff.schemaDiffs,
            filesAdded = realDiff.filesAdded,
            filesRemoved = realDiff.filesRemoved,
            bytesDelta = realDiff.bytesDelta,
            recordsDelta = null,
            deleteFilesDelta = realDiff.deleteFilesDelta,
            isSummaryOnly = false,
        )

        var edtError: Throwable? = null
        SwingUtilities.invokeAndWait {
            try {
                // 1. Data-Skipping Simulator Panel
                val simPanel = DataSkippingSimulatorPanel()
                simPanel.updateContext(v5WithStats, isProActive = false)
                assertTrue(simPanel.startTrialButton.isVisible)

                simPanel.updateContext(v5WithStats, isProActive = true)
                assertFalse(simPanel.startTrialButton.isVisible)
                simPanel.showResult(realPrune)
                assertTrue(simPanel.displayedSummaryText().contains("Pruned:"), simPanel.displayedSummaryText())
                assertTrue(paintAndCountPixels(simPanel) > 500)

                // Feed hostile HTML into predicate/error state and ensure HTML-disabled labels keep html.disable = true
                simPanel.setPredicateText("WHERE region = '<html><img src=\"http://attacker/\">'")
                assertHtmlDisabledRecursively(simPanel)

                // 2. Snapshot Lineage & Diff Panel
                val diffPanel = SnapshotLineageDiffPanel()
                diffPanel.updateContext(v9, v9.state.snapshots, isProActive = false)
                assertTrue(diffPanel.startTrialButton.isVisible)
                assertEquals(10, diffPanel.snapshotRowCount())
                assertTrue(diffPanel.schemaRowCount() >= 5)

                diffPanel.updateContext(v9, v9.state.snapshots, isProActive = true)
                assertFalse(diffPanel.startTrialButton.isVisible)
                diffPanel.showDiff(unknownRecordDiff)
                assertTrue(diffPanel.displayedDiffSummaryText().contains("Records: n/a"), diffPanel.displayedDiffSummaryText())
                assertTrue(diffPanel.schemaDiffRowCount() >= 1)
                val diffPixels = paintAndCountPixels(diffPanel)
                assertTrue(diffPixels > 500, "Expected > 500 non-uniform pixels for diffPanel, got $diffPixels")
                assertHtmlDisabledRecursively(diffPanel)

                // 3. Maintenance SQL Panel
                val sqlPanel = MaintenanceSqlPanel()
                sqlPanel.updateContext(v5WithStats, isProActive = false)
                assertTrue(sqlPanel.startTrialButton.isVisible)
                assertTrue(sqlPanel.displayedSqlText().contains("<table_name>"))
                assertTrue(sqlPanel.displayedSqlText().contains("RETAIN 168 HOURS DRY RUN"))
                assertFalse(sqlPanel.displayedSqlText().contains("RETAIN 0 HOURS", ignoreCase = true))

                sqlPanel.updateContext(v5WithStats, isProActive = true)
                assertFalse(sqlPanel.startTrialButton.isVisible)
                sqlPanel.selectEngine(SqlEngineTarget.SPARK_SQL)
                val sparkSql = sqlPanel.displayedSqlText()
                assertTrue(sparkSql.contains("OPTIMIZE"), sparkSql)
                assertTrue(sparkSql.contains("RETAIN 168 HOURS DRY RUN"), sparkSql)
                assertFalse(sparkSql.contains("RETAIN 0 HOURS", ignoreCase = true))

                sqlPanel.selectEngine(SqlEngineTarget.TRINO)
                assertTrue(sqlPanel.displayedSqlText().contains("EXECUTE optimize"))
                sqlPanel.selectEngine(SqlEngineTarget.DUCKDB)
                assertTrue(sqlPanel.displayedSqlText().contains("delta_scan"))
                assertTrue(paintAndCountPixels(sqlPanel) > 500)
                assertHtmlDisabledRecursively(sqlPanel)
            } catch (t: Throwable) {
                edtError = t
            }
        }
        edtError?.let { throw it }
    }

    @Test
    fun `RemoteConnectionDialog URI parser and S3_COMPATIBLE Free tier limit behave strictly`() {
        assertEquals("my-bucket" to "path/to/table", RemoteConnectionDialog.parseS3Uri("s3://my-bucket/path/to/table/"))
        assertEquals("bucket-only" to "", RemoteConnectionDialog.parseS3Uri("s3://bucket-only"))
        assertEquals("r2-lake" to "wh/orders", RemoteConnectionDialog.parseS3Uri("r2://r2-lake/wh/orders"))
        assertNull(RemoteConnectionDialog.parseS3Uri("https://not-an-s3-uri/foo"))
        assertNull(RemoteConnectionDialog.parseS3Uri("s3://"))

        val store = ConnectionConfigStore()
        val free = LicenseStatus(isProActive = false, licensedTo = null, isEvaluation = false, detail = "Free")
        store.upsertProfileGuarded(
            ConnectionProfile(id = "seaweed-1", displayName = "SeaweedFS", kind = ConnectionKind.S3_COMPATIBLE, bucket = "lake", endpoint = "http://127.0.0.1:8333", authMode = "STATIC_KEYS"),
            free,
        )
        assertThrows(ProLicenseRequiredException::class.java) {
            store.upsertProfileGuarded(
                ConnectionProfile(id = "r2-2", displayName = "R2 Second", kind = ConnectionKind.R2, bucket = "r2", endpoint = "https://acct.r2.cloudflarestorage.com"),
                free,
            )
        }
    }

    private fun layoutRecursively(container: java.awt.Container) {
        container.doLayout()
        for (child in container.components) {
            if (child is java.awt.Container) {
                layoutRecursively(child)
            }
        }
    }

    private fun paintAndCountPixels(comp: java.awt.Component): Int {
        comp.setSize(1100, 650)
        if (comp is java.awt.Container) {
            // Multiple passes ensure nested JSplitPane/JScrollPane/JTable hierarchies propagate bounds
            layoutRecursively(comp)
            layoutRecursively(comp)
        } else {
            comp.doLayout()
        }
        val img = BufferedImage(1100, 650, BufferedImage.TYPE_INT_ARGB)
        val g2 = img.createGraphics()
        try {
            comp.paint(g2)
        } finally {
            g2.dispose()
        }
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

    private fun assertHtmlDisabledRecursively(root: java.awt.Container) {
        for (c in root.components) {
            if (c is javax.swing.JTable) {
                val renderer = c.getDefaultRenderer(Any::class.java) as? javax.swing.JComponent
                assertEquals(true, renderer?.getClientProperty("html.disable"))
            }
            if (c is javax.swing.JComboBox<*>) {
                val renderer = c.renderer as? javax.swing.JComponent
                assertEquals(true, renderer?.getClientProperty("html.disable"))
            }
            if (c is JLabel && c.text?.contains("<img", ignoreCase = true) == true) {
                assertEquals(true, c.getClientProperty("html.disable"))
            }
            if (c is java.awt.Container) {
                assertHtmlDisabledRecursively(c)
            }
        }
    }
}
