package com.lakehouselens.plugin.ui

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import javax.swing.JLabel

class TooltipEscapingTest {

    @Test
    fun `escapeHtml neutralizes markup from untrusted partition values and paths`() {
        val hostile = "region=<img src=\"http://attacker.example/x.png\">&'"
        val escaped = FileLayoutHeatmapPanel.escapeHtml(hostile)

        assertFalse(escaped.contains('<'), "raw < must not survive: $escaped")
        assertFalse(escaped.contains('>'), "raw > must not survive: $escaped")
        assertFalse(escaped.contains('"'), "raw quote must not survive: $escaped")
        assertEquals(
            "region=&lt;img src=&quot;http://attacker.example/x.png&quot;&gt;&amp;&#39;",
            escaped,
        )
    }

    @Test
    fun `escapeHtml leaves ordinary values unchanged`() {
        assertEquals("day=2026-11-01/part-0001.parquet", FileLayoutHeatmapPanel.escapeHtml("day=2026-11-01/part-0001.parquet"))
        assertEquals("", FileLayoutHeatmapPanel.escapeHtml(""))
    }

    @Test
    fun `disableHtml, plainTextTableCellRenderer, and plainTooltipHtml neutralize Swing HTML parsing`() {
        val label = JLabel("<html><img src=\"http://evil/\">")
        LakehouseUiPalette.disableHtml(label)
        assertEquals(true, label.getClientProperty("html.disable"))

        val renderer = LakehouseUiPalette.plainTextTableCellRenderer()
        assertEquals(true, renderer.getClientProperty("html.disable"))

        val tip = LakehouseUiPalette.plainTooltipHtml("<html><img src=\"http://evil/\">")
        assertTrue(tip.startsWith("<html>"), tip)
        assertTrue(tip.endsWith("</html>"), tip)
        assertFalse(tip.contains("<img", ignoreCase = true), tip)
        assertFalse(tip.contains("\""), tip)
    }
}
