package com.lakehouselens.plugin.ui

import com.intellij.ui.JBColor
import com.lakehouselens.model.FindingSeverity
import com.lakehouselens.model.SizeBucket
import java.awt.Color
import java.util.Locale
import javax.swing.DefaultListCellRenderer
import javax.swing.JComponent
import javax.swing.table.DefaultTableCellRenderer

internal object LakehouseUiPalette {

    val CARD_BG = JBColor(Color(0xF7F8FA), Color(0x23262E))
    val SURFACE_BG = JBColor(Color(0xFFFFFF), Color(0x1B1D24))
    val CARD_BORDER = JBColor(Color(0xD3D9E3), Color(0x383E4A))
    val SUBTLE_BG = JBColor(Color(0xECEFF4), Color(0x2B303B))
    val TEXT_PRIMARY = JBColor(Color(0x1F2430), Color(0xDFE4EE))
    val TEXT_MUTED = JBColor(Color(0x5C6678), Color(0x9099AB))
    val DELETE_BADGE_COLOR = JBColor(Color(0xC62828), Color(0xFF6B6B))
    val HOVER_RING_COLOR = JBColor(Color(0x1E66F5), Color(0xFFFFFF))
    val PRO_ACCENT = JBColor(Color(0x6D4AFF), Color(0xA689FF))

    fun colorForBucket(bucket: SizeBucket): JBColor = when (bucket) {
        SizeBucket.TINY_LT_1MB -> JBColor(Color(0xD94848), Color(0xE05A5A))
        SizeBucket.SMALL_1_TO_16MB -> JBColor(Color(0xD9822B), Color(0xE59838))
        SizeBucket.MEDIUM_16_TO_64MB -> JBColor(Color(0x2B8A9C), Color(0x3DA4B8))
        SizeBucket.GOOD_64_TO_256MB -> JBColor(Color(0x28965A), Color(0x38B26E))
        SizeBucket.LARGE_GT_256MB -> JBColor(Color(0x3574F0), Color(0x548AF7))
    }

    fun colorForHealth(score: Int): JBColor = when {
        score >= 85 -> JBColor(Color(0x23864E), Color(0x38B26E))
        score >= 60 -> JBColor(Color(0xB86E00), Color(0xE59838))
        else -> JBColor(Color(0xC83A3A), Color(0xE05A5A))
    }

    fun colorForSeverity(severity: FindingSeverity): JBColor = when (severity) {
        FindingSeverity.CRITICAL -> JBColor(Color(0xC83A3A), Color(0xE05A5A))
        FindingSeverity.WARNING -> JBColor(Color(0xB86E00), Color(0xE59838))
        FindingSeverity.INFO -> JBColor(Color(0x2E6FD9), Color(0x589DF6))
    }

    fun formatBytes(bytes: Long): String {
        if (bytes < 0L) return "0 B"
        val kb = 1024.0
        val mb = kb * 1024.0
        val gb = mb * 1024.0
        val tb = gb * 1024.0
        return when {
            bytes >= tb -> String.format(Locale.US, "%.2f TB", bytes / tb)
            bytes >= gb -> String.format(Locale.US, "%.2f GB", bytes / gb)
            bytes >= mb -> String.format(Locale.US, "%.1f MB", bytes / mb)
            bytes >= kb -> String.format(Locale.US, "%.1f KB", bytes / kb)
            else -> "$bytes B"
        }
    }

    fun formatCompactCount(count: Long): String = when {
        count >= 1_000_000L -> String.format(Locale.US, "%.1fM", count / 1_000_000.0)
        count >= 1_000L -> String.format(Locale.US, "%.1fK", count / 1_000.0)
        else -> count.toString()
    }

    /**
     * Prevents Swing's BasicHTML from interpreting table-derived strings starting with `<html>`
     * as rich markup or remote-fetching HTML.
     */
    fun disableHtml(vararg components: JComponent) {
        for (component in components) {
            component.putClientProperty("html.disable", true)
        }
    }

    /** Escapes untrusted text before wrapping in `<html>...</html>` for Swing tooltips. */
    fun plainTooltipHtml(raw: String): String =
        "<html>${FileLayoutHeatmapPanel.escapeHtml(raw).replace("\n", "<br>")}</html>"

    /** Table cell renderer with Swing HTML parsing disabled for untrusted table metadata cells. */
    fun plainTextTableCellRenderer(): DefaultTableCellRenderer =
        object : DefaultTableCellRenderer() {
            init {
                putClientProperty("html.disable", true)
            }
        }

    /** Combo/list cell renderer with Swing HTML parsing disabled for untrusted profile or snapshot labels. */
    fun plainTextListCellRenderer(): DefaultListCellRenderer =
        object : DefaultListCellRenderer() {
            init {
                putClientProperty("html.disable", true)
            }
        }
}
