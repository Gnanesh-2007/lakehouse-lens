package com.lakehouselens.plugin.ui

import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPanel
import com.intellij.util.ui.JBUI
import com.lakehouselens.model.HealthReport
import com.lakehouselens.model.SizeBucket
import com.lakehouselens.model.TableHealthMode
import java.awt.BorderLayout
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.Font
import java.awt.Graphics
import java.awt.Graphics2D
import java.awt.GridLayout
import java.awt.RenderingHints
import java.util.Locale
import javax.swing.BorderFactory
import javax.swing.Box
import javax.swing.BoxLayout
import javax.swing.JButton
import javax.swing.JComponent
import javax.swing.JPanel

/**
 * Top summary bar inside the Time-Scrub Heatmap tab:
 * - Free: Health Score badge (with Dev-Scale badge when below minimum scale),
 *   Top Finding card, horizontal Size Histogram + top partition skew summary.
 * - Pro: FinOps wasted monthly S3 GET + scan dollar breakdown (`$/mo`).
 *   On Free, hides dollar numbers cleanly behind a Pro CTA starting the 30-day trial on click.
 */
class HealthSummaryStrip(
    private val onStartProTrial: () -> Unit = {},
) : JBPanel<HealthSummaryStrip>(GridLayout(1, 4, JBUI.scale(8), 0)) {

    private val scoreLabel = JBLabel("--/100").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(22).toFloat())
    }
    private val modeLabel = JBLabel(" ").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
    }
    private val scaleBadgeLabel = JBLabel("").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(10).toFloat())
        isVisible = false
    }

    private val findingTitleLabel = JBLabel("No findings").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
        minimumSize = Dimension(0, preferredSize.height)
    }
    private val findingDetailLabel = JBLabel(" ").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        minimumSize = Dimension(0, preferredSize.height)
    }

    private val histCountsLabel = JBLabel(" ").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
    }
    private val skewLabel = JBLabel(" ").apply {
        foreground = LakehouseUiPalette.TEXT_PRIMARY
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        minimumSize = Dimension(0, preferredSize.height)
    }
    private val miniHistogramBar = MiniHistogramBar()

    private val finOpsValueLabel = JBLabel("Pro Feature").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(14).toFloat())
    }
    private val finOpsDetailLabel = JBLabel(" ").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
    }
    val startTrialButton: JButton = JButton("Start 30-Day Pro Trial").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        isFocusable = false
        addActionListener { onStartProTrial() }
    }

    init {
        isOpaque = false
        border = JBUI.Borders.empty(0, 0, 4, 0)
        LakehouseUiPalette.disableHtml(findingTitleLabel, findingDetailLabel, skewLabel, modeLabel)

        // Card 1: Health Score
        add(
            buildCard("Layout Health") { body ->
                body.add(scoreLabel)
                body.add(modeLabel)
                body.add(scaleBadgeLabel)
            },
        )

        // Card 2: Top Finding
        add(
            buildCard("Top Diagnosis") { body ->
                body.add(findingTitleLabel)
                body.add(findingDetailLabel)
            },
        )

        // Card 3: Histogram & Skew
        add(
            buildCard("Size Histogram & Skew") { body ->
                body.add(miniHistogramBar)
                body.add(Box.createVerticalStrut(JBUI.scale(4)))
                body.add(histCountsLabel)
                body.add(skewLabel)
            },
        )

        // Card 4: FinOps Waste
        add(
            buildCard("Est. Monthly Waste") { body ->
                body.add(finOpsValueLabel)
                body.add(finOpsDetailLabel)
                body.add(Box.createVerticalStrut(JBUI.scale(4)))
                body.add(
                    JPanel(FlowLayout(FlowLayout.LEFT, 0, 0)).apply {
                        isOpaque = false
                        alignmentX = LEFT_ALIGNMENT
                        add(startTrialButton)
                    },
                )
            },
        )
    }

    private fun buildCard(headerText: String, populate: (JPanel) -> Unit): JPanel {
        val card = JPanel(BorderLayout()).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(5, 8),
            )
        }
        val title = JBLabel(headerText).apply {
            foreground = LakehouseUiPalette.TEXT_MUTED
            font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
            border = JBUI.Borders.emptyBottom(2)
        }
        val body = JPanel().apply {
            isOpaque = false
            layout = BoxLayout(this, BoxLayout.Y_AXIS)
        }
        populate(body)
        card.add(title, BorderLayout.NORTH)
        card.add(body, BorderLayout.CENTER)
        return card
    }

    fun update(report: HealthReport, isProActive: Boolean) {
        scoreLabel.text = "${report.healthScore}/100"
        scoreLabel.foreground = LakehouseUiPalette.colorForHealth(report.healthScore)
        val dvTotal = report.deleteOverhead.positionDeleteFiles +
            report.deleteOverhead.equalityDeleteFiles +
            report.deleteOverhead.deletionVectorCount
        modeLabel.text = "${report.formatAwareMode.name} · ${report.totalFiles} files · $dvTotal deletes"

        if (report.isBelowMinimumScale) {
            scaleBadgeLabel.text = "Dev Scale (< 20 files)"
            scaleBadgeLabel.foreground = LakehouseUiPalette.PRO_ACCENT
            scaleBadgeLabel.isVisible = true
        } else {
            scaleBadgeLabel.isVisible = false
        }

        val top = report.topFinding
        if (top != null) {
            findingTitleLabel.text = "[${top.severity.name}] ${top.title}"
            findingTitleLabel.toolTipText = LakehouseUiPalette.plainTooltipHtml(top.title)
            findingTitleLabel.foreground = LakehouseUiPalette.colorForSeverity(top.severity)
            findingDetailLabel.text = top.detail
            findingDetailLabel.toolTipText = LakehouseUiPalette.plainTooltipHtml(top.detail)
        } else {
            findingTitleLabel.text = "Layout Healthy"
            findingTitleLabel.toolTipText = null
            findingTitleLabel.foreground = LakehouseUiPalette.colorForHealth(100)
            findingDetailLabel.text = "No fragmentation, delete storms, or skew detected."
            findingDetailLabel.toolTipText = null
        }

        miniHistogramBar.updateHistogram(report.histogram)
        val tiny = report.histogram[SizeBucket.TINY_LT_1MB] ?: 0L
        val small = report.histogram[SizeBucket.SMALL_1_TO_16MB] ?: 0L
        val good = (report.histogram[SizeBucket.GOOD_64_TO_256MB] ?: 0L) +
            (report.histogram[SizeBucket.LARGE_GT_256MB] ?: 0L)
        histCountsLabel.text = "<1MB: $tiny · 1-16MB: $small · >=64MB: $good"

        val topSkew = report.partitionSkewTopN.firstOrNull()
        // Skew is only judged for plain partitioned layouts; Z-ordered / clustered tables are adapted for it.
        if (report.formatAwareMode == TableHealthMode.PARTITIONED && topSkew != null && topSkew.skewRatio >= 2.0) {
            skewLabel.text = "Max skew: ${topSkew.partitionDisplay} (${String.format(Locale.US, "%.1fx", topSkew.skewRatio)})"
            skewLabel.toolTipText = LakehouseUiPalette.plainTooltipHtml(topSkew.partitionDisplay)
        } else {
            skewLabel.text = "Skew: balanced (${report.snapshotBloatCount} snapshots)"
            skewLabel.toolTipText = null
        }

        if (isProActive) {
            val totalUsd = report.costEstimate.monthlyExtraS3GetUsd + report.costEstimate.monthlyExtraScanUsd
            finOpsValueLabel.text = String.format(Locale.US, "~\$%.2f / mo", totalUsd)
            finOpsValueLabel.foreground = if (totalUsd > 5.0) LakehouseUiPalette.colorForHealth(40) else LakehouseUiPalette.TEXT_PRIMARY
            finOpsDetailLabel.text = String.format(
                Locale.US,
                "GET: \$%.2f · Scan: \$%.2f",
                report.costEstimate.monthlyExtraS3GetUsd,
                report.costEstimate.monthlyExtraScanUsd,
            )
            finOpsDetailLabel.toolTipText = LakehouseUiPalette.plainTooltipHtml(
                report.costEstimate.assumptions.joinToString("\n"),
            )
            startTrialButton.isVisible = false
        } else {
            finOpsValueLabel.text = "Locked (Pro)"
            finOpsValueLabel.foreground = LakehouseUiPalette.PRO_ACCENT
            finOpsDetailLabel.text = "Unlock wasted monthly S3 GET & scan cost"
            finOpsDetailLabel.toolTipText = "Upgrade or start your 30-day free Pro trial to see dollar waste estimates."
            startTrialButton.isVisible = true
        }

        revalidate()
        repaint()
    }

    internal fun finOpsDisplayedText(): String = "${finOpsValueLabel.text} | ${finOpsDetailLabel.text}"

    private class MiniHistogramBar : JComponent() {
        private var counts: List<Pair<SizeBucket, Long>> = emptyList()

        init {
            preferredSize = Dimension(JBUI.scale(140), JBUI.scale(12))
            minimumSize = Dimension(JBUI.scale(80), JBUI.scale(12))
            maximumSize = Dimension(Int.MAX_VALUE, JBUI.scale(12))
            alignmentX = LEFT_ALIGNMENT
        }

        fun updateHistogram(histogram: Map<SizeBucket, Long>) {
            counts = SizeBucket.entries.map { it to (histogram[it] ?: 0L) }
            repaint()
        }

        override fun paintComponent(g: Graphics) {
            val g2 = g.create() as Graphics2D
            try {
                g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
                g2.color = LakehouseUiPalette.SUBTLE_BG
                g2.fillRoundRect(0, 0, width, height, JBUI.scale(4), JBUI.scale(4))

                val total = counts.sumOf { it.second }.coerceAtLeast(1L).toDouble()
                if (counts.sumOf { it.second } <= 0L) return

                var x = 0
                for ((bucket, cnt) in counts) {
                    if (cnt <= 0L) continue
                    val w = ((cnt / total) * width).toInt().coerceAtLeast(if (x < width) 2 else 0)
                    val clippedW = w.coerceAtMost(width - x)
                    if (clippedW > 0) {
                        g2.color = LakehouseUiPalette.colorForBucket(bucket)
                        g2.fillRect(x, 0, clippedW, height)
                        x += clippedW
                    }
                }
            } finally {
                g2.dispose()
            }
        }
    }
}
