package com.lakehouselens.plugin.ui

import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPanel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.components.JBTextArea
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.JBUI
import com.lakehouselens.diagnostics.LakehouseInspectionBundle
import com.lakehouselens.model.FileContentType
import com.lakehouselens.model.PruningResult
import com.lakehouselens.model.TableFormat
import java.awt.BorderLayout
import java.awt.CardLayout
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.Font
import java.awt.Graphics
import java.awt.Graphics2D
import java.awt.RenderingHints
import java.util.Locale
import javax.swing.BorderFactory
import javax.swing.Box
import javax.swing.BoxLayout
import javax.swing.JButton
import javax.swing.JComponent
import javax.swing.JPanel
import javax.swing.table.DefaultTableModel

/**
 * Tab 3: Live Offline Data-Skipping Simulator.
 *
 * Evaluates SQL `WHERE` predicates offline against Iceberg manifests or Delta stats/partitions
 * without running a Spark/Trino cluster. Gated to Pro (`DATA_SKIPPING_SIMULATOR`), with a clean
 * trial CTA on Free.
 */
class DataSkippingSimulatorPanel(
    private val onSimulate: (String, (Result<PruningResult>) -> Unit) -> Unit = { _, _ -> },
    private val onStartProTrial: () -> Unit = {},
) : JBPanel<DataSkippingSimulatorPanel>(BorderLayout(0, JBUI.scale(8))) {

    private val predicateArea = JBTextArea(3, 60).apply {
        font = JBUI.Fonts.create(Font.MONOSPACED, 12)
        border = JBUI.Borders.empty(6, 8)
        lineWrap = true
        wrapStyleWord = true
    }
    private val simulateButton = JButton("Simulate Pruning").apply {
        font = font.deriveFont(Font.BOLD)
        isFocusable = false
    }
    private val clearButton = JButton("Clear").apply {
        isFocusable = false
    }
    private val chipsRow = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(6), JBUI.scale(2))).apply {
        isOpaque = false
    }

    val startTrialButton: JButton = JButton("Start 30-Day Pro Trial").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        isFocusable = false
        addActionListener { onStartProTrial() }
    }

    private val proSummaryLabel = JBLabel("Enter a SQL WHERE clause above and click Simulate Pruning.").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
        LakehouseUiPalette.disableHtml(this)
    }
    private val statusNoteLabel = JBLabel("").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        LakehouseUiPalette.disableHtml(this)
    }
    private val pruningBar = PruningBarComponent()
    private val insightsArea = JBTextArea(4, 60).apply {
        isEditable = false
        lineWrap = true
        wrapStyleWord = true
        font = JBUI.Fonts.create(Font.MONOSPACED, 11)
        border = JBUI.Borders.empty(6, 8)
    }
    private val previewModel = object : DefaultTableModel(
        arrayOf("Status", "File Path", "Partition", "Size"),
        0,
    ) {
        override fun isCellEditable(row: Int, column: Int): Boolean = false
    }
    private val previewTable = JBTable(previewModel).apply {
        setDefaultRenderer(Any::class.java, LakehouseUiPalette.plainTextTableCellRenderer())
    }

    private val resultsCards = CardLayout()
    private val resultsContainer = JPanel(resultsCards)
    private var currentBundle: LakehouseInspectionBundle? = null
    private var isPro: Boolean = false

    init {
        border = JBUI.Borders.empty(6)

        val editorPanel = JPanel(BorderLayout(0, JBUI.scale(4))).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(8),
            )
            val header = JPanel(BorderLayout()).apply {
                isOpaque = false
                add(
                    JBLabel("SQL WHERE Predicate (Zero-Cluster Offline Evaluator)").apply {
                        font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
                    },
                    BorderLayout.WEST,
                )
                val btnRow = JPanel(FlowLayout(FlowLayout.RIGHT, JBUI.scale(6), 0)).apply {
                    isOpaque = false
                    add(clearButton)
                    add(simulateButton)
                }
                add(btnRow, BorderLayout.EAST)
            }
            add(header, BorderLayout.NORTH)
            add(JBScrollPane(predicateArea), BorderLayout.CENTER)
            add(chipsRow, BorderLayout.SOUTH)
        }

        // Pro results view
        val proResultsView = JPanel(BorderLayout(0, JBUI.scale(6))).apply {
            val topMetrics = JPanel().apply {
                isOpaque = false
                layout = BoxLayout(this, BoxLayout.Y_AXIS)
                proSummaryLabel.alignmentX = LEFT_ALIGNMENT
                pruningBar.alignmentX = LEFT_ALIGNMENT
                statusNoteLabel.alignmentX = LEFT_ALIGNMENT
                add(proSummaryLabel)
                add(Box.createVerticalStrut(JBUI.scale(4)))
                add(pruningBar)
                add(Box.createVerticalStrut(JBUI.scale(4)))
                add(statusNoteLabel)
            }
            val split = JPanel(BorderLayout(0, JBUI.scale(6))).apply {
                isOpaque = false
                add(
                    JBScrollPane(insightsArea).apply {
                        preferredSize = Dimension(JBUI.scale(600), JBUI.scale(95))
                    },
                    BorderLayout.NORTH,
                )
                add(JBScrollPane(previewTable), BorderLayout.CENTER)
            }
            add(topMetrics, BorderLayout.NORTH)
            add(split, BorderLayout.CENTER)
        }

        // Free gate card
        val freeGateCard = JPanel().apply {
            layout = BoxLayout(this, BoxLayout.Y_AXIS)
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.PRO_ACCENT, 1, true),
                JBUI.Borders.empty(18),
            )
            val title = JBLabel("Offline Data-Skipping Simulator is a Pro Feature").apply {
                font = font.deriveFont(Font.BOLD, JBUI.scale(14).toFloat())
                foreground = LakehouseUiPalette.PRO_ACCENT
                alignmentX = LEFT_ALIGNMENT
            }
            val desc = JBLabel(
                "Test SQL WHERE filters offline against Iceberg manifest bounds and Delta min/max statistics to see exact scanned vs. pruned files and Z-order/clustering opportunities.",
            ).apply {
                foreground = LakehouseUiPalette.TEXT_MUTED
                border = JBUI.Borders.empty(6, 0, 12, 0)
                alignmentX = LEFT_ALIGNMENT
            }
            startTrialButton.alignmentX = LEFT_ALIGNMENT
            add(title)
            add(desc)
            add(startTrialButton)
        }

        resultsContainer.add(proResultsView, "PRO")
        resultsContainer.add(freeGateCard, "GATE")

        add(editorPanel, BorderLayout.NORTH)
        add(resultsContainer, BorderLayout.CENTER)

        clearButton.addActionListener {
            predicateArea.text = ""
            insightsArea.text = ""
            previewModel.rowCount = 0
            pruningBar.updateCounts(0L, 0L)
            proSummaryLabel.text = "Cleared."
            statusNoteLabel.text = ""
        }

        simulateButton.addActionListener {
            if (!isPro) return@addActionListener
            val sql = predicateArea.text.trim()
            if (sql.isEmpty()) {
                statusNoteLabel.text = "Enter a WHERE predicate first (e.g. WHERE event_date = '2026-11-01')."
                return@addActionListener
            }
            simulateButton.isEnabled = false
            statusNoteLabel.text = "Evaluating predicate against table metadata..."
            onSimulate(sql) { result ->
                simulateButton.isEnabled = isPro
                result.onSuccess { res ->
                    showResult(res)
                }.onFailure { err ->
                    statusNoteLabel.text = "Error: ${err.message ?: err::class.java.simpleName}"
                    statusNoteLabel.foreground = if (err is com.lakehouselens.plugin.StaleResultException) {
                        LakehouseUiPalette.TEXT_MUTED
                    } else {
                        LakehouseUiPalette.colorForHealth(20)
                    }
                }
            }
        }
    }

    fun updateContext(bundle: LakehouseInspectionBundle, isProActive: Boolean) {
        currentBundle = bundle
        isPro = isProActive
        simulateButton.isEnabled = isProActive
        startTrialButton.isVisible = !isProActive
        resultsCards.show(resultsContainer, if (isProActive) "PRO" else "GATE")

        rebuildExampleChips(bundle)
        if (predicateArea.text.isBlank()) {
            predicateArea.text = buildDefaultExample(bundle)
        }
        statusNoteLabel.foreground = LakehouseUiPalette.TEXT_MUTED
        statusNoteLabel.text = if (bundle.state.format == TableFormat.DELTA && bundle.deltaContext?.statsLoaded != true) {
            "Delta per-file column stats will load on-demand on first simulation."
        } else {
            "Metadata bounds ready for offline simulation (${bundle.state.files.totalObservedDataFiles} data file(s))."
        }
        revalidate()
        repaint()
    }

    fun showResult(result: PruningResult) {
        val pctFilesSkipped = if (result.totalFiles > 0L) {
            (result.skippedFiles * 100.0) / result.totalFiles
        } else {
            0.0
        }
        val skippedBytes = (result.totalBytes - result.scannedBytes).coerceAtLeast(0L)
        val pctBytesSkipped = if (result.totalBytes > 0L) {
            (skippedBytes * 100.0) / result.totalBytes
        } else {
            0.0
        }
        val estBadge = if (result.isEstimate) " [ESTIMATE]" else " [EXACT BOUNDS]"
        proSummaryLabel.text = String.format(
            Locale.US,
            "Scanned: %d/%d files · Pruned: %d files (%.1f%%) · Bytes Scanned: %s/%s (%.1f%% saved)%s",
            result.scannedFiles,
            result.totalFiles,
            result.skippedFiles,
            pctFilesSkipped,
            LakehouseUiPalette.formatBytes(result.scannedBytes),
            LakehouseUiPalette.formatBytes(result.totalBytes),
            pctBytesSkipped,
            estBadge,
        )
        statusNoteLabel.foreground = LakehouseUiPalette.TEXT_MUTED
        statusNoteLabel.text = "Evaluated predicate: ${result.predicateRaw}"
        pruningBar.updateCounts(result.scannedFiles, result.skippedFiles)
        insightsArea.text = result.insights.joinToString("\n").ifBlank { "No additional clustering insights." }

        previewModel.rowCount = 0
        val store = currentBundle?.state?.files
        if (store != null) {
            var rows = 0
            val cap = 500
            for (i in 0 until store.storedCount) {
                if (store.contentTypeAt(i) != FileContentType.DATA) continue
                val status = if (result.scannedMask.get(i)) "SCANNED" else "PRUNED"
                previewModel.addRow(
                    arrayOf<Any>(
                        status,
                        store.pathAt(i),
                        store.partitionAt(i).displayValue.ifEmpty { "<unpartitioned>" },
                        LakehouseUiPalette.formatBytes(store.sizes[i]),
                    ),
                )
                rows++
                if (rows >= cap) break
            }
        }
    }

    internal fun setPredicateText(sql: String) {
        predicateArea.text = sql
    }

    fun displayedSummaryText(): String = proSummaryLabel.text

    private fun rebuildExampleChips(bundle: LakehouseInspectionBundle) {
        chipsRow.removeAll()
        val label = JBLabel("Quick predicates:").apply {
            foreground = LakehouseUiPalette.TEXT_MUTED
            font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        }
        chipsRow.add(label)

        val examples = LinkedHashSet<String>()
        val topPart = bundle.state.files.streamingAggregates.partitionStats
            .firstOrNull { it.partition.displayValue.isNotBlank() }
            ?.partition?.displayValue
        if (!topPart.isNullOrBlank()) {
            val firstEq = topPart.split(',', '/').firstOrNull()?.trim()
            if (!firstEq.isNullOrBlank() && firstEq.contains('=')) {
                val col = firstEq.substringBefore('=').trim()
                val rawVal = firstEq.substringAfter('=').trim()
                val lit = if (rawVal.toLongOrNull() != null || rawVal.toDoubleOrNull() != null) rawVal else "'${rawVal.replace("'", "''")}'"
                examples += "WHERE $col = $lit"
            }
        }
        val fields = bundle.state.currentSchema()?.fields.orEmpty()
        val numField = fields.firstOrNull {
            val t = it.typeString.lowercase()
            "int" in t || "long" in t || "double" in t || "float" in t
        }
        if (numField != null) {
            examples += "WHERE ${numField.name} = 42"
        }
        if (examples.isEmpty()) {
            examples += "WHERE id >= 0"
        }

        for (ex in examples.take(3)) {
            val chip = JButton(ex).apply {
                font = font.deriveFont(Font.PLAIN, JBUI.scale(10).toFloat())
                isFocusable = false
                margin = JBUI.insets(1, 6)
                LakehouseUiPalette.disableHtml(this)
                addActionListener { predicateArea.text = ex }
            }
            chipsRow.add(chip)
        }
    }

    private fun buildDefaultExample(bundle: LakehouseInspectionBundle): String {
        val topPart = bundle.state.files.streamingAggregates.partitionStats
            .firstOrNull { it.partition.displayValue.isNotBlank() }
            ?.partition?.displayValue
        if (!topPart.isNullOrBlank() && topPart.contains('=')) {
            val firstEq = topPart.split(',', '/').first().trim()
            val col = firstEq.substringBefore('=').trim()
            val rawVal = firstEq.substringAfter('=').trim()
            val lit = if (rawVal.toLongOrNull() != null || rawVal.toDoubleOrNull() != null) rawVal else "'${rawVal.replace("'", "''")}'"
            return "WHERE $col = $lit"
        }
        val col = bundle.state.currentSchema()?.fields?.firstOrNull()?.name ?: "id"
        return "WHERE $col = 42"
    }

    private class PruningBarComponent : JComponent() {
        private var scanned: Long = 0L
        private var skipped: Long = 0L

        init {
            preferredSize = Dimension(JBUI.scale(480), JBUI.scale(18))
            minimumSize = Dimension(JBUI.scale(160), JBUI.scale(18))
            maximumSize = Dimension(Int.MAX_VALUE, JBUI.scale(18))
        }

        fun updateCounts(scannedFiles: Long, skippedFiles: Long) {
            scanned = scannedFiles.coerceAtLeast(0L)
            skipped = skippedFiles.coerceAtLeast(0L)
            repaint()
        }

        override fun paintComponent(g: Graphics) {
            val g2 = g.create() as Graphics2D
            try {
                g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
                g2.color = LakehouseUiPalette.SUBTLE_BG
                g2.fillRoundRect(0, 0, width, height, JBUI.scale(6), JBUI.scale(6))

                val total = (scanned + skipped)
                if (total <= 0L) return
                val scannedW = ((scanned.toDouble() / total) * width).toInt().coerceIn(0, width)
                val skippedW = (width - scannedW).coerceAtLeast(0)
                if (scannedW > 0) {
                    g2.color = LakehouseUiPalette.colorForHealth(40)
                    g2.fillRect(0, 0, scannedW, height)
                }
                if (skippedW > 0) {
                    g2.color = LakehouseUiPalette.colorForHealth(100)
                    g2.fillRect(scannedW, 0, skippedW, height)
                }
            } finally {
                g2.dispose()
            }
        }
    }
}
