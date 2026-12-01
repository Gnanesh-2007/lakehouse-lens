package com.lakehouselens.plugin.ui

import com.intellij.ui.JBSplitter
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPanel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.JBUI
import com.lakehouselens.diagnostics.LakehouseInspectionBundle
import com.lakehouselens.model.SchemaField
import com.lakehouselens.model.SnapshotDiff
import com.lakehouselens.model.SnapshotNode
import java.awt.BorderLayout
import java.awt.CardLayout
import java.awt.Dimension
import java.awt.FlowLayout
import java.awt.Font
import java.awt.event.MouseAdapter
import java.awt.event.MouseEvent
import java.time.Instant
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.util.Locale
import javax.swing.BorderFactory
import javax.swing.Box
import javax.swing.BoxLayout
import javax.swing.DefaultComboBoxModel
import javax.swing.JButton
import javax.swing.JComboBox
import javax.swing.JPanel
import javax.swing.table.DefaultTableModel

/**
 * Tab 4: Snapshot Lineage & Schema/File Diff.
 *
 * - Free (`BASIC_DAG_AND_SCHEMA`): Full snapshot lineage table (version/ID, parent, op, refs,
 *   files, bytes, timestamp) with click-to-jump + complete field-ID/physical-name schema table.
 * - Pro (`SNAPSHOT_DIFF`): Exact file-set added/removed, byte & exact record delta, and field-ID
 *   schema evolution diff (`ADDED`, `REMOVED`, `RENAMED`, `TYPE_CHANGED`, `NULLABILITY_CHANGED`).
 */
class SnapshotLineageDiffPanel(
    private val onJumpToSnapshot: (Long) -> Unit = {},
    private val onComputeDiff: (Long, Long, (Result<SnapshotDiff>) -> Unit) -> Unit = { _, _, _ -> },
    private val onStartProTrial: () -> Unit = {},
) : JBPanel<SnapshotLineageDiffPanel>(BorderLayout(0, JBUI.scale(8))) {

    private data class SnapshotChoice(val node: SnapshotNode) {
        override fun toString(): String = "v${node.id} · ${node.operation}"
    }

    private val snapshotModel = object : DefaultTableModel(
        arrayOf("Snapshot / Ver", "Parent", "Operation", "Refs", "Files", "Size", "Time (UTC)"),
        0,
    ) {
        override fun isCellEditable(row: Int, column: Int): Boolean = false
    }
    private val snapshotTable = JBTable(snapshotModel).apply {
        setDefaultRenderer(Any::class.java, LakehouseUiPalette.plainTextTableCellRenderer())
        val widths = intArrayOf(108, 55, 145, 55, 55, 80, 150)
        for (i in widths.indices) {
            columnModel.getColumn(i).preferredWidth = JBUI.scale(widths[i])
        }
    }
    private val jumpButton = JButton("Jump to Selected Snapshot").apply {
        isFocusable = false
    }

    private val schemaModel = object : DefaultTableModel(
        arrayOf("Field ID", "Logical Name", "Physical Name", "Type", "Nullable"),
        0,
    ) {
        override fun isCellEditable(row: Int, column: Int): Boolean = false
    }
    private val schemaTable = JBTable(schemaModel).apply {
        setDefaultRenderer(Any::class.java, LakehouseUiPalette.plainTextTableCellRenderer())
    }

    private val fromModel = DefaultComboBoxModel<SnapshotChoice>()
    private val toModel = DefaultComboBoxModel<SnapshotChoice>()
    private val fromCombo = JComboBox(fromModel).apply {
        renderer = LakehouseUiPalette.plainTextListCellRenderer()
    }
    private val toCombo = JComboBox(toModel).apply {
        renderer = LakehouseUiPalette.plainTextListCellRenderer()
    }
    private val computeDiffButton = JButton("Compute Diff").apply {
        font = font.deriveFont(Font.BOLD)
        isFocusable = false
    }

    private val diffSummaryLabel = JBLabel("Select two snapshots and click Compute Diff.").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
        LakehouseUiPalette.disableHtml(this)
    }
    private val diffModel = object : DefaultTableModel(
        arrayOf("Change", "Field ID", "Field Path", "Before", "After"),
        0,
    ) {
        override fun isCellEditable(row: Int, column: Int): Boolean = false
    }
    private val diffTable = JBTable(diffModel).apply {
        setDefaultRenderer(Any::class.java, LakehouseUiPalette.plainTextTableCellRenderer())
    }

    val startTrialButton: JButton = JButton("Start 30-Day Pro Trial").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        isFocusable = false
        addActionListener { onStartProTrial() }
    }

    private val diffCardLayout = CardLayout()
    private val diffContainer = JPanel(diffCardLayout)
    private var orderedSnapshots: List<SnapshotNode> = emptyList()
    private var isPro: Boolean = false

    init {
        border = JBUI.Borders.empty(6)

        val lineageCard = JPanel(BorderLayout(0, JBUI.scale(4))).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(6),
            )
            val hdr = JPanel(BorderLayout()).apply {
                isOpaque = false
                add(
                    JBLabel("Snapshot & Commit Lineage").apply {
                        font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
                    },
                    BorderLayout.WEST,
                )
                add(jumpButton, BorderLayout.EAST)
            }
            add(hdr, BorderLayout.NORTH)
            add(JBScrollPane(snapshotTable), BorderLayout.CENTER)
        }

        val schemaCard = JPanel(BorderLayout(0, JBUI.scale(4))).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(6),
            )
            add(
                JBLabel("Active Schema (Logical & Physical Mapping)").apply {
                    font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
                },
                BorderLayout.NORTH,
            )
            add(JBScrollPane(schemaTable), BorderLayout.CENTER)
        }

        val topSplit = JBSplitter(false, 0.58f).apply {
            firstComponent = lineageCard
            secondComponent = schemaCard
            dividerWidth = JBUI.scale(6)
            preferredSize = Dimension(JBUI.scale(800), JBUI.scale(240))
        }

        val proDiffView = JPanel(BorderLayout(0, JBUI.scale(6))).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(6),
            )
            val selectorBar = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(6), 2)).apply {
                isOpaque = false
                add(JBLabel("From:"))
                add(fromCombo)
                add(JBLabel("To:"))
                add(toCombo)
                add(computeDiffButton)
                add(Box.createHorizontalStrut(JBUI.scale(8)))
                add(diffSummaryLabel)
            }
            add(selectorBar, BorderLayout.NORTH)
            add(JBScrollPane(diffTable), BorderLayout.CENTER)
        }

        val freeDiffGate = JPanel().apply {
            layout = BoxLayout(this, BoxLayout.Y_AXIS)
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.PRO_ACCENT, 1, true),
                JBUI.Borders.empty(16),
            )
            val title = JBLabel("Snapshot & Schema Evolution Diff is a Pro Feature").apply {
                font = font.deriveFont(Font.BOLD, JBUI.scale(13).toFloat())
                foreground = LakehouseUiPalette.PRO_ACCENT
                alignmentX = LEFT_ALIGNMENT
            }
            val desc = JBLabel(
                "Compare any two snapshots or Delta versions to inspect exact added/removed files, byte & record deltas, and field-ID schema renames or type widening.",
            ).apply {
                foreground = LakehouseUiPalette.TEXT_MUTED
                border = JBUI.Borders.empty(6, 0, 10, 0)
                alignmentX = LEFT_ALIGNMENT
            }
            startTrialButton.alignmentX = LEFT_ALIGNMENT
            add(title)
            add(desc)
            add(startTrialButton)
        }

        diffContainer.add(proDiffView, "PRO")
        diffContainer.add(freeDiffGate, "GATE")

        val mainSplit = JBSplitter(true, 0.56f).apply {
            firstComponent = topSplit
            secondComponent = diffContainer
            dividerWidth = JBUI.scale(6)
        }
        add(mainSplit, BorderLayout.CENTER)

        jumpButton.addActionListener {
            val row = snapshotTable.selectedRow
            if (row >= 0 && row < orderedSnapshots.size) {
                onJumpToSnapshot(orderedSnapshots[row].id)
            }
        }
        snapshotTable.addMouseListener(
            object : MouseAdapter() {
                override fun mouseClicked(e: MouseEvent) {
                    if (e.clickCount == 2) {
                        val row = snapshotTable.selectedRow
                        if (row >= 0 && row < orderedSnapshots.size) {
                            onJumpToSnapshot(orderedSnapshots[row].id)
                        }
                    }
                }
            },
        )

        computeDiffButton.addActionListener {
            if (!isPro) return@addActionListener
            val fromSnap = (fromCombo.selectedItem as? SnapshotChoice)?.node ?: return@addActionListener
            val toSnap = (toCombo.selectedItem as? SnapshotChoice)?.node ?: return@addActionListener
            computeDiffButton.isEnabled = false
            diffSummaryLabel.text = "Computing diff v${fromSnap.id} -> v${toSnap.id}..."
            diffSummaryLabel.foreground = LakehouseUiPalette.TEXT_MUTED
            onComputeDiff(fromSnap.id, toSnap.id) { res ->
                computeDiffButton.isEnabled = isPro
                res.onSuccess { diff ->
                    showDiff(diff)
                }.onFailure { err ->
                    diffSummaryLabel.text = "Diff error: ${err.message ?: err::class.java.simpleName}"
                    diffSummaryLabel.foreground = if (err is com.lakehouselens.plugin.StaleResultException) {
                        LakehouseUiPalette.TEXT_MUTED
                    } else {
                        LakehouseUiPalette.colorForHealth(20)
                    }
                }
            }
        }
    }

    fun updateContext(bundle: LakehouseInspectionBundle, timeline: List<SnapshotNode>, isProActive: Boolean) {
        isPro = isProActive
        startTrialButton.isVisible = !isProActive
        diffCardLayout.show(diffContainer, if (isProActive) "PRO" else "GATE")

        orderedSnapshots = timeline.ifEmpty { bundle.state.snapshots }.reversed()
        snapshotModel.rowCount = 0
        for (node in orderedSnapshots) {
            val refsText = node.refs.joinToString(", ") { "${it.type.name.lowercase()}:${it.name}" }.ifBlank { "-" }
            val tsText = if (node.timestampMs > 0L) {
                UTC_FMT.format(Instant.ofEpochMilli(node.timestampMs))
            } else {
                "-"
            }
            snapshotModel.addRow(
                arrayOf<Any>(
                    node.id,
                    node.parentId?.toString() ?: "-",
                    node.operation,
                    refsText,
                    node.totalFiles?.toString() ?: "-",
                    node.totalBytes?.let { LakehouseUiPalette.formatBytes(it) } ?: "-",
                    tsText,
                ),
            )
        }
        val activeRow = orderedSnapshots.indexOfFirst { it.id == bundle.state.currentSnapshotId }
        if (activeRow >= 0) {
            snapshotTable.setRowSelectionInterval(activeRow, activeRow)
        }

        schemaModel.rowCount = 0
        val schema = bundle.state.currentSchema()
        if (schema != null) {
            appendSchemaRows(schema.fields, "")
        }

        val chrono = timeline.ifEmpty { bundle.state.snapshots }
        fromModel.removeAllElements()
        toModel.removeAllElements()
        for (node in chrono) {
            fromModel.addElement(SnapshotChoice(node))
            toModel.addElement(SnapshotChoice(node))
        }
        if (chrono.size >= 2) {
            fromCombo.selectedIndex = (chrono.size - 2).coerceAtLeast(0)
            toCombo.selectedIndex = chrono.size - 1
            computeDiffButton.isEnabled = isProActive
        } else if (chrono.size == 1) {
            fromCombo.selectedIndex = 0
            toCombo.selectedIndex = 0
            computeDiffButton.isEnabled = isProActive
        } else {
            computeDiffButton.isEnabled = false
        }
        revalidate()
        repaint()
    }

    fun showDiff(diff: SnapshotDiff) {
        val bytesPrefix = if (diff.bytesDelta >= 0) "+" else "-"
        val bytesText = bytesPrefix + LakehouseUiPalette.formatBytes(kotlin.math.abs(diff.bytesDelta))
        fun signed(n: Long): String = (if (n >= 0) "+" else "-") + String.format(Locale.US, "%,d", kotlin.math.abs(n))
        val recordsText = diff.recordsDelta?.let { signed(it) } ?: "n/a"
        val delText = signed(diff.deleteFilesDelta.toLong())
        diffSummaryLabel.foreground = LakehouseUiPalette.TEXT_PRIMARY
        diffSummaryLabel.text =
            "v${diff.fromSnapshotId} -> v${diff.toSnapshotId} · +${diff.filesAdded} / -${diff.filesRemoved} files · " +
            "Bytes: $bytesText · Records: $recordsText · Deletes: $delText · Schema changes: ${diff.schemaDiffs.size}"

        diffModel.rowCount = 0
        for (change in diff.schemaDiffs) {
            diffModel.addRow(
                arrayOf<Any>(
                    change.changeType.name,
                    change.fieldId?.toString() ?: "-",
                    change.fieldPath,
                    change.before ?: "-",
                    change.after ?: "-",
                ),
            )
        }
    }

    fun displayedDiffSummaryText(): String = diffSummaryLabel.text
    fun snapshotRowCount(): Int = snapshotModel.rowCount
    fun schemaRowCount(): Int = schemaModel.rowCount
    fun schemaDiffRowCount(): Int = diffModel.rowCount

    private fun appendSchemaRows(fields: List<SchemaField>, prefix: String) {
        for (field in fields) {
            val logical = if (prefix.isEmpty()) field.name else "$prefix.${field.name}"
            schemaModel.addRow(
                arrayOf<Any>(
                    field.id?.toString() ?: "-",
                    logical,
                    field.physicalName ?: "-",
                    field.typeString,
                    if (field.nullable) "nullable" else "required",
                ),
            )
            if (field.children.isNotEmpty()) {
                appendSchemaRows(field.children, logical)
            }
        }
    }

    companion object {
        private val UTC_FMT: DateTimeFormatter =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC)
    }
}
