package com.lakehouselens.plugin.ui

import com.intellij.openapi.application.ApplicationManager
import com.intellij.openapi.ide.CopyPasteManager
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPanel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.components.JBTextArea
import com.intellij.ui.components.JBTextField
import com.intellij.util.ui.JBUI
import com.lakehouselens.diagnostics.LakehouseInspectionBundle
import com.lakehouselens.diagnostics.MaintenancePlan
import com.lakehouselens.diagnostics.MaintenanceSqlGenerator
import com.lakehouselens.diagnostics.SqlEngineTarget
import com.lakehouselens.model.TableFormat
import java.awt.BorderLayout
import java.awt.FlowLayout
import java.awt.Font
import java.awt.Toolkit
import java.awt.datatransfer.StringSelection
import javax.swing.BorderFactory
import javax.swing.Box
import javax.swing.BoxLayout
import javax.swing.ButtonGroup
import javax.swing.JButton
import javax.swing.JPanel
import javax.swing.JToggleButton
import javax.swing.event.DocumentEvent
import javax.swing.event.DocumentListener

/**
 * Tab 5: Maintenance SQL Generator.
 *
 * - Free (`GENERIC_SQL_TEMPLATES`): Read-only generic safe templates with 168-hour retention
 *   guardrails (never `RETAIN 0 HOURS`).
 * - Pro (`PARAMETERIZED_MAINTENANCE_SQL`): Diagnosis-parameterized Spark SQL, Trino, and DuckDB
 *   commands targeting actual hot partitions, delete counts, and branch/tag retention notes.
 */
class MaintenanceSqlPanel(
    private val onStartProTrial: () -> Unit = {},
) : JBPanel<MaintenanceSqlPanel>(BorderLayout(0, JBUI.scale(8))) {

    private var selectedEngine: SqlEngineTarget = SqlEngineTarget.SPARK_SQL
    private var currentBundle: LakehouseInspectionBundle? = null
    private var isPro: Boolean = false
    private var suppressTableFieldEvents: Boolean = false

    private val engineButtons = LinkedHashMap<SqlEngineTarget, JToggleButton>()
    private val tableIdentifierField = JBTextField(26)
    private val copyAllButton = JButton("Copy All SQL").apply {
        isFocusable = false
    }
    private val copyStatusLabel = JBLabel("").apply {
        foreground = LakehouseUiPalette.TEXT_MUTED
        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        LakehouseUiPalette.disableHtml(this)
    }

    val startTrialButton: JButton = JButton("Start 30-Day Pro Trial").apply {
        font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        isFocusable = false
        addActionListener { onStartProTrial() }
    }
    private val proBanner = JPanel(BorderLayout(JBUI.scale(8), 0)).apply {
        background = LakehouseUiPalette.CARD_BG
        border = BorderFactory.createCompoundBorder(
            BorderFactory.createLineBorder(LakehouseUiPalette.PRO_ACCENT, 1, true),
            JBUI.Borders.empty(8),
        )
        val msg = JBLabel(
            "Free tier shows safe generic templates. Upgrade to Pro for diagnosis-parameterized commands targeting actual skewed partitions and active delete counts.",
        ).apply {
            foreground = LakehouseUiPalette.TEXT_PRIMARY
            font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        }
        add(msg, BorderLayout.CENTER)
        add(startTrialButton, BorderLayout.EAST)
    }

    private val cardsListPanel = JPanel().apply {
        layout = BoxLayout(this, BoxLayout.Y_AXIS)
        isOpaque = false
    }
    private val combinedSqlBuilder = StringBuilder()

    init {
        border = JBUI.Borders.empty(6)

        val controlsBar = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(6), JBUI.scale(2))).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(4, 8),
            )
            add(
                JBLabel("Engine:").apply {
                    font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
                },
            )
            val group = ButtonGroup()
            for (target in SqlEngineTarget.entries) {
                val label = when (target) {
                    SqlEngineTarget.SPARK_SQL -> "Spark SQL"
                    SqlEngineTarget.TRINO -> "Trino"
                    SqlEngineTarget.DUCKDB -> "DuckDB"
                }
                val btn = JToggleButton(label, target == selectedEngine).apply {
                    font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
                    isFocusable = false
                    addActionListener {
                        selectedEngine = target
                        renderPlans()
                    }
                }
                engineButtons[target] = btn
                group.add(btn)
                add(btn)
            }
            add(Box.createHorizontalStrut(JBUI.scale(10)))
            add(JBLabel("Catalog / Table ID:"))
            add(tableIdentifierField)
            add(copyAllButton)
            add(copyStatusLabel)
        }

        tableIdentifierField.document.addDocumentListener(
            object : DocumentListener {
                override fun insertUpdate(e: DocumentEvent?) = onTableIdentifierEdited()
                override fun removeUpdate(e: DocumentEvent?) = onTableIdentifierEdited()
                override fun changedUpdate(e: DocumentEvent?) = onTableIdentifierEdited()
            },
        )

        copyAllButton.addActionListener {
            val all = combinedSqlBuilder.toString().trim()
            if (all.isNotEmpty()) {
                copyText(all)
                copyStatusLabel.text = "Copied all commands to clipboard."
            }
        }

        val north = JPanel().apply {
            isOpaque = false
            layout = BoxLayout(this, BoxLayout.Y_AXIS)
            controlsBar.alignmentX = LEFT_ALIGNMENT
            proBanner.alignmentX = LEFT_ALIGNMENT
            add(controlsBar)
            add(Box.createVerticalStrut(JBUI.scale(6)))
            add(proBanner)
        }

        add(north, BorderLayout.NORTH)
        add(
            JBScrollPane(cardsListPanel).apply {
                border = BorderFactory.createEmptyBorder()
            },
            BorderLayout.CENTER,
        )
    }

    fun updateContext(bundle: LakehouseInspectionBundle, isProActive: Boolean) {
        currentBundle = bundle
        isPro = isProActive
        startTrialButton.isVisible = !isProActive
        proBanner.isVisible = !isProActive
        tableIdentifierField.isEnabled = isProActive

        suppressTableFieldEvents = true
        try {
            tableIdentifierField.text = if (isProActive) {
                bundle.state.tableId.ifBlank { "catalog.db.my_table" }
            } else {
                "<catalog.db.table_name>"
            }
        } finally {
            suppressTableFieldEvents = false
        }
        copyStatusLabel.text = ""
        renderPlans()
    }

    fun selectEngine(target: SqlEngineTarget) {
        selectedEngine = target
        engineButtons[target]?.isSelected = true
        renderPlans()
    }

    fun displayedSqlText(): String = combinedSqlBuilder.toString()

    private fun onTableIdentifierEdited() {
        if (!suppressTableFieldEvents && isPro) {
            renderPlans()
        }
    }

    private fun renderPlans() {
        cardsListPanel.removeAll()
        combinedSqlBuilder.setLength(0)

        val bundle = currentBundle
        if (bundle == null) {
            cardsListPanel.revalidate()
            cardsListPanel.repaint()
            return
        }

        val plans: List<MaintenancePlan> = if (isPro) {
            val tableId = tableIdentifierField.text.trim().ifBlank { bundle.state.tableId.ifBlank { "catalog.db.my_table" } }
            MaintenanceSqlGenerator.generate(
                state = bundle.state,
                report = bundle.healthReport,
                tableIdentifier = tableId,
                engine = selectedEngine,
            )
        } else {
            buildFreeGenericTemplates(bundle.state.format, selectedEngine)
        }

        if (plans.isEmpty()) {
            cardsListPanel.add(
                JBLabel("No maintenance actions recommended for the current layout and selected engine.").apply {
                    foreground = LakehouseUiPalette.TEXT_MUTED
                    border = JBUI.Borders.empty(12)
                },
            )
        } else {
            for (plan in plans) {
                if (combinedSqlBuilder.isNotEmpty()) combinedSqlBuilder.append("\n\n")
                combinedSqlBuilder.append(plan.sql)
                cardsListPanel.add(buildPlanCard(plan))
                cardsListPanel.add(Box.createVerticalStrut(JBUI.scale(8)))
            }
        }
        cardsListPanel.revalidate()
        cardsListPanel.repaint()
    }

    private fun buildPlanCard(plan: MaintenancePlan): JPanel {
        val card = JPanel(BorderLayout(0, JBUI.scale(6))).apply {
            background = LakehouseUiPalette.CARD_BG
            border = BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1, true),
                JBUI.Borders.empty(8),
            )
            alignmentX = LEFT_ALIGNMENT
        }

        val modeTag = if (plan.isDryRun) "[DRY RUN / READ-ONLY]" else "[MAINTENANCE WRITE]"
        val header = JPanel(BorderLayout()).apply {
            isOpaque = false
            add(
                JBLabel("${plan.title}  $modeTag").apply {
                    font = font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
                    foreground = if (plan.isDryRun) LakehouseUiPalette.colorForHealth(100) else LakehouseUiPalette.colorForHealth(65)
                    LakehouseUiPalette.disableHtml(this)
                },
                BorderLayout.WEST,
            )
            add(
                JButton("Copy SQL").apply {
                    font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
                    isFocusable = false
                    addActionListener {
                        copyText(plan.sql)
                        copyStatusLabel.text = "Copied '${plan.title}'."
                    }
                },
                BorderLayout.EAST,
            )
        }

        val sqlArea = JBTextArea(plan.sql).apply {
            isEditable = false
            font = JBUI.Fonts.create(Font.MONOSPACED, 12)
            background = LakehouseUiPalette.SURFACE_BG
            border = JBUI.Borders.empty(8, 10)
        }

        val warningsBox = JPanel().apply {
            isOpaque = false
            layout = BoxLayout(this, BoxLayout.Y_AXIS)
            for (w in plan.warnings) {
                add(
                    JBLabel("Note: $w").apply {
                        foreground = LakehouseUiPalette.TEXT_MUTED
                        font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
                        LakehouseUiPalette.disableHtml(this)
                    },
                )
            }
        }

        card.add(header, BorderLayout.NORTH)
        card.add(sqlArea, BorderLayout.CENTER)
        card.add(warningsBox, BorderLayout.SOUTH)
        return card
    }

    private fun buildFreeGenericTemplates(format: TableFormat, engine: SqlEngineTarget): List<MaintenancePlan> {
        val placeholder = "<table_name>"
        return when (format) {
            TableFormat.DELTA -> when (engine) {
                SqlEngineTarget.SPARK_SQL -> listOf(
                    MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Generic Delta OPTIMIZE Template (Free Tier)",
                        sql = "OPTIMIZE $placeholder;",
                        isDryRun = false,
                        warnings = listOf("Replace $placeholder with your catalog.schema.table identifier. Upgrade to Pro to target skewed partitions automatically."),
                    ),
                    MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Generic Delta VACUUM Dry-Run Template (168h Safe Retention)",
                        sql = "VACUUM $placeholder RETAIN 168 HOURS DRY RUN;",
                        isDryRun = true,
                        warnings = listOf("Safe 7-day retention floor; never use RETAIN 0 HOURS while readers or streaming jobs are active."),
                    ),
                )
                SqlEngineTarget.TRINO -> listOf(
                    MaintenancePlan(
                        engine = SqlEngineTarget.TRINO,
                        title = "Generic Trino Delta Optimize & Vacuum Templates (Free Tier)",
                        sql = "ALTER TABLE $placeholder EXECUTE optimize(file_size_threshold => '128MB');\nALTER TABLE $placeholder EXECUTE vacuum(retention_threshold => '7d');",
                        isDryRun = false,
                        warnings = listOf("Safe 7-day retention threshold; upgrade to Pro for diagnosis-parameterized commands."),
                    ),
                )
                SqlEngineTarget.DUCKDB -> listOf(
                    MaintenancePlan(
                        engine = SqlEngineTarget.DUCKDB,
                        title = "Generic DuckDB Delta Inspection Query (Free Tier)",
                        sql = "SELECT filename, size FROM delta_scan('$placeholder') LIMIT 100;",
                        isDryRun = true,
                        warnings = listOf("Read-only inspection template."),
                    ),
                )
            }
            TableFormat.ICEBERG -> when (engine) {
                SqlEngineTarget.SPARK_SQL -> listOf(
                    MaintenancePlan(
                        engine = SqlEngineTarget.SPARK_SQL,
                        title = "Generic Iceberg Compaction & Snapshot Expiration Templates (Free Tier)",
                        sql = "CALL system.rewrite_data_files(table => '$placeholder', strategy => 'binpack');\nCALL system.expire_snapshots(table => '$placeholder', older_than => TIMESTAMPADD(DAY, -7, current_timestamp()), retain_last => 5);",
                        isDryRun = false,
                        warnings = listOf("Preserves 7 days + last 5 snapshots safely. Upgrade to Pro for table-specific options and dry-run queries."),
                    ),
                )
                SqlEngineTarget.TRINO -> listOf(
                    MaintenancePlan(
                        engine = SqlEngineTarget.TRINO,
                        title = "Generic Trino Iceberg Optimize & Expire Templates (Free Tier)",
                        sql = "ALTER TABLE $placeholder EXECUTE optimize(file_size_threshold => '128MB');\nALTER TABLE $placeholder EXECUTE expire_snapshots(retention_threshold => '7d');",
                        isDryRun = false,
                        warnings = listOf("Safe 7-day retention floor."),
                    ),
                )
                SqlEngineTarget.DUCKDB -> listOf(
                    MaintenancePlan(
                        engine = SqlEngineTarget.DUCKDB,
                        title = "Generic DuckDB Iceberg Metadata Audit Query (Free Tier)",
                        sql = "SELECT file_path, file_size_in_bytes, record_count FROM iceberg_metadata('$placeholder') ORDER BY file_size_in_bytes ASC LIMIT 100;",
                        isDryRun = true,
                        warnings = listOf("Read-only metadata audit query."),
                    ),
                )
            }
        }
    }

    private fun copyText(text: String) {
        val selection = StringSelection(text)
        if (ApplicationManager.getApplication() != null) {
            CopyPasteManager.getInstance().setContents(selection)
        } else {
            runCatching { Toolkit.getDefaultToolkit().systemClipboard.setContents(selection, null) }
        }
    }
}
