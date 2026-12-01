package com.lakehouselens.plugin.ui

import com.intellij.openapi.Disposable
import com.intellij.openapi.fileChooser.FileChooser
import com.intellij.openapi.fileChooser.FileChooserDescriptorFactory
import com.intellij.openapi.project.DumbAware
import com.intellij.openapi.project.Project
import com.intellij.openapi.util.Disposer
import com.intellij.openapi.wm.ToolWindow
import com.intellij.openapi.wm.ToolWindowFactory
import com.intellij.ui.components.JBCheckBox
import com.intellij.ui.components.JBLabel
import com.intellij.ui.components.JBPanel
import com.intellij.ui.components.JBScrollPane
import com.intellij.ui.components.JBTabbedPane
import com.intellij.ui.components.JBTextArea
import com.intellij.ui.content.ContentFactory
import com.intellij.ui.table.JBTable
import com.intellij.util.ui.JBUI
import com.lakehouselens.diagnostics.LakehouseInspectionBundle
import com.lakehouselens.model.SizeBucket
import com.lakehouselens.plugin.InspectionUiState
import com.lakehouselens.plugin.LakehouseProjectService
import com.lakehouselens.plugin.LicenseGate
import java.awt.BorderLayout
import java.awt.CardLayout
import java.awt.Component
import java.awt.FlowLayout
import java.awt.Font
import java.nio.file.Path
import java.util.Locale
import javax.swing.BorderFactory
import javax.swing.Box
import javax.swing.BoxLayout
import javax.swing.ButtonGroup
import javax.swing.JButton
import javax.swing.JPanel
import javax.swing.JToggleButton
import javax.swing.table.DefaultTableModel

/**
 * Lakehouse Lens Tool Window Factory (Phase 2B Slice 2):
 * - Header bar with tier badge, Open Local Table, Connect Remote (S3 / R2), 1-click Demo, Clear Cache
 * - Empty welcome onboarding card
 * - Tab 1: Time-Scrub File-Layout Heatmap (Graphics2D exact & density-matrix modes + full history scrub)
 * - Tab 2: Overview, Findings & Partition Skew table
 * - Tab 3: Live Offline Data-Skipping Simulator
 * - Tab 4: Snapshot Lineage & Schema/File Diff
 * - Tab 5: Maintenance SQL Generator
 */
class LakehouseToolWindowFactory : ToolWindowFactory, DumbAware {

    override fun createToolWindowContent(project: Project, toolWindow: ToolWindow) {
        val service = LakehouseProjectService.getInstance(project)
        val initialLicense = LicenseGate.currentStatus()

        val root = JBPanel<JBPanel<*>>(BorderLayout()).apply {
            border = JBUI.Borders.empty(6)
        }

        // Top toolbar
        val headerLeft = JBPanel<JBPanel<*>>(FlowLayout(FlowLayout.LEFT, JBUI.scale(8), JBUI.scale(2)))
        val tierBadge = JBLabel(
            when {
                initialLicense.isProActive && initialLicense.isEvaluation -> "[PRO TRIAL]"
                initialLicense.isProActive -> "[PRO]"
                else -> "[FREE]"
            },
        ).apply {
            font = font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
            foreground = if (initialLicense.isProActive) LakehouseUiPalette.colorForHealth(100) else LakehouseUiPalette.PRO_ACCENT
            isVisible = !initialLicense.isFreeEdition
        }
        val openLocalButton = JButton("Open Local Table...").apply {
            addActionListener {
                val descriptor = FileChooserDescriptorFactory.createSingleFolderDescriptor().apply {
                    title = "Select Iceberg or Delta Table Root Folder"
                }
                val selected = FileChooser.chooseFile(descriptor, project, null)
                if (selected != null) {
                    service.inspectLocalTable(Path.of(selected.path))
                }
            }
        }
        val connectRemoteButton = JButton("Connect Remote (S3 / R2)...").apply {
            toolTipText = "Inspect Delta or Iceberg tables stored on AWS S3, Cloudflare R2, SeaweedFS, Ceph, or MinIO."
            addActionListener { RemoteConnectionDialog(project, service).show() }
        }
        val loadDemoButton = JButton("Load Demo Lakehouse").apply {
            font = font.deriveFont(Font.BOLD)
            toolTipText = "Generate & inspect a 10-version Delta Lake ecommerce_orders table with healthy start, small-file + DV storm, and compaction."
            addActionListener { service.loadDemoLakehouse() }
        }
        val clearCacheButton = JButton("Clear Cache").apply {
            addActionListener { service.clearMetadataCache() }
        }
        val tableHeaderLabel = JBLabel("").apply {
            foreground = LakehouseUiPalette.TEXT_MUTED
            font = font.deriveFont(Font.PLAIN, JBUI.scale(12).toFloat())
            LakehouseUiPalette.disableHtml(this)
        }
        headerLeft.add(tierBadge)
        headerLeft.add(openLocalButton)
        headerLeft.add(connectRemoteButton)
        headerLeft.add(loadDemoButton)
        headerLeft.add(clearCacheButton)
        headerLeft.add(tableHeaderLabel)

        // Card-switched body
        val cards = CardLayout()
        val bodyPanel = JPanel(cards)

        // Card 1: Onboarding Welcome view
        val welcomePanel = JPanel().apply {
            layout = BoxLayout(this, BoxLayout.Y_AXIS)
            background = LakehouseUiPalette.SURFACE_BG
            border = JBUI.Borders.empty(24)

            fun textLine(text: String, bold: Boolean = false, muted: Boolean = false, topGap: Int = 0): JBLabel =
                JBLabel(text).apply {
                    if (bold) font = font.deriveFont(Font.BOLD)
                    if (muted) foreground = LakehouseUiPalette.TEXT_MUTED
                    border = JBUI.Borders.empty(topGap, 0, 2, 0)
                    alignmentX = Component.LEFT_ALIGNMENT
                    LakehouseUiPalette.disableHtml(this)
                }

            val h1 = textLine("Inspect Apache Iceberg & Delta Lake tables — no cluster needed").apply {
                font = font.deriveFont(Font.BOLD, JBUI.scale(15).toFloat())
            }
            val btnRow = JPanel(FlowLayout(FlowLayout.LEFT, 0, 0)).apply {
                isOpaque = false
                alignmentX = Component.LEFT_ALIGNMENT
                border = JBUI.Borders.emptyTop(14)
                add(
                    JButton("Load Demo Lakehouse (10 Snapshots)").apply {
                        font = font.deriveFont(Font.BOLD)
                        addActionListener { service.loadDemoLakehouse() }
                    },
                )
            }
            add(h1)
            add(textLine("See which partitions are full of tiny files, what a compaction would touch, and what changed between versions.", muted = true, topGap = 4))
            add(textLine("Get started", bold = true, topGap = 14))
            add(textLine("1.  Click \"Load Demo Lakehouse\" to explore a sample table with 10 versions."))
            add(textLine("2.  Or click \"Open Local Table...\" and choose a table folder (it holds _delta_log for Delta, or metadata for Iceberg)."))
            add(textLine("3.  Or click \"Connect Remote...\" for S3, R2, MinIO and other S3-compatible storage."))
            add(textLine("Reading the heatmap", bold = true, topGap = 14))
            add(textLine("Each tile is one data file, and each row is a partition. A wall of red tiles means small-file bloat."))
            add(textLine("Colour shows file size: red < 1 MB, orange 1-16 MB, teal 16-64 MB, green 64-256 MB, blue > 256 MB."))
            add(textLine("Hatched tiles carry deletion vectors or delete files. Drag the slider or press Play to move through versions."))
            add(btnRow)
        }

        // Card 2: Status message (Loading / Failed / Cancelled)
        val statusTextArea = JBTextArea().apply {
            isEditable = false
            font = JBUI.Fonts.create(Font.MONOSPACED, 12)
            border = JBUI.Borders.empty(8, 10)
        }

        // Card 3: Interactive Ready Workspace (Tabs)
        val defaultTileHint = "Each tile is one data file (colour = size, hatched = has deletes/DVs). Click a tile for details."
        val selectedFileLabel = JBLabel(defaultTileHint).apply {
            foreground = LakehouseUiPalette.TEXT_MUTED
            font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
            border = JBUI.Borders.empty(3, 8)
            LakehouseUiPalette.disableHtml(this)
        }
        val heatmapPanel = FileLayoutHeatmapPanel { tile ->
            selectedFileLabel.text = if (tile != null) {
                val dvNote = if (tile.deleteOverlayCount > 0) " · Deletes/DVs: ${tile.deleteOverlayCount}" else ""
                "Selected: ${tile.path} · Partition [${tile.partitionDisplay}] · ${LakehouseUiPalette.formatBytes(tile.sizeBytes)} [${tile.sizeBucket.label}]$dvNote"
            } else {
                defaultTileHint
            }
        }
        val healthStrip = HealthSummaryStrip {
            LicenseGate.requestLicense(project = project)
        }
        val scrubBar = TimeScrubControlsBar { snapId ->
            service.scrubToSnapshot(snapId)
        }

        // Filter/legend bar
        var activeBucketFilter: SizeBucket? = null
        var activeDeletesOnly = false
        val renderModeLabel = JBLabel("").apply {
            foreground = LakehouseUiPalette.TEXT_MUTED
            font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        }
        val filterBar = JPanel(FlowLayout(FlowLayout.LEFT, JBUI.scale(4), JBUI.scale(2))).apply {
            isOpaque = false
            val group = ButtonGroup()
            val allBtn = JToggleButton("All", true).apply {
                font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
                addActionListener {
                    activeBucketFilter = null
                    heatmapPanel.setFilters(null, activeDeletesOnly)
                }
            }
            group.add(allBtn)
            add(allBtn)
            for (bucket in SizeBucket.entries) {
                val bBtn = JToggleButton(bucket.label).apply {
                    toolTipText = "Show only data files in the ${bucket.label} range"
                    font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
                    foreground = LakehouseUiPalette.colorForBucket(bucket)
                    addActionListener {
                        activeBucketFilter = bucket
                        heatmapPanel.setFilters(bucket, activeDeletesOnly)
                    }
                }
                group.add(bBtn)
                add(bBtn)
            }
            val delCheck = JBCheckBox("Deletes / DVs Only").apply {
                font = font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
                addActionListener {
                    activeDeletesOnly = isSelected
                    heatmapPanel.setFilters(activeBucketFilter, isSelected)
                }
            }
            add(delCheck)
            add(Box.createHorizontalStrut(JBUI.scale(10)))
            add(renderModeLabel)
        }

        val heatmapTab = JPanel(BorderLayout()).apply {
            val topArea = JPanel().apply {
                isOpaque = false
                layout = BoxLayout(this, BoxLayout.Y_AXIS)
                add(healthStrip)
                add(filterBar)
            }
            val bottomArea = JPanel(BorderLayout()).apply {
                add(selectedFileLabel, BorderLayout.NORTH)
                add(scrubBar, BorderLayout.SOUTH)
            }
            add(topArea, BorderLayout.NORTH)
            add(
                JBScrollPane(heatmapPanel).apply {
                    border = BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1)
                },
                BorderLayout.CENTER,
            )
            add(bottomArea, BorderLayout.SOUTH)
        }

        val overviewArea = JBTextArea().apply {
            isEditable = false
            font = JBUI.Fonts.create(Font.MONOSPACED, 12)
            border = JBUI.Borders.empty(8, 10)
        }
        val skewTableModel = object : DefaultTableModel(
            arrayOf("Partition", "Spec ID", "Files", "Total Size", "Small (<16MB)", "Deletes", "Skew"),
            0,
        ) {
            override fun isCellEditable(row: Int, column: Int): Boolean = false
        }
        val skewTable = JBTable(skewTableModel).apply {
            setDefaultRenderer(Any::class.java, LakehouseUiPalette.plainTextTableCellRenderer())
        }
        val overviewTab = JPanel(BorderLayout(0, JBUI.scale(8))).apply {
            border = JBUI.Borders.empty(6)
            add(
                JBScrollPane(overviewArea).apply {
                    border = BorderFactory.createLineBorder(LakehouseUiPalette.CARD_BORDER, 1)
                },
                BorderLayout.CENTER,
            )
            add(
                JBScrollPane(skewTable).apply {
                    preferredSize = java.awt.Dimension(JBUI.scale(600), JBUI.scale(180))
                },
                BorderLayout.SOUTH,
            )
        }

        val dataSkippingPanel = DataSkippingSimulatorPanel(
            onSimulate = { sql, onDone ->
                service.simulatePruningAsync(sql, onDone)
            },
            onStartProTrial = { LicenseGate.requestLicense(project = project) },
        )
        val lineageDiffPanel = SnapshotLineageDiffPanel(
            onJumpToSnapshot = { snapId -> service.scrubToSnapshot(snapId) },
            onComputeDiff = { fromId, toId, onDone ->
                service.computeSnapshotDiffAsync(fromId, toId, onDone)
            },
            onStartProTrial = { LicenseGate.requestLicense(project = project) },
        )
        val maintenanceSqlPanel = MaintenanceSqlPanel(
            onStartProTrial = { LicenseGate.requestLicense(project = project) },
        )

        val tabs = JBTabbedPane().apply {
            addTab("Time-Scrub Heatmap", heatmapTab)
            addTab("Overview & Findings", overviewTab)
            addTab("Data-Skipping Simulator", dataSkippingPanel)
            addTab("Lineage & Diff", lineageDiffPanel)
            addTab("Maintenance SQL", maintenanceSqlPanel)
            setToolTipTextAt(0, "File layout: one tile per data file, coloured by size. Use the slider to move through table versions.")
            setToolTipTextAt(1, "Table summary, health findings, and a per-partition breakdown.")
            setToolTipTextAt(2, "Type a SQL WHERE clause to see which files would be scanned vs. skipped, without running a query.")
            setToolTipTextAt(3, "Version history, schema, and a diff of files, bytes and columns between any two versions.")
            setToolTipTextAt(4, "Copy-ready OPTIMIZE / VACUUM / rewrite_data_files SQL for the partitions that need it. Nothing is run for you.")
        }

        bodyPanel.add(welcomePanel, "WELCOME")
        bodyPanel.add(JBScrollPane(statusTextArea), "STATUS")
        bodyPanel.add(tabs, "READY")

        root.add(headerLeft, BorderLayout.NORTH)
        root.add(bodyPanel, BorderLayout.CENTER)

        val unsubscribe = service.addListener { uiState ->
            when (uiState) {
                InspectionUiState.Idle -> {
                    scrubBar.stopPlayback()
                    tableHeaderLabel.text = ""
                    cards.show(bodyPanel, "WELCOME")
                }
                is InspectionUiState.Loading -> {
                    scrubBar.stopPlayback()
                    tableHeaderLabel.text = "Loading ${uiState.targetLabel}..."
                    statusTextArea.text = "Inspecting ${uiState.targetLabel}..."
                    cards.show(bodyPanel, "STATUS")
                }
                is InspectionUiState.Cancelled -> {
                    scrubBar.stopPlayback()
                    tableHeaderLabel.text = "Cancelled"
                    statusTextArea.text = "Cancelled inspection of ${uiState.targetLabel}."
                    cards.show(bodyPanel, "STATUS")
                }
                is InspectionUiState.Failed -> {
                    scrubBar.stopPlayback()
                    tableHeaderLabel.text = "Failed"
                    statusTextArea.text = "ERROR: ${uiState.message}"
                    cards.show(bodyPanel, "STATUS")
                }
                is InspectionUiState.Ready -> {
                    val bundle = uiState.bundle
                    val s = bundle.state
                    val h = bundle.healthReport
                    val isPro = uiState.license.isProActive
                    tierBadge.isVisible = !uiState.license.isFreeEdition
                    tierBadge.text = when {
                        isPro && uiState.license.isEvaluation -> "[PRO TRIAL]"
                        isPro -> "[PRO]"
                        else -> "[FREE]"
                    }
                    tierBadge.foreground = if (isPro) LakehouseUiPalette.colorForHealth(100) else LakehouseUiPalette.PRO_ACCENT
                    tableHeaderLabel.text = "${s.tableId} [${s.format}] · ${s.resolutionMethod}"
                    renderModeLabel.text = if (bundle.heatmapFrame.isDensityMode) {
                        "Render: Density Matrix (${LakehouseUiPalette.formatCompactCount(bundle.heatmapFrame.totalFiles)} files)"
                    } else {
                        "Render: Exact Tiles (${bundle.heatmapFrame.items.size} file(s))"
                    }
                    healthStrip.update(h, isPro)
                    heatmapPanel.setFrame(bundle.heatmapFrame)
                    scrubBar.updateTimeline(
                        timeline = uiState.timelineSnapshots,
                        activeSnapshotId = s.currentSnapshotId,
                        activeFiles = s.files.totalObservedDataFiles,
                        activeBytes = s.files.totalObservedDataBytes,
                        healthScore = h.healthScore,
                        isScrubbing = uiState.isScrubbing,
                    )
                    overviewArea.text = formatOverviewText(bundle, uiState)
                    overviewArea.caretPosition = 0
                    updateSkewTable(skewTableModel, bundle)
                    dataSkippingPanel.updateContext(bundle, isPro)
                    lineageDiffPanel.updateContext(bundle, uiState.timelineSnapshots, isPro)
                    maintenanceSqlPanel.updateContext(bundle, isPro)
                    cards.show(bodyPanel, "READY")
                }
            }
        }

        val content = ContentFactory.getInstance().createContent(root, "", false)
        Disposer.register(content, scrubBar)
        Disposer.register(content, Disposable { unsubscribe() })
        toolWindow.contentManager.addContent(content)
    }

    private fun updateSkewTable(model: DefaultTableModel, bundle: LakehouseInspectionBundle) {
        model.rowCount = 0
        for (entry in bundle.healthReport.partitionSkewTopN) {
            model.addRow(
                arrayOf<Any>(
                    entry.partitionDisplay,
                    entry.specId,
                    entry.fileCount,
                    LakehouseUiPalette.formatBytes(entry.totalBytes),
                    entry.smallFileCount,
                    entry.deleteCount,
                    String.format(Locale.US, "%.2fx", entry.skewRatio),
                ),
            )
        }
    }

    private fun formatOverviewText(bundle: LakehouseInspectionBundle, uiState: InspectionUiState.Ready): String {
        val s = bundle.state
        val h = bundle.healthReport
        return buildString {
            appendLine("Table: ${s.tableId} [${s.format}]")
            appendLine("Root: ${s.rootLocation}")
            val resolvedVia = s.resolutionMethod.name.lowercase(Locale.US).replace('_', ' ')
            appendLine("Resolved via: $resolvedVia${if (s.isHeuristicResolution) " (best-effort match)" else ""}")
            appendLine("Metadata path: ${s.resolvedMetadataPath}")
            appendLine("Active Snapshot/Version: ${s.currentSnapshotId} (${uiState.timelineSnapshots.size} total snapshot(s))")
            appendLine("Schemas: ${s.schemas.size} | Refs: ${s.refs.size}")
            appendLine("Data Files: ${s.files.totalObservedDataFiles} | Bytes: ${LakehouseUiPalette.formatBytes(s.files.totalObservedDataBytes)} (${s.files.totalObservedDataBytes} B) | Records: ${s.files.knownRecordsOrNull?.let { String.format(Locale.US, "%,d", it) } ?: "n/a (row counts not available in metadata)"}")
            appendLine("Health Score: ${h.healthScore}/100 (${h.formatAwareMode}) | Small File Ratio: ${String.format(Locale.US, "%.1f%%", h.smallFileRatio * 100.0)}")
            h.scaleNote?.let { appendLine("Scale Note: $it") }
            if (uiState.license.isProActive) {
                val totalUsd = h.costEstimate.monthlyExtraS3GetUsd + h.costEstimate.monthlyExtraScanUsd
                appendLine(
                    String.format(
                        Locale.US,
                        "FinOps Estimated Monthly Waste: \$%.2f/mo (S3 GET: \$%.2f, Scan: \$%.2f)",
                        totalUsd,
                        h.costEstimate.monthlyExtraS3GetUsd,
                        h.costEstimate.monthlyExtraScanUsd,
                    ),
                )
            } else {
                appendLine("FinOps Monthly Dollar Estimate: Locked in Free tier (Pro feature)")
            }
            appendLine(if (uiState.license.isFreeEdition) "Edition: ${uiState.license.detail}" else "License: ${uiState.license.detail}")
            if (s.warnings.isNotEmpty()) {
                appendLine("Warnings:")
                s.warnings.forEach { appendLine("  - $it") }
            }
            if (h.findings.isNotEmpty()) {
                appendLine("Findings:")
                h.findings.forEach { appendLine("  - [${it.severity}] ${it.title} (${it.metricValue}): ${it.detail}") }
            }
        }
    }
}
