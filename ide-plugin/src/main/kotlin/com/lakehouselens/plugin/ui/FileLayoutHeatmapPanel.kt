package com.lakehouselens.plugin.ui

import com.intellij.util.ui.JBUI
import com.lakehouselens.model.HeatmapDensityCell
import com.lakehouselens.model.HeatmapFrame
import com.lakehouselens.model.HeatmapItem
import com.lakehouselens.model.SizeBucket
import java.awt.BasicStroke
import java.awt.Color
import java.awt.Dimension
import java.awt.Font
import java.awt.Graphics
import java.awt.Graphics2D
import java.awt.Rectangle
import java.awt.RenderingHints
import java.awt.event.MouseAdapter
import java.awt.event.MouseEvent
import javax.swing.JComponent
import javax.swing.JViewport
import javax.swing.Scrollable
import javax.swing.ToolTipManager
import kotlin.math.ceil
import kotlin.math.ln
import kotlin.math.max
import kotlin.math.min
import kotlin.math.pow

/**
 * Custom Graphics2D Time-Scrub File-Layout Heatmap supporting:
 * - Exact file-rectangle rendering (<= 5,000 files) grouped by partition, scaled smoothly
 *   so tiny small-file clusters remain clickable beside large 256 MB blocks, with diagonal
 *   hatches and `DV` badges on files carrying delete-file / deletion-vector overlays.
 * - Automatic `Partition x SizeBucket` density-matrix mode (> 5,000 files) displaying exact
 *   counts, bytes, and delete badges across multi-hundred-thousand-file tables at 60fps.
 */
class FileLayoutHeatmapPanel(
    private val onTileSelected: (HeatmapItem?) -> Unit = {},
) : JComponent(), Scrollable {

    private data class PartitionGroupLayout(
        val partitionDisplay: String,
        val headerBounds: Rectangle,
        val containerBounds: Rectangle,
        val summaryText: String,
        val hasDeletes: Boolean,
        val tiles: List<RenderedTile>,
    )

    private data class RenderedTile(
        val bounds: Rectangle,
        val item: HeatmapItem,
    )

    private data class RenderedDensityCell(
        val bounds: Rectangle,
        val cell: HeatmapDensityCell,
    )

    private data class DensityMatrixLayout(
        val labelWidth: Int,
        val colWidths: List<Int>,
        val rowPartitions: List<String>,
        val rowTops: List<Int>,
        val rowHeight: Int,
        val cells: List<RenderedDensityCell>,
        val maxCellFiles: Long,
        val totalHeight: Int,
    )

    private var frame: HeatmapFrame? = null
    private var bucketFilter: SizeBucket? = null
    private var deletesOnlyFilter: Boolean = false

    private var exactGroups: List<PartitionGroupLayout> = emptyList()
    private var densityLayout: DensityMatrixLayout? = null
    private var computedForWidth: Int = -1
    private var computedTotalHeight: Int = JBUI.scale(260)

    private var hoveredItem: HeatmapItem? = null
    private var selectedItem: HeatmapItem? = null
    private var hoveredDensityCell: HeatmapDensityCell? = null

    init {
        isOpaque = true
        ToolTipManager.sharedInstance().registerComponent(this)
        val mouseHandler = object : MouseAdapter() {
            override fun mouseMoved(e: MouseEvent) {
                updateHover(e.x, e.y)
            }

            override fun mouseExited(e: MouseEvent) {
                if (hoveredItem != null || hoveredDensityCell != null) {
                    hoveredItem = null
                    hoveredDensityCell = null
                    repaint()
                }
            }

            override fun mouseClicked(e: MouseEvent) {
                val hit = hitTest(e.x, e.y)
                selectedItem = hit
                onTileSelected(hit)
                repaint()
            }
        }
        addMouseListener(mouseHandler)
        addMouseMotionListener(mouseHandler)
    }

    fun setFrame(newFrame: HeatmapFrame?) {
        this.frame = newFrame
        this.hoveredItem = null
        this.selectedItem = null
        this.hoveredDensityCell = null
        this.computedForWidth = -1
        revalidate()
        repaint()
    }

    fun setFilters(bucket: SizeBucket?, deletesOnly: Boolean) {
        if (bucketFilter == bucket && deletesOnlyFilter == deletesOnly) return
        this.bucketFilter = bucket
        this.deletesOnlyFilter = deletesOnly
        this.hoveredItem = null
        this.hoveredDensityCell = null
        this.computedForWidth = -1
        revalidate()
        repaint()
    }

    fun currentFrame(): HeatmapFrame? = frame

    fun selectedTile(): HeatmapItem? = selectedItem

    fun hitTest(x: Int, y: Int): HeatmapItem? {
        ensureLayout()
        for (group in exactGroups) {
            if (!group.containerBounds.contains(x, y)) continue
            for (tile in group.tiles) {
                if (tile.bounds.contains(x, y)) {
                    return tile.item
                }
            }
        }
        return null
    }

    private fun densityHitTest(x: Int, y: Int): HeatmapDensityCell? {
        ensureLayout()
        val matrix = densityLayout ?: return null
        for (rc in matrix.cells) {
            if (rc.bounds.contains(x, y)) return rc.cell
        }
        return null
    }

    internal fun renderedTileCount(): Int {
        ensureLayout()
        return exactGroups.sumOf { it.tiles.size }
    }

    internal fun renderedDensityCellCount(): Int {
        ensureLayout()
        return densityLayout?.cells?.size ?: 0
    }

    internal fun firstTileCenter(): java.awt.Point? {
        ensureLayout()
        val first = exactGroups.firstOrNull()?.tiles?.firstOrNull() ?: return null
        return java.awt.Point(first.bounds.x + first.bounds.width / 2, first.bounds.y + first.bounds.height / 2)
    }

    private fun updateHover(x: Int, y: Int) {
        val current = frame ?: return
        if (current.isDensityMode) {
            val hitCell = densityHitTest(x, y)
            if (hitCell != hoveredDensityCell) {
                hoveredDensityCell = hitCell
                hoveredItem = null
                repaint()
            }
        } else {
            val hitTile = hitTest(x, y)
            if (hitTile != hoveredItem) {
                hoveredItem = hitTile
                hoveredDensityCell = null
                repaint()
            }
        }
    }

    override fun getToolTipText(event: MouseEvent): String? {
        val current = frame ?: return null
        if (current.isDensityMode) {
            val cell = densityHitTest(event.x, event.y) ?: return null
            val delSuffix = if (cell.deleteCount > 0L) " | Deletes in partition: ${cell.deleteCount}" else ""
            return "<html><b>${escapeHtml(cell.partitionDisplay)}</b><br>" +
                "Bucket: ${escapeHtml(cell.sizeBucket.label)}<br>" +
                "Files: ${cell.fileCount} (${LakehouseUiPalette.formatBytes(cell.totalBytes)})$delSuffix</html>"
        }
        val item = hitTest(event.x, event.y) ?: return null
        val delText = if (item.deleteOverlayCount > 0) " | Deletes/DVs: ${item.deleteOverlayCount}" else ""
        return "<html><b>${escapeHtml(item.path)}</b><br>" +
            "Partition: ${escapeHtml(item.partitionDisplay)}<br>" +
            "Size: ${LakehouseUiPalette.formatBytes(item.sizeBytes)} [${escapeHtml(item.sizeBucket.label)}]$delText</html>"
    }

    internal companion object {
        /**
         * Paths and partition values come from the table being inspected (untrusted). Swing's HTML
         * renderer interprets markup and can fetch remote resources, so every interpolated value
         * must be escaped before it goes into a tooltip.
         */
        fun escapeHtml(raw: String): String {
            val sb = StringBuilder(raw.length + 16)
            for (ch in raw) {
                when (ch) {
                    '&' -> sb.append("&amp;")
                    '<' -> sb.append("&lt;")
                    '>' -> sb.append("&gt;")
                    '"' -> sb.append("&quot;")
                    '\'' -> sb.append("&#39;")
                    else -> sb.append(ch)
                }
            }
            return sb.toString()
        }
    }

    override fun getPreferredSize(): Dimension {
        val availWidth = effectiveWidth()
        if (availWidth != computedForWidth) {
            recomputeLayout(availWidth)
        }
        return Dimension(availWidth, max(JBUI.scale(220), computedTotalHeight))
    }

    override fun invalidate() {
        super.invalidate()
        computedForWidth = -1
    }

    override fun paintComponent(g: Graphics) {
        val g2 = g.create() as Graphics2D
        try {
            g2.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON)
            g2.setRenderingHint(RenderingHints.KEY_TEXT_ANTIALIASING, RenderingHints.VALUE_TEXT_ANTIALIAS_ON)

            g2.color = LakehouseUiPalette.SURFACE_BG
            g2.fillRect(0, 0, width, height)

            val current = frame
            if (current == null) {
                drawCenteredMessage(g2, "Load Demo Lakehouse or open a local Iceberg / Delta table to visualize its file layout.")
                return
            }

            ensureLayout()

            if (current.isDensityMode) {
                paintDensityMatrix(g2, current)
            } else {
                paintExactGroups(g2)
            }
        } finally {
            g2.dispose()
        }
    }

    private fun paintExactGroups(g2: Graphics2D) {
        if (exactGroups.isEmpty()) {
            drawCenteredMessage(g2, "No files match the active size/delete filter.")
            return
        }

        val headerFont = g2.font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
        val dvFont = g2.font.deriveFont(Font.BOLD, JBUI.scale(9).toFloat())

        for (group in exactGroups) {
            // Partition card background & border
            g2.color = LakehouseUiPalette.CARD_BG
            g2.fillRoundRect(
                group.containerBounds.x,
                group.containerBounds.y,
                group.containerBounds.width,
                group.containerBounds.height,
                JBUI.scale(8),
                JBUI.scale(8),
            )
            g2.color = LakehouseUiPalette.CARD_BORDER
            g2.stroke = BasicStroke(1f)
            g2.drawRoundRect(
                group.containerBounds.x,
                group.containerBounds.y,
                group.containerBounds.width,
                group.containerBounds.height,
                JBUI.scale(8),
                JBUI.scale(8),
            )

            // Partition header text + delete indicator
            g2.font = headerFont
            g2.color = LakehouseUiPalette.TEXT_PRIMARY
            val fm = g2.fontMetrics
            val textY = group.headerBounds.y + ((group.headerBounds.height + fm.ascent - fm.descent) / 2)
            g2.drawString(group.partitionDisplay, group.headerBounds.x + JBUI.scale(8), textY)

            val partW = fm.stringWidth(group.partitionDisplay)
            g2.color = if (group.hasDeletes) LakehouseUiPalette.DELETE_BADGE_COLOR else LakehouseUiPalette.TEXT_MUTED
            g2.font = g2.font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
            g2.drawString(group.summaryText, group.headerBounds.x + JBUI.scale(16) + partW, textY)

            // Individual data file blocks
            for (tile in group.tiles) {
                val r = tile.bounds
                val baseColor = LakehouseUiPalette.colorForBucket(tile.item.sizeBucket)
                g2.color = baseColor
                g2.fillRoundRect(r.x, r.y, r.width, r.height, JBUI.scale(4), JBUI.scale(4))

                if (tile.item.deleteOverlayCount > 0) {
                    val prevClip = g2.clip
                    g2.clipRect(r.x, r.y, r.width, r.height)
                    g2.color = Color(255, 255, 255, 110)
                    g2.stroke = BasicStroke(1.3f)
                    var d = -r.height
                    while (d < r.width) {
                        g2.drawLine(r.x + d, r.y + r.height, r.x + d + r.height, r.y)
                        d += JBUI.scale(6)
                    }
                    g2.clip = prevClip

                    if (r.width >= JBUI.scale(22)) {
                        g2.font = dvFont
                        g2.color = Color(255, 255, 255, 235)
                        g2.drawString("DV", r.x + JBUI.scale(3), r.y + r.height - JBUI.scale(4))
                    } else {
                        g2.color = LakehouseUiPalette.DELETE_BADGE_COLOR
                        g2.fillOval(r.x + r.width - JBUI.scale(5), r.y + JBUI.scale(2), JBUI.scale(4), JBUI.scale(4))
                    }
                }

                if (tile.item == selectedItem) {
                    g2.color = LakehouseUiPalette.HOVER_RING_COLOR
                    g2.stroke = BasicStroke(2.2f)
                    g2.drawRoundRect(r.x - 1, r.y - 1, r.width + 1, r.height + 1, JBUI.scale(4), JBUI.scale(4))
                } else if (tile.item == hoveredItem) {
                    g2.color = LakehouseUiPalette.HOVER_RING_COLOR
                    g2.stroke = BasicStroke(1.4f)
                    g2.drawRoundRect(r.x, r.y, r.width - 1, r.height - 1, JBUI.scale(4), JBUI.scale(4))
                }
            }
        }
    }

    private fun paintDensityMatrix(g2: Graphics2D, current: HeatmapFrame) {
        val layout = densityLayout
        if (layout == null || layout.cells.isEmpty()) {
            drawCenteredMessage(g2, "No partition density cells match the active filter.")
            return
        }

        val pad = JBUI.scale(10)
        val bannerY = pad + JBUI.scale(16)
        g2.font = g2.font.deriveFont(Font.BOLD, JBUI.scale(12).toFloat())
        g2.color = LakehouseUiPalette.TEXT_PRIMARY
        g2.drawString(
            "Density Matrix Mode — ${LakehouseUiPalette.formatCompactCount(current.totalFiles)} files (${LakehouseUiPalette.formatBytes(current.totalBytes)}) aggregated across ${layout.rowPartitions.size} partition(s)",
            pad,
            bannerY,
        )

        val headerY = bannerY + JBUI.scale(22)
        val buckets = SizeBucket.entries
        g2.font = g2.font.deriveFont(Font.BOLD, JBUI.scale(11).toFloat())
        g2.color = LakehouseUiPalette.TEXT_MUTED
        g2.drawString("Partition", pad, headerY)

        var colX = pad + layout.labelWidth + JBUI.scale(8)
        for (i in buckets.indices) {
            val w = layout.colWidths[i]
            g2.color = LakehouseUiPalette.colorForBucket(buckets[i])
            g2.fillRect(colX, headerY - JBUI.scale(9), JBUI.scale(8), JBUI.scale(8))
            g2.color = LakehouseUiPalette.TEXT_PRIMARY
            g2.drawString(buckets[i].label, colX + JBUI.scale(12), headerY)
            colX += w + JBUI.scale(6)
        }

        // Row labels
        val rowFont = g2.font.deriveFont(Font.PLAIN, JBUI.scale(11).toFloat())
        for (rowIdx in layout.rowPartitions.indices) {
            val top = layout.rowTops[rowIdx]
            g2.font = rowFont
            g2.color = LakehouseUiPalette.TEXT_PRIMARY
            val label = layout.rowPartitions[rowIdx].let {
                if (it.length > 26) it.take(24) + ".." else it
            }
            g2.drawString(label, pad, top + layout.rowHeight / 2 + JBUI.scale(4))
        }

        val maxLog = ln((layout.maxCellFiles + 1L).toDouble()).coerceAtLeast(1.0)
        for (rc in layout.cells) {
            val r = rc.bounds
            val base = LakehouseUiPalette.colorForBucket(rc.cell.sizeBucket)
            val intensity = (ln((rc.cell.fileCount + 1L).toDouble()) / maxLog).coerceIn(0.22, 1.0)
            val alpha = (55 + (intensity * 185)).toInt().coerceIn(55, 240)
            g2.color = Color(base.red, base.green, base.blue, alpha)
            g2.fillRoundRect(r.x, r.y, r.width, r.height, JBUI.scale(5), JBUI.scale(5))

            if (rc.cell == hoveredDensityCell) {
                g2.color = LakehouseUiPalette.HOVER_RING_COLOR
                g2.stroke = BasicStroke(1.8f)
                g2.drawRoundRect(r.x, r.y, r.width, r.height, JBUI.scale(5), JBUI.scale(5))
            }

            if (rc.cell.deleteCount > 0L) {
                g2.color = LakehouseUiPalette.DELETE_BADGE_COLOR
                g2.fillOval(r.x + r.width - JBUI.scale(8), r.y + JBUI.scale(3), JBUI.scale(5), JBUI.scale(5))
            }

            val text = "${LakehouseUiPalette.formatCompactCount(rc.cell.fileCount)} (${LakehouseUiPalette.formatBytes(rc.cell.totalBytes)})"
            g2.font = g2.font.deriveFont(Font.BOLD, JBUI.scale(10).toFloat())
            g2.color = if (intensity > 0.55) Color.WHITE else LakehouseUiPalette.TEXT_PRIMARY
            val fm = g2.fontMetrics
            if (fm.stringWidth(text) <= r.width - JBUI.scale(8)) {
                g2.drawString(text, r.x + JBUI.scale(6), r.y + (r.height + fm.ascent - fm.descent) / 2)
            } else {
                val shortTxt = LakehouseUiPalette.formatCompactCount(rc.cell.fileCount)
                g2.drawString(shortTxt, r.x + JBUI.scale(6), r.y + (r.height + fm.ascent - fm.descent) / 2)
            }
        }
    }

    private fun drawCenteredMessage(g2: Graphics2D, text: String) {
        g2.color = LakehouseUiPalette.TEXT_MUTED
        g2.font = g2.font.deriveFont(Font.PLAIN, JBUI.scale(13).toFloat())
        val fm = g2.fontMetrics
        val x = max(JBUI.scale(16), (width - fm.stringWidth(text)) / 2)
        val y = max(JBUI.scale(40), height / 2)
        g2.drawString(text, x, y)
    }

    private fun effectiveWidth(): Int {
        val vpWidth = (parent as? JViewport)?.width ?: 0
        return when {
            vpWidth > 120 -> vpWidth
            width > 120 -> width
            else -> JBUI.scale(960)
        }
    }

    private fun ensureLayout() {
        val targetW = effectiveWidth()
        if (targetW != computedForWidth) {
            recomputeLayout(targetW)
        }
    }

    private fun recomputeLayout(availWidth: Int) {
        computedForWidth = availWidth
        val current = frame
        if (current == null) {
            exactGroups = emptyList()
            densityLayout = null
            computedTotalHeight = JBUI.scale(240)
            return
        }

        if (current.isDensityMode) {
            exactGroups = emptyList()
            densityLayout = buildDensityLayout(current, availWidth)
            computedTotalHeight = densityLayout?.totalHeight ?: JBUI.scale(240)
            return
        }

        densityLayout = null
        val filtered = current.items.filter { item ->
            (bucketFilter == null || item.sizeBucket == bucketFilter) &&
                (!deletesOnlyFilter || item.deleteOverlayCount > 0)
        }

        if (filtered.isEmpty()) {
            exactGroups = emptyList()
            computedTotalHeight = JBUI.scale(220)
            return
        }

        val grouped = filtered.groupBy { it.partitionDisplay }
            .entries
            .sortedWith(
                compareByDescending<Map.Entry<String, List<HeatmapItem>>> { it.value.size }
                    .thenBy { it.key },
            )

        val outerPad = JBUI.scale(8)
        val innerPad = JBUI.scale(8)
        val headerH = JBUI.scale(24)
        val gap = JBUI.scale(3)
        val rowH = JBUI.scale(18)
        val groupGap = JBUI.scale(8)
        val containerWidth = max(JBUI.scale(240), availWidth - outerPad * 2)
        val contentWidth = max(JBUI.scale(120), containerWidth - innerPad * 2)

        val minTileW = JBUI.scale(14)
        val maxTileW = JBUI.scale(44)
        val refMaxBytes = (256.0 * 1024.0 * 1024.0)

        var yCursor = outerPad
        val builtGroups = ArrayList<PartitionGroupLayout>(grouped.size)

        for ((partName, items) in grouped) {
            val partStartY = yCursor
            val headerRect = Rectangle(outerPad, partStartY, containerWidth, headerH)
            var tx = outerPad + innerPad
            var ty = partStartY + headerH + JBUI.scale(4)

            val sortedItems = items.sortedWith(
                compareByDescending<HeatmapItem> { it.deleteOverlayCount > 0 }
                    .thenBy { it.sizeBucket.ordinal }
                    .thenBy { it.fileIndex },
            )

            val rendered = ArrayList<RenderedTile>(sortedItems.size)
            for (item in sortedItems) {
                val norm = (item.sizeBytes.coerceAtLeast(1L).toDouble() / refMaxBytes).coerceIn(0.0, 1.0)
                val w = (minTileW + (maxTileW - minTileW) * norm.pow(0.28)).toInt().coerceIn(minTileW, maxTileW)
                if (tx + w > outerPad + innerPad + contentWidth && tx > outerPad + innerPad) {
                    tx = outerPad + innerPad
                    ty += rowH + gap
                }
                rendered += RenderedTile(Rectangle(tx, ty, w, rowH), item)
                tx += w + gap
            }

            val groupBottom = ty + rowH + innerPad
            val containerRect = Rectangle(outerPad, partStartY, containerWidth, groupBottom - partStartY)
            val totalPartBytes = items.sumOf { it.sizeBytes }
            val delCount = items.sumOf { it.deleteOverlayCount }
            val delTxt = if (delCount > 0) " · $delCount DV/delete overlay(s)" else ""
            val summary = "(${items.size} file(s), ${LakehouseUiPalette.formatBytes(totalPartBytes)}$delTxt)"

            builtGroups += PartitionGroupLayout(
                partitionDisplay = partName,
                headerBounds = headerRect,
                containerBounds = containerRect,
                summaryText = summary,
                hasDeletes = delCount > 0,
                tiles = rendered,
            )
            yCursor = groupBottom + groupGap
        }

        exactGroups = builtGroups
        computedTotalHeight = max(JBUI.scale(220), yCursor + outerPad)
    }

    private fun buildDensityLayout(current: HeatmapFrame, availWidth: Int): DensityMatrixLayout {
        val filtered = current.densityCells.filter { cell ->
            (bucketFilter == null || cell.sizeBucket == bucketFilter) &&
                (!deletesOnlyFilter || cell.deleteCount > 0L)
        }
        val rows = filtered.map { it.partitionDisplay }.distinct().take(60)
        val pad = JBUI.scale(10)
        val labelWidth = min(JBUI.scale(220), max(JBUI.scale(120), availWidth / 4))
        val buckets = SizeBucket.entries
        val gridWidth = max(JBUI.scale(300), availWidth - pad * 2 - labelWidth - JBUI.scale(8))
        val colW = max(JBUI.scale(68), (gridWidth - JBUI.scale(6) * (buckets.size - 1)) / buckets.size)
        val colWidths = List(buckets.size) { colW }

        val rowHeight = JBUI.scale(28)
        val rowGap = JBUI.scale(4)
        var y = pad + JBUI.scale(48)
        val rowTops = ArrayList<Int>(rows.size)
        val renderedCells = ArrayList<RenderedDensityCell>(filtered.size)

        val byKey = filtered.associateBy { it.partitionDisplay to it.sizeBucket }
        var maxFiles = 1L
        for (part in rows) {
            rowTops += y
            var x = pad + labelWidth + JBUI.scale(8)
            for (bIdx in buckets.indices) {
                val cell = byKey[part to buckets[bIdx]]
                if (cell != null) {
                    maxFiles = max(maxFiles, cell.fileCount)
                    renderedCells += RenderedDensityCell(
                        Rectangle(x, y, colWidths[bIdx], rowHeight),
                        cell,
                    )
                }
                x += colWidths[bIdx] + JBUI.scale(6)
            }
            y += rowHeight + rowGap
        }

        return DensityMatrixLayout(
            labelWidth = labelWidth,
            colWidths = colWidths,
            rowPartitions = rows,
            rowTops = rowTops,
            rowHeight = rowHeight,
            cells = renderedCells,
            maxCellFiles = maxFiles,
            totalHeight = max(JBUI.scale(220), y + pad),
        )
    }

    override fun getPreferredScrollableViewportSize(): Dimension = preferredSize

    override fun getScrollableUnitIncrement(visibleRect: Rectangle?, orientation: Int, direction: Int): Int = JBUI.scale(24)

    override fun getScrollableBlockIncrement(visibleRect: Rectangle?, orientation: Int, direction: Int): Int =
        max(JBUI.scale(48), ceil((visibleRect?.height ?: 200) * 0.85).toInt())

    override fun getScrollableTracksViewportWidth(): Boolean = true

    override fun getScrollableTracksViewportHeight(): Boolean = false
}
